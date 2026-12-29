"""Capture-first MEPS Insurance Component pipeline (health-insurance-premiums).

What private-sector employers' health plans cost, by state and for the
nation, from AHRQ's yearly employer survey.

Each run captures the files of the newest registered survey year -- AHRQ
replaces a year's files now and then -- and of every year the warehouse has
never had in full. A first load that is stopped part way therefore resumes
with the years it had not finished (``data_ingestion_toolbox.utility.backfill``).
A manual run with ``{"history": true}`` re-reads every registered year.

One mapped task per survey year, of 6 to 52 small files, through the one-slot
``ahrq_meps_ic_files`` pool: one host, asked for one file at a time.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from data_ingestion_toolbox.ahrq_meps_ic.config import AhrqMepsIcConfig
from data_ingestion_toolbox.ahrq_meps_ic.plan import answered_years, years_to_capture
from data_ingestion_toolbox.ahrq_meps_ic.schema import ensure_ahrq_meps_ic_schema
from data_ingestion_toolbox.ahrq_meps_ic.silver_ahrq_meps_ic.load import ingest_year
from data_ingestion_toolbox.silver_ref.geography_guard import (
    require_shared_geography_loaded,
)

DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=20),
}


def _get_postgres_hook():  # noqa: ANN202
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=AhrqMepsIcConfig().postgres_conn_id.strip())


@dag(
    dag_id="ahrq_meps_ic_ingest",
    description="Capture, replay, reconcile, and publish employer health premiums by state",
    default_args=DEFAULT_ARGS,
    # Monthly: AHRQ posts a survey year each summer and has replaced files
    # half a year later.
    schedule="0 16 13 * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["ahrq", "meps", "health-insurance", "premiums", "capture-first"],
)
def ahrq_meps_ic_ingest():
    @task()
    def ensure_ahrq_meps_ic_schema_task() -> None:
        ensure_ahrq_meps_ic_schema(_get_postgres_hook())

    @task()
    def require_shared_geography() -> None:
        with _get_postgres_hook().get_conn() as connection:
            counts = require_shared_geography_loaded(connection)
        logging.getLogger("airflow.task").info(
            "shared geography reference is loaded: %s",
            ", ".join(f"{grain}={count}" for grain, count in sorted(counts.items())),
        )

    @task()
    def plan_years() -> list[int]:
        dag_run = get_current_context().get("dag_run")
        conf = dict(getattr(dag_run, "conf", None) or {})
        with _get_postgres_hook().get_conn() as connection:
            answered = answered_years(connection)
        years = years_to_capture(conf, answered)
        logging.getLogger("airflow.task").info(
            "capturing %d survey year(s) (%s); %d already answered",
            len(years),
            ", ".join(map(str, years)),
            len(answered),
        )
        return years

    @task(pool="ahrq_meps_ic_files")
    def ingest_batch_year(survey_year: int) -> dict[str, Any]:
        totals = ingest_year(
            _get_postgres_hook().get_conn, survey_year, config=AhrqMepsIcConfig()
        )
        return {"survey_year": survey_year, **totals}

    schema = ensure_ahrq_meps_ic_schema_task.override(
        task_id="ensure_ahrq_meps_ic_schema"
    )()
    geography = require_shared_geography()
    years = plan_years()
    schema >> geography >> years
    ingest_batch_year.expand(survey_year=years)


ahrq_meps_ic_ingest()
