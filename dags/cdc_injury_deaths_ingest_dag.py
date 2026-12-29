"""Capture-first CDC injury deaths pipeline (suicide, homicide, firearm deaths).

Death counts and rates per 100,000 people from CDC's "Mapping Injury,
Overdose, and Violence" datasets, for every county, every state and the
nation: calendar years from 2019, the latest trailing twelve months, and the
nation also by month.

Each run reads the three datasets in turn (county, state, nation). A dataset
CDC has not updated since its last published read is recorded ``unchanged``
from its view document alone; otherwise every page is read in row-id order,
each a committed capture, and only figures new or changed since the last
publication are stored. Modeled county rates are not shown, and a count CDC
withholds stays visibly withheld (see ``silver_cdc_injury_deaths/parse.py``).

One task, through the one-slot ``cdc_injury_deaths_files`` pool: one host,
one request at a time.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow.decorators import dag, task

from data_ingestion_toolbox.cdc_injury_deaths.config import CdcInjuryDeathsConfig
from data_ingestion_toolbox.cdc_injury_deaths.schema import (
    ensure_cdc_injury_deaths_schema,
)
from data_ingestion_toolbox.cdc_injury_deaths.silver_cdc_injury_deaths.load import (
    ingest_all,
)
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

    return PostgresHook(
        postgres_conn_id=CdcInjuryDeathsConfig().postgres_conn_id.strip()
    )


@dag(
    dag_id="cdc_injury_deaths_ingest",
    description="Capture, replay, reconcile, and publish CDC suicide, homicide and firearm deaths",
    default_args=DEFAULT_ARGS,
    # Monthly: CDC refreshes the trailing twelve months each month and the
    # years now and then.
    schedule="0 16 22 * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["cdc", "nvss", "suicide", "homicide", "firearm", "capture-first"],
)
def cdc_injury_deaths_ingest():
    @task()
    def ensure_cdc_injury_deaths_schema_task() -> None:
        ensure_cdc_injury_deaths_schema(_get_postgres_hook())

    @task()
    def require_shared_geography() -> None:
        with _get_postgres_hook().get_conn() as connection:
            counts = require_shared_geography_loaded(connection)
        logging.getLogger("airflow.task").info(
            "shared geography reference is loaded: %s",
            ", ".join(f"{grain}={count}" for grain, count in sorted(counts.items())),
        )

    @task(pool="cdc_injury_deaths_files")
    def ingest_batch_datasets() -> list[dict[str, Any]]:
        return ingest_all(_get_postgres_hook().get_conn, config=CdcInjuryDeathsConfig())

    schema = ensure_cdc_injury_deaths_schema_task.override(
        task_id="ensure_cdc_injury_deaths_schema"
    )()
    geography = require_shared_geography()
    schema >> geography >> ingest_batch_datasets()


cdc_injury_deaths_ingest()
