"""Capture-first New York Fed household debt pipeline (household-debt).

What households owe on mortgages, home equity lines, auto loans, credit
cards and student loans, and how much of it is late: the nation every
quarter from the Quarterly Report on Household Debt and Credit, and every
state's fourth quarter from the New York Fed's state workbook, both drawn
from the New York Fed Consumer Credit Panel / Equifax.

Each run reads the state workbook (recorded ``unchanged`` unless the New York
Fed replaced it) and every quarter's report due since the newest one
published; a report not posted yet answers 404 and is asked for again next
month (``data_ingestion_toolbox.nyfed_hhdc.plan``). A manual run with
``{"history": true}`` also re-reads the newest published report.

One mapped task per workbook, through the one-slot ``nyfed_hhdc_files`` pool:
one host, asked for one file at a time.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from data_ingestion_toolbox.nyfed_hhdc.config import NyfedHhdcConfig
from data_ingestion_toolbox.nyfed_hhdc.plan import files_to_capture, published_reports
from data_ingestion_toolbox.nyfed_hhdc.registry import get_file
from data_ingestion_toolbox.nyfed_hhdc.schema import ensure_nyfed_hhdc_schema
from data_ingestion_toolbox.nyfed_hhdc.silver_nyfed_hhdc.load import ingest_file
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

    return PostgresHook(postgres_conn_id=NyfedHhdcConfig().postgres_conn_id.strip())


@dag(
    dag_id="nyfed_hhdc_ingest",
    description="Capture, replay, reconcile, and publish household debt and delinquency",
    default_args=DEFAULT_ARGS,
    # Monthly: the report is posted five to seven weeks after each quarter
    # (February, May, August, November) and the state workbook each February.
    schedule="0 15 15 * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["nyfed", "household-debt", "credit", "delinquency", "capture-first"],
)
def nyfed_hhdc_ingest():
    @task()
    def ensure_nyfed_hhdc_schema_task() -> None:
        ensure_nyfed_hhdc_schema(_get_postgres_hook())

    @task()
    def require_shared_geography() -> None:
        with _get_postgres_hook().get_conn() as connection:
            counts = require_shared_geography_loaded(connection)
        logging.getLogger("airflow.task").info(
            "shared geography reference is loaded: %s",
            ", ".join(f"{grain}={count}" for grain, count in sorted(counts.items())),
        )

    @task()
    def plan_files() -> list[str]:
        dag_run = get_current_context().get("dag_run")
        conf = dict(getattr(dag_run, "conf", None) or {})
        with _get_postgres_hook().get_conn() as connection:
            published = published_reports(connection)
        planned = files_to_capture(
            conf,
            published,
            today=datetime.now(UTC).date(),
            lag_days=NyfedHhdcConfig().report_lag_days,
        )
        keys = [item.key for item in planned]
        logging.getLogger("airflow.task").info(
            "reading %d household debt file(s): %s", len(keys), ", ".join(keys)
        )
        return keys

    @task(pool="nyfed_hhdc_files")
    def ingest_batch_file(file_key: str) -> dict[str, Any]:
        scope, _sep, release = file_key.partition(":")
        return ingest_file(
            _get_postgres_hook().get_conn,
            get_file(scope, release),
            config=NyfedHhdcConfig(),
        )

    schema = ensure_nyfed_hhdc_schema_task.override(
        task_id="ensure_nyfed_hhdc_schema"
    )()
    geography = require_shared_geography()
    files = plan_files()
    schema >> geography >> files
    ingest_batch_file.expand(file_key=files)


nyfed_hhdc_ingest()
