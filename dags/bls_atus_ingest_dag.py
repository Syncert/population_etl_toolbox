"""Capture-first American Time Use Survey pipeline (american-time-use).

How people aged 15 and over spend the day, and how much of it they spend
alone or with others, as the Bureau of Labor Statistics publishes it: annual
national estimates from 2003, read from api.bls.gov.

Each run reads the newest 20-year window -- BLS adds a year each summer -- and
every window the warehouse has never had in full, so a first load that is
stopped part way resumes with what it had not finished
(``data_ingestion_toolbox.utility.backfill``). A manual run with
``{"history": true}`` re-reads every window.

One mapped task per window, through the shared ``bls_api`` pool. Each request
asks for 50 series, so a scheduled run costs ceil(series / 50) of the BLS
key's 500 daily requests and a first load twice that; the plan task logs the
count. It runs mid-month, away from ``bls_ingest`` on the 1st.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from data_ingestion_toolbox.bls_atus.config import BlsAtusConfig
from data_ingestion_toolbox.bls_atus.plan import (
    answered_windows,
    request_count,
    windows_to_capture,
)
from data_ingestion_toolbox.bls_atus.schema import ensure_bls_atus_schema
from data_ingestion_toolbox.bls_atus.silver_bls_atus.load import ingest_window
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

    return PostgresHook(postgres_conn_id=BlsAtusConfig().postgres_conn_id.strip())


@dag(
    dag_id="bls_atus_ingest",
    description="Capture, replay, reconcile, and publish American Time Use Survey estimates",
    default_args=DEFAULT_ARGS,
    # Monthly: BLS publishes a survey year each June and may revise it.
    schedule="0 14 15 * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["bls", "atus", "time-use", "capture-first"],
)
def bls_atus_ingest():
    @task()
    def ensure_bls_atus_schema_task() -> None:
        ensure_bls_atus_schema(_get_postgres_hook())

    @task()
    def require_shared_geography() -> None:
        with _get_postgres_hook().get_conn() as connection:
            counts = require_shared_geography_loaded(connection)
        logging.getLogger("airflow.task").info(
            "shared geography reference is loaded: %s",
            ", ".join(f"{grain}={count}" for grain, count in sorted(counts.items())),
        )

    @task()
    def plan_windows() -> list[int]:
        dag_run = get_current_context().get("dag_run")
        conf = dict(getattr(dag_run, "conf", None) or {})
        with _get_postgres_hook().get_conn() as connection:
            answered = answered_windows(connection)
        windows = windows_to_capture(conf, answered)
        logging.getLogger("airflow.task").info(
            "capturing %d window(s) (%s) in %d BLS API request(s); %d already answered",
            len(windows),
            ", ".join(map(str, windows)),
            request_count(windows),
            len(answered),
        )
        return windows

    @task(pool="bls_api")
    def ingest_batch_window(window_start: int) -> dict[str, Any]:
        totals = ingest_window(
            _get_postgres_hook().get_conn, window_start, config=BlsAtusConfig()
        )
        return {"window_start": window_start, **totals}

    schema = ensure_bls_atus_schema_task.override(task_id="ensure_bls_atus_schema")()
    geography = require_shared_geography()
    windows = plan_windows()
    schema >> geography >> windows
    ingest_batch_window.expand(window_start=windows)


bls_atus_ingest()
