"""Capture-first Marketplace premium and enrollment pipeline (health-insurance-premiums).

Two CMS products: the plans HealthCare.gov lists with their premiums, and what
the people who selected a plan in open enrollment paid.

Each run captures the files of the newest two registered plan years -- CMS
replaces a year's file when an issuer leaves or a premium is corrected --
and every file of each registered year the warehouse has never had
published. A first load that is stopped part way therefore resumes with the
years it had not reached (``data_ingestion_toolbox.utility.backfill``). A
manual run with ``{"history": true}`` re-reads every registered year.

One mapped task per file through the one-slot ``cms_marketplace_files``
pool: one host, and one large workbook in memory at a time.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from data_ingestion_toolbox.cms_marketplace.capture import capture_file
from data_ingestion_toolbox.cms_marketplace.config import CmsMarketplaceConfig
from data_ingestion_toolbox.cms_marketplace.plan import answered_years, files_to_capture
from data_ingestion_toolbox.cms_marketplace.registry import get_file
from data_ingestion_toolbox.cms_marketplace.schema import ensure_cms_marketplace_schema
from data_ingestion_toolbox.cms_marketplace.silver_cms_marketplace.load import (
    publish_run,
    replay_run,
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
        postgres_conn_id=CmsMarketplaceConfig().postgres_conn_id.strip()
    )


@dag(
    dag_id="cms_marketplace_ingest",
    description="Capture, replay, reconcile, and publish Marketplace plan premiums and enrollment",
    default_args=DEFAULT_ARGS,
    # Monthly: CMS posts a new plan year each autumn and corrects the
    # current one through the summer.
    schedule="0 15 11 * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["cms", "marketplace", "health-insurance", "premiums", "capture-first"],
)
def cms_marketplace_ingest():
    @task()
    def ensure_cms_marketplace_schema_task() -> None:
        ensure_cms_marketplace_schema(_get_postgres_hook())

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
            answered = answered_years(connection)
        files = files_to_capture(conf, answered)
        logging.getLogger("airflow.task").info(
            "capturing %d file(s) (%s); %d plan year(s) already answered",
            len(files),
            ", ".join(item.key for item in files),
            len(answered),
        )
        return [item.key for item in files]

    @task(pool="cms_marketplace_files")
    def ingest_batch_file(file_key: str) -> dict[str, Any]:
        connection_factory = _get_postgres_hook().get_conn
        run_id, _capture = capture_file(
            connection_factory, get_file(file_key), config=CmsMarketplaceConfig()
        )
        figures = replay_run(connection_factory, run_id=UUID(str(run_id)))
        published = publish_run(connection_factory, run_id=UUID(str(run_id)))
        return {
            "file": file_key,
            "run_id": str(run_id),
            "figures": figures,
            "published": published,
        }

    schema = ensure_cms_marketplace_schema_task.override(
        task_id="ensure_cms_marketplace_schema"
    )()
    geography = require_shared_geography()
    files = plan_files()
    schema >> geography >> files
    ingest_batch_file.expand(file_key=files)


cms_marketplace_ingest()
