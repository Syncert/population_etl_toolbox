"""Export gold to Parquet after harvest or check it in full on demand (ADR-0016).

The dataset triggers an incremental pass. Trigger analytics_export_full
manually for the weekly check of corrected views. Both require the same
one-slot pool and gold-only login. Unchanged partitions keep their files.

- **ACS observations are not scheduled.** Reading them takes about 19 hours;
  run `python -m scripts.analytics_export --dataset census_acs.observations`
  with both DAGs paused and idle (two writers must not share the folder). A newly
  loaded census or ACS release alone: add `--only dataset_code=<code>`
  (and `--only vintage_year=<year>` for an ACS year); every other partition
  keeps its file.
- **Where it writes.** `ANALYTICS_EXPORT_ROOT` in the environment, or the
  Airflow Variable of that name, inside the `ANALYTICS_HOST_DIR` mount at
  `/opt/analytics`. Unset, the task skips and writes nothing.
- **It writes nothing to the database.** It reads through the gold-only
  login (`ANALYTICS_EXPORT_DB_USER`, else the serving login), in a read-only
  transaction.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.datasets import Dataset
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator

from data_ingestion_toolbox.analytics_export.publication import PUBLICATION_URI

EXPORT_POOL = "analytics_export_writer"

DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    # A stopped run resumes from its checkpoints on the next export;
    # retrying at once would only repeat the cause.
    "retries": 0,
}


def _airflow_variable(name: str) -> str:
    """The Airflow Variable of that name, or "" -- never a raised error."""
    try:
        from airflow.models import Variable

        return str(Variable.get(name, default_var="")).strip()
    except Exception:  # noqa: BLE001  # pragma: no cover - no Airflow, or no metadata DB
        return ""


def _export(*, full: bool, **_: Any) -> dict[str, Any]:
    from data_ingestion_toolbox.analytics_export.scheduled import (
        run_scheduled_export,
    )

    logger = logging.getLogger("airflow.task")
    result = run_scheduled_export(dict(os.environ), _airflow_variable, full=full)
    if result.status == "not_configured":
        raise AirflowSkipException(result.message)
    for key, status in sorted(result.datasets.items()):
        if status != "skipped":
            logger.info("%s: %s", key, status)
    logger.info(
        "%s%s; %d new files",
        result.message,
        " (manual full pass)" if result.full else "",
        result.files_written,
    )
    return {
        "status": result.status,
        "full": result.full,
        "snapshot_id": result.snapshot_id,
        "files_written": result.files_written,
    }


def _export_dag(dag_id: str, *, full: bool) -> DAG:
    with DAG(
        dag_id=dag_id,
        description=(
            "Manual full check of gold against Parquet (ADR-0016)"
            if full
            else "Export gold to Parquet after glossary harvest (ADR-0016)"
        ),
        default_args=DEFAULT_ARGS,
        schedule=None if full else [Dataset(PUBLICATION_URI)],
        is_paused_upon_creation=True,
        start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        catchup=False,
        max_active_runs=1,
        dagrun_timeout=timedelta(hours=36),
        tags=["maintenance", "analytics_export"],
    ) as export_dag:
        PythonOperator(
            task_id="export_gold_to_parquet",
            python_callable=_export,
            op_kwargs={"full": full},
            pool=EXPORT_POOL,
            pool_slots=1,
        )
    return export_dag


dag = _export_dag("analytics_export", full=False)
full_dag = _export_dag("analytics_export_full", full=True)
