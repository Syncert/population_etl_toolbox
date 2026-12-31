"""Gold to Parquet after each load, and a full pass once a week (ADR-0016).

Operator notes:

- **What it does.** When the glossary updates published.json it offers every dataset to the export
  (`data_ingestion_toolbox.analytics_export.scheduled`). A source that has
  published nothing since the last snapshot costs one small query, so the
  files follow each refresh. Once a week (counted from the last
  full pass that finished, because the stack is often off) the run reads
  every dataset in full, which catches a corrected gold view. Only partitions
  whose rows changed get a new file.
- **ACS observations are not scheduled.** Reading them takes about 19 hours;
  run `python -m scripts.analytics_export --dataset census_acs.observations`
  with this DAG paused (two writers must not share the folder). A newly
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


def _export(**_: Any) -> dict[str, Any]:
    from data_ingestion_toolbox.analytics_export.scheduled import (
        run_scheduled_export,
    )

    logger = logging.getLogger("airflow.task")
    result = run_scheduled_export(dict(os.environ), _airflow_variable)
    if result.status == "not_configured":
        raise AirflowSkipException(result.message)
    for key, status in sorted(result.datasets.items()):
        if status != "skipped":
            logger.info("%s: %s", key, status)
    logger.info(
        "%s%s; %d new files",
        result.message,
        " (weekly full pass)" if result.full else "",
        result.files_written,
    )
    return {
        "status": result.status,
        "full": result.full,
        "snapshot_id": result.snapshot_id,
        "files_written": result.files_written,
    }


with DAG(
    dag_id="analytics_export",
    description=(
        "Export gold to Parquet after each publication, with a weekly full "
        "pass (ADR-0016)"
    ),
    default_args=DEFAULT_ARGS,
    schedule=[Dataset(PUBLICATION_URI)],
    is_paused_upon_creation=True,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=36),
    tags=["maintenance", "analytics_export"],
) as dag:
    PythonOperator(
        task_id="export_gold_to_parquet",
        python_callable=_export,
    )
