"""The Parquet export DAG's own structure.

Covers: DAG-025 -- the export follows each publication on a schedule, one run
        at a time, through one task that reads.

What the run does is tested without Airflow in
``tests/unit/analytics_export/test_scheduled.py``; this file checks what the
scheduler reads.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.dag

DAG_ID = "analytics_export"


@pytest.mark.dag
def test_the_export_runs_hourly_one_at_a_time(dagbag: Any) -> None:
    """Covers: DAG-025 — the export follows each publication without a command."""
    dag = dagbag.dags[DAG_ID]
    assert dag.schedule_interval == "17 * * * *"
    assert dag.catchup is False
    # Two runs writing one folder would each publish a pointer the other
    # does not know about.
    assert dag.max_active_runs == 1
    assert dag.default_args["retries"] == 0


@pytest.mark.dag
def test_the_export_is_one_task_that_calls_the_scheduled_run(dagbag: Any) -> None:
    """Covers: DAG-025 — the DAG holds no export logic of its own."""
    dag = dagbag.dags[DAG_ID]
    assert [task.task_id for task in dag.tasks] == ["export_gold_to_parquet"]
    source = Path(dag.fileloc).read_text(encoding="utf-8")
    assert "run_scheduled_export" in source
    assert "AirflowSkipException" in source
    # The warehouse owner's connection is never how the export reads.
    assert "public_data" not in source
    assert "PostgresHook" not in source


@pytest.mark.dag
def test_the_export_is_tagged_as_maintenance(dagbag: Any) -> None:
    """Covers: DAG-025 — an operator finds it beside the other maintenance."""
    assert {"maintenance", "analytics_export"} <= set(dagbag.dags[DAG_ID].tags)
