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
def test_the_export_follows_the_glossary_one_at_a_time(dagbag: Any) -> None:
    """Covers: DAG-025 — the export follows each publication without a command."""
    dag = dagbag.dags[DAG_ID]
    outlet = dagbag.dags["glossary_harvest"].get_task("publish_export_states")
    assert outlet.upstream_task_ids == {"harvest_pending_events"}
    assert [d.uri for d in outlet.outlets] == [
        "warehouse://gold-glossary/published.json"
    ]
    from airflow import DAG

    expected = DAG(
        "expected_export", start_date=dag.start_date, schedule=outlet.outlets
    )
    assert type(dag.timetable) is type(expected.timetable)
    assert dag.timetable.serialize() == expected.timetable.serialize()
    assert dag.is_paused_upon_creation is True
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


def _scheduler_proof(tmp_path, scenario):
    import os
    import subprocess
    import sys

    from tests.support.airflow_env import sqlite_connection_string

    subprocess.run(
        [sys.executable, "-m", "tests.support.export_scheduler", scenario],
        env={
            **os.environ,
            "AIRFLOW_HOME": str(tmp_path),
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": sqlite_connection_string(tmp_path),
            "AIRFLOW__CORE__EXECUTOR": "SequentialExecutor",
            "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        },
        check=True,
        timeout=120,
    )


def test_three_harvest_signals_during_a_run_give_one_following_run(dagbag, tmp_path):
    """Covers: DAG-025. Real outlet events, scheduler, run states and queue."""
    _scheduler_proof(tmp_path, "overlap")


def test_manual_full_check_and_after_load_use_one_writer_pool(dagbag):
    """Covers: DAG-025, DAG-026. The two single writers share a slot across DAGs."""
    manual = dagbag.dags["analytics_export_full"]
    assert manual.schedule_interval is None
    assert manual.is_paused_upon_creation is True
    for dag, full in ((manual, True), (dagbag.dags[DAG_ID], False)):
        assert dag.max_active_runs == 1 and not dag.catchup
        (task,) = dag.tasks
        assert task.pool == "analytics_export_writer" and task.pool_slots == 1
        assert task.op_kwargs["full"] is full
        assert task.retries == 0


def test_real_scheduler_holds_the_other_writer_until_pool_release(dagbag, tmp_path):
    """Covers: DAG-025, DAG-026. Both DagRuns active, only one task admitted."""
    _scheduler_proof(tmp_path, "pool")
