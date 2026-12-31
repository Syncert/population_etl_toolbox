"""Run the 2.9.3 scheduler against a private metadata database, one turn at a time.

The production harvest runs in process. Only its warehouse boundary is
replaced. The executor is left between heartbeats so a queued export can
be held running across arbitrarily many scheduler turns without sleeps.
"""

from __future__ import annotations

import os
import sys
from datetime import timedelta
from pathlib import Path
from time import monotonic, sleep
from unittest.mock import patch

from airflow.executors.sequential_executor import SequentialExecutor
from airflow.jobs.job import Job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.models import DagBag, DagModel, DagRun, Pool, TaskInstance
from airflow.models.dataset import DatasetEvent
from airflow.utils import timezone
from airflow.utils.db import initdb
from airflow.utils.types import DagRunType
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState

from tests.support.dag_pipeline import assert_dag_run_succeeded
from tests.unit.analytics_export.test_export_faults_20261228 import _Connection

EXPORT = "analytics_export"
FULL = "analytics_export_full"
HARVEST = "glossary_harvest"


def _turn(runner):
    with create_session() as session:
        runner._do_scheduling(session=session)
    with create_session() as session:
        states = [
            row.state
            for row in session.query(DagRun)
            .filter_by(dag_id=EXPORT)
            .order_by(DagRun.execution_date)
        ]
        assert states.count(DagRunState.RUNNING) <= 1, states
        return states


def _until(runner, expected):
    """Turn the scheduler until the export's runs are `expected`.

    A run made from a dataset event is dated now, to the microsecond, and
    the scheduler starts a queued run only once that date has passed. On
    SQLite "now" has whole seconds, so the run can wait up to a second
    however many turns are taken. Every turn still checks that no two
    export runs are running at once.
    """
    deadline = monotonic() + 5
    while True:
        states = _turn(runner)
        if states == expected:
            return
        assert monotonic() < deadline, (states, expected)
        sleep(0.2)


def _worker(dag_id, before, after):
    with create_session() as session:
        ti = session.query(TaskInstance).filter_by(dag_id=dag_id, state=before).one()
        ti.set_state(after, session=session)


def _overlap(runner, bag):
    harvest = bag.dags[HARVEST]
    task = harvest.get_task("harvest_pending_events")
    namespace = task.python_callable.__globals__
    start = timezone.utcnow() - timedelta(days=1)

    def signal(sequence, processed=1):
        with patch.dict(
            namespace,
            {
                "process_pending_events": lambda factory: processed,
                "_connection_factory": lambda: _Connection([]),
            },
        ):
            run = harvest.test(execution_date=start + timedelta(minutes=sequence))
        if processed:
            assert_dag_run_succeeded(run, HARVEST)
        else:
            assert (
                run.get_task_instance("publish_export_states").state
                == TaskInstanceState.SKIPPED
            )
        with create_session() as session:
            assert (
                session.query(DatasetEvent).filter_by(source_dag_id=HARVEST).count()
                == sequence
            )

    signal(0, processed=0)
    assert not _turn(runner)
    signal(1)
    _until(runner, [DagRunState.RUNNING])
    _worker(EXPORT, TaskInstanceState.QUEUED, TaskInstanceState.RUNNING)
    for sequence in (2, 3, 4):
        signal(sequence)
        _turn(runner)
    _worker(EXPORT, TaskInstanceState.RUNNING, TaskInstanceState.SUCCESS)
    _until(runner, [DagRunState.SUCCESS, DagRunState.RUNNING])
    _worker(EXPORT, TaskInstanceState.QUEUED, TaskInstanceState.RUNNING)
    _worker(EXPORT, TaskInstanceState.RUNNING, TaskInstanceState.SUCCESS)
    _until(runner, [DagRunState.SUCCESS, DagRunState.SUCCESS])
    # Three signals arrived during the first run: one following run, and
    # no third however long the scheduler goes on.
    sleep(1.2)
    for _ in range(4):
        assert _turn(runner) == [DagRunState.SUCCESS, DagRunState.SUCCESS]


def _pool(runner, bag):
    # Trigger both DAGs using ordinary manual DagRuns. Hold the first task
    # in a worker for multiple scheduling turns while the second is ready.
    def trigger(dag_id):
        dag = bag.dags[dag_id]
        when = timezone.utcnow() - timedelta(hours=1)
        with create_session() as session:
            dag.create_dagrun(
                run_type=DagRunType.MANUAL,
                execution_date=when,
                data_interval=dag.timetable.infer_manual_data_interval(run_after=when),
                state=DagRunState.QUEUED,
                external_trigger=True,
                session=session,
            )

    trigger(FULL)
    _turn(runner)
    _turn(runner)
    _worker(FULL, TaskInstanceState.QUEUED, TaskInstanceState.RUNNING)
    trigger(EXPORT)
    for _ in range(3):
        assert _turn(runner) == [DagRunState.RUNNING]
        assert runner.job.executor.slots_available > 0
        with create_session() as session:
            assert (
                session.query(DagRun).filter_by(dag_id=FULL).one().state
                == DagRunState.RUNNING
            )
            assert (
                session.query(TaskInstance).filter_by(dag_id=EXPORT).one().state
                == TaskInstanceState.SCHEDULED
            )
    _worker(FULL, TaskInstanceState.RUNNING, TaskInstanceState.SUCCESS)
    _turn(runner)
    _turn(runner)
    _worker(EXPORT, TaskInstanceState.QUEUED, TaskInstanceState.RUNNING)
    _worker(EXPORT, TaskInstanceState.RUNNING, TaskInstanceState.SUCCESS)
    assert _turn(runner) == [DagRunState.SUCCESS]


def main():
    root = Path(os.environ["AIRFLOW_HOME"])
    os.environ["ANALYTICS_EXPORT_ROOT"] = str(root)
    initdb()
    bag = DagBag(
        dag_folder=str(Path(__file__).resolve().parents[2] / "dags"),
        include_examples=False,
    )
    assert not bag.import_errors, bag.import_errors
    bag.dags = {name: bag.dags[name] for name in (HARVEST, EXPORT, FULL)}
    bag.sync_to_db()
    with create_session() as session:
        for row in session.query(DagModel):
            row.is_paused = row.dag_id == HARVEST
        session.add(
            Pool(
                pool="analytics_export_writer",
                slots=1,
                description="one writer",
                include_deferred=False,
            )
        )
    executor = SequentialExecutor()
    executor.parallelism = 4  # the executor must not serialize the two writers
    job = Job(executor=executor)
    runner = SchedulerJobRunner(job=job)
    job.prepare_for_execution()
    try:
        {"overlap": _overlap, "pool": _pool}[sys.argv[1]](runner, bag)
    finally:
        job.complete_execution()


if __name__ == "__main__":
    main()
