"""Independent scheduled warehouse data-quality assessment.

Runs daily for freshness, failed and quarantined work, and newly published
partitions; escalates to the full configured-scope reconciliation weekly
(Mondays) and adds the WARN-only plausibility baselines monthly (the 1st).
A manual trigger can target one source, rule, or partition for repair
verification through ``dag_run.conf``:

    {"cadence": "weekly", "source_code": "USDA_NASS"}
    {"rule_id": "DQ-CDC-003", "scope": {"asset_id": "cdi",
                                        "release_watermark": "1780605223"}}
    {"cadence": "weekly", "exclude_rules": ["DQ-ACS-007"]}

``exclude_rules`` drops named rules from the run and is recorded in its
``evaluated_scope`` as ``excluded_rules``.

The assessment never mutates source observations: its executors are
read-only measurements, and the only relations it writes are the
append-only quality-evidence tables in ``control``.

A separate task ahead of it finalizes the control rows abandoned by runs that
stopped without finishing. That repair is deliberately its own task rather
than a step inside the assessment: it changes control state, so it must be
visible in the Airflow graph and its own log, and the assessment that follows
stays a read-only measurement.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def _get_postgres_hook():  # noqa: ANN202
    """Resolve the configured warehouse connection only at task runtime."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="public_data")


def _resolve_cadence(logical_date: datetime, conf: dict[str, Any]) -> str:
    """Escalate the daily run on schedule unless the trigger chose a cadence."""
    explicit = conf.get("cadence")
    if explicit:
        return str(explicit)
    if logical_date.day == 1:
        return "monthly"
    if logical_date.weekday() == 0:
        return "weekly"
    return "daily"


def _log_assessment_report(connection: Any, record: Any, cadence: str) -> None:
    """Render the persisted evidence for one run into the task log.

    The one-line failure summary buried under a traceback tells an operator
    nothing; this prints every non-passing result with its bounded evidence
    so the Airflow log alone is enough to start a repair.
    """
    logger = logging.getLogger("airflow.task")
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT rule_id, severity, result, object_name,
                   COALESCE(partition_key, ''), observed_count, expected_count,
                   COALESCE(evidence, '[]'::JSONB)
            FROM control.data_quality_result
            WHERE quality_run_id = %s
            ORDER BY CASE result
                         WHEN 'error' THEN 0
                         WHEN 'fail' THEN 1
                         WHEN 'warn' THEN 2
                         ELSE 3
                     END, rule_id, object_name
            """,
            (record.quality_run_id,),
        )
        rows = cursor.fetchall()
    totals: dict[str, int] = {}
    for _, _, result, *_ in rows:
        totals[result] = totals.get(result, 0) + 1
    logger.info(
        "quality assessment %s cadence=%s overall=%s results: %s",
        record.quality_run_id,
        cadence,
        record.overall_status,
        ", ".join(f"{key}={value}" for key, value in sorted(totals.items())) or "none",
    )
    for rule_id, severity, result, obj, partition, observed, expected, evidence in rows:
        if result == "pass":
            continue
        location = f"{obj}[{partition}]" if partition else obj
        counts = (
            f" observed={observed} expected={expected}"
            if observed is not None or expected is not None
            else ""
        )
        logger.warning(
            "%s %s (%s) at %s%s%s",
            result.upper(),
            rule_id,
            severity,
            location,
            counts,
            "".join("\n    evidence: " + item for item in evidence),
        )
    if any(result != "pass" for _, _, result, *_ in rows):
        logger.warning(
            "full evidence: SELECT * FROM control.data_quality_result "
            "WHERE quality_run_id = '%s'; operator views: "
            "control.data_quality_latest_result, "
            "control.data_quality_source_status; workflow: "
            "docs/reference/DATA_QUALITY_OPERATIONS.md",
            record.quality_run_id,
        )


def _live_dag_run_starts(own_dag_id: str) -> list[datetime] | None:
    """When each other DAG run still running began; ``None`` if unknown.

    A capture run is started by a task inside some DAG run, so a run whose
    every possible owner has ended was left behind by a stopped process.
    """
    try:
        from airflow.models import DagRun
        from airflow.utils.session import create_session
        from airflow.utils.state import DagRunState

        with create_session() as session:
            rows = (
                session.query(DagRun.start_date)
                .filter(DagRun.state == DagRunState.RUNNING)
                .filter(DagRun.dag_id != own_dag_id)
                .all()
            )
    except Exception:  # noqa: BLE001 - without Airflow only the timeout applies
        logging.getLogger("airflow.task").warning(
            "Could not read running DAG runs; only the idle timeout applies",
            exc_info=True,
        )
        return None
    # A running DAG run without a start date may own anything: treat it as
    # having started at the beginning of time.
    floor = datetime.min.replace(tzinfo=timezone.utc)
    return [row[0] or floor for row in rows]


def _finalize_aborted_runs(**context: Any) -> dict[str, Any]:
    """Bring aborted runs' control rows to a terminal state before assessment.

    A run that stopped without finishing leaves requests and slice-ledger rows
    that the completeness rules cannot distinguish from work the warehouse
    still owes, so a re-driven backfill can publish the full registered window
    and the sweep still reports red. A run left ``running`` by a stopped
    process (no DAG run that could own it is alive, or idle past the timeout)
    is first marked abandoned; runs still in flight are never touched.
    """
    from data_ingestion_toolbox.quality.finalization import finalize_aborted_runs

    logger = logging.getLogger("airflow.task")
    conf = dict(context["dag_run"].conf or {})
    live_starts = _live_dag_run_starts(context["dag_run"].dag_id)
    hook = _get_postgres_hook()
    connection = hook.get_conn()
    try:
        report = finalize_aborted_runs(
            connection,
            source_code=conf.get("source_code"),
            abandon_stale=True,
            live_dag_run_starts=live_starts,
        )
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()
    if report.changed:
        logger.warning(
            "Finalized aborted control state before assessment: %s", report.as_dict()
        )
    else:
        logger.info("No aborted run left unfinished control rows")
    return report.as_dict()


def _run_assessment(**context: Any) -> dict[str, Any]:
    from data_ingestion_toolbox.quality.assessment import run_scheduled_assessment

    conf = dict(context["dag_run"].conf or {})
    cadence = _resolve_cadence(context["logical_date"], conf)
    hook = _get_postgres_hook()
    connection = hook.get_conn()
    try:
        record = run_scheduled_assessment(
            connection,
            cadence=cadence,
            source_code=conf.get("source_code"),
            rule_id=conf.get("rule_id"),
            scope=conf.get("scope"),
            code_commit_sha=conf.get("code_commit_sha"),
            exclude_rules=tuple(conf.get("exclude_rules") or ()),
            # A long rule's finished partitions are committed as they come,
            # so they are visible during the run and kept if it stops.
            commit_progress=True,
        )
        connection.commit()
        _log_assessment_report(connection, record, cadence)
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()
    if record.overall_status in {"fail", "error"}:
        from airflow.exceptions import AirflowFailException

        # A finished assessment is a verdict, already committed with its
        # evidence: retrying it re-runs every rule, passed ones included, and
        # reaches the same verdict hours later. AirflowFailException fails
        # the task without the retry, which stays for what it is for -- an
        # exception before the run finished (the warehouse unreachable).
        raise AirflowFailException(
            f"Quality assessment {record.quality_run_id} finished "
            f"{record.overall_status}: {record.failure_summary} "
            "(per-rule evidence is logged above this traceback)"
        )
    return {
        "quality_run_id": record.quality_run_id,
        "cadence": cadence,
        "overall_status": record.overall_status,
    }


with DAG(
    dag_id="warehouse_data_quality",
    description=(
        "Scheduled warehouse quality assessment: daily control sweep, "
        "weekly full reconciliation, monthly plausibility baselines"
    ),
    default_args=DEFAULT_ARGS,
    schedule="0 11 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["quality", "warehouse", "evidence"],
) as dag:
    finalize = PythonOperator(
        task_id="finalize_aborted_runs",
        python_callable=_finalize_aborted_runs,
    )
    assess = PythonOperator(
        task_id="run_assessment",
        python_callable=_run_assessment,
    )

    finalize >> assess
