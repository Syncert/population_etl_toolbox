"""Finalize the control rows an aborted run abandoned, before assessment.

A run that stops without finishing owns the control state it started. Left
unfinished, that state is indistinguishable from work the warehouse still owes:
the slice-ledger and lineage rules count an abandoned attempt as missing work
forever, so a manually re-driven backfill can capture and publish the complete
registered window and the daily assessment still reports red. That was the
recorded live finding -- stale ``preflighted`` NASS slices and ``failed`` run
rows from aborted 1990 backfill iterations kept the sweep red while the
warehouse content was verified complete at every aggregation level.

The design decision (2026-08-31) is that **aborted runs finalize their control
rows, and that finalization happens before an assessment reads them**. The
alternative -- teaching every ledger rule to assess only the latest run per
partition -- would have made every rule carry its own notion of supersession
and would have left the control plane permanently inconsistent with itself.

This module is the sweep for runs that stopped before
:func:`data_ingestion_toolbox.capture.CaptureControl.finish_run` gained that
behavior, or that were stopped by something other than the capture control.
It is deliberately conservative:

- only runs already in a terminal aborted status are touched, so work still in
  flight is never cancelled by a background sweep;
- a request holding durable bytes finishes as ``captured``, never discarded;
- a ``success`` run is never repaired, because unfinished requests under a
  successful run are a real defect the assessment must keep reporting; and
- everything it changes is returned and logged, so a repair is inspectable
  rather than silent.

A run can also be left ``running`` by a process that no longer exists: the
stack was stopped mid-load (2026-12-03, a BEA run). Nothing will ever finish
it, so the sweep marks it ``cancelled`` as abandoned -- the decision
(2026-12-04) was a code path rather than a hand edit of run records -- and
then finalizes its requests like any other aborted run. A run is abandoned
only when it has been idle (no change to it or its requests) for
:data:`DEAD_OWNER_GRACE` *and* no Airflow DAG run that could own it is still
running, or when it has been idle for :data:`STALE_RUN_TIMEOUT` whatever
Airflow says. Bytes a run captured are never touched.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Callable, Mapping, Sequence
from uuid import UUID

from data_ingestion_toolbox.capture import (
    ABORTED_RUN_STATUSES,
    UNFINISHED_REQUEST_STATUSES,
    RunFinalization,
    finalize_run_requests,
)

logger = logging.getLogger(__name__)

#: Bounded evidence, matching the assessment's own evidence limit.
EVIDENCE_LIMIT = 20

#: Idle time after which a run no live DAG run could own is abandoned. Long
#: enough that a hand-run script between requests is never caught.
DEAD_OWNER_GRACE = timedelta(hours=2)

#: Idle time after which a run is abandoned even if Airflow cannot be asked
#: or a DAG run that started before it is still running. Longer than the
#: BLS quota pause (24 h 15 m), the longest quiet wait a live run makes.
STALE_RUN_TIMEOUT = timedelta(hours=72)

#: Clock tolerance between the Airflow and warehouse databases: a DAG run
#: that started up to this long after the capture run still counts as a
#: possible owner, so the check errs toward leaving a run alone.
OWNER_CLOCK_TOLERANCE = timedelta(minutes=5)

#: Run statuses that have not reached an outcome.
UNFINISHED_RUN_STATUSES: tuple[str, ...] = ("planned", "running")


@dataclass(frozen=True, slots=True)
class AbandonedRun:
    """One unfinished run the sweep marked abandoned, and why."""

    run_id: UUID
    source_code: str
    idle: timedelta
    reason: str


#: A ledger finalizer maps a cursor and the aborted run ids to a changed count.
LedgerFinalizer = Callable[[Any, list[str]], int]


@dataclass(frozen=True, slots=True)
class FinalizationReport:
    """Everything one sweep changed, for logging and operator inspection."""

    runs: tuple[RunFinalization, ...] = ()
    ledger_rows: Mapping[str, int] = field(default_factory=dict)
    abandoned: tuple[AbandonedRun, ...] = ()

    @property
    def requests_changed(self) -> int:
        return sum(run.changed for run in self.runs)

    @property
    def ledger_rows_changed(self) -> int:
        return sum(self.ledger_rows.values())

    @property
    def changed(self) -> int:
        return self.requests_changed + self.ledger_rows_changed + len(self.abandoned)

    def as_dict(self) -> dict[str, Any]:
        """A JSON-serializable summary for a task return value."""
        return {
            "runs_finalized": len(self.runs),
            "requests_captured": sum(run.captured for run in self.runs),
            "requests_failed": sum(run.failed for run in self.runs),
            "ledger_rows": dict(sorted(self.ledger_rows.items())),
            "run_ids": [str(run.run_id) for run in self.runs][:EVIDENCE_LIMIT],
            "runs_abandoned": [
                {
                    "run_id": str(run.run_id),
                    "source_code": run.source_code,
                    "idle_hours": round(run.idle.total_seconds() / 3600, 1),
                    "reason": run.reason,
                }
                for run in self.abandoned[:EVIDENCE_LIMIT]
            ],
        }


def _finalize_nass_slices(cursor: Any, run_ids: list[str]) -> int:
    """Retire slices an aborted USDA NASS run counted but never captured.

    ``preflighted`` means the provider's row count was read and the data
    request never followed. Under an aborted run it never will, so the slice
    is ``skipped`` -- a terminal state the ledger already understands. Slices
    that reached ``over_limit`` or ``partial`` are already terminal and are
    left exactly as they are: they are the evidence that the release was
    quarantined rather than ingested.
    """
    if not run_ids:
        return 0
    cursor.execute(
        """
        UPDATE control.usda_nass_slice AS slice
           SET status = 'skipped', updated_at = NOW()
         WHERE slice.run_id = ANY(%s::UUID[])
           AND slice.status = 'preflighted'
        """,
        (run_ids,),
    )
    return max(cursor.rowcount, 0)


#: Source-owned ledgers whose rows an aborted run must also finalize. The
#: ACS, BLS, and FRED ledgers are deliberately absent: they carry no run
#: linkage and are declarative registries of configured work, so a ``planned``
#: row there means the warehouse genuinely still owes that slice -- exactly
#: what those rules exist to report.
LEDGER_FINALIZERS: Mapping[str, LedgerFinalizer] = {
    "control.usda_nass_slice": _finalize_nass_slices,
}


_UNFINISHED_RUNS = """
    SELECT run.run_id, run.source_code, run.started_at, run.created_at,
           run.updated_at,
           GREATEST(run.updated_at, MAX(request.updated_at)) AS last_activity,
           NOW() AS observed_at
      FROM control.ingestion_run AS run
      LEFT JOIN control.ingestion_request AS request
        ON request.run_id = run.run_id
     WHERE run.status = ANY(%s){clause}
     GROUP BY run.run_id, run.source_code, run.started_at, run.created_at,
              run.updated_at
     ORDER BY run.source_code, run.run_id
"""

#: Only a run still unfinished and unchanged since it was read is marked, so
#: a run that moved on between the read and the write is left alone.
_ABANDON_RUN = """
    UPDATE control.ingestion_run
       SET status = 'cancelled',
           started_at = COALESCE(started_at, created_at),
           finished_at = GREATEST(NOW(), COALESCE(started_at, created_at)),
           error_summary = %s,
           updated_at = NOW()
     WHERE run_id = %s
       AND source_code = %s
       AND status = ANY(%s)
       AND updated_at = %s
"""


def abandonment_reason(
    *,
    run_started_at: datetime | None,
    idle: timedelta,
    live_dag_run_starts: Sequence[datetime] | None,
    grace: timedelta = DEAD_OWNER_GRACE,
    timeout: timedelta = STALE_RUN_TIMEOUT,
) -> str | None:
    """Why an unfinished run is abandoned, or ``None`` to leave it running.

    ``live_dag_run_starts`` is when each Airflow DAG run still running began;
    ``None`` means Airflow could not be asked, and only the timeout applies.
    A capture run is started by a task inside a DAG run, so a DAG run that
    could own it began no later than it did.
    """
    if idle >= timeout:
        return (
            f"abandoned: no activity for {idle.total_seconds() / 3600:.1f} h "
            f"(timeout {timeout.total_seconds() / 3600:.0f} h)"
        )
    if live_dag_run_starts is None or idle < grace:
        return None
    if run_started_at is not None and any(
        start <= run_started_at + OWNER_CLOCK_TOLERANCE for start in live_dag_run_starts
    ):
        return None
    return (
        "abandoned: no Airflow DAG run that could own it is still running "
        f"and no activity for {idle.total_seconds() / 3600:.1f} h"
    )


def abandon_stale_runs(
    cursor: Any,
    *,
    live_dag_run_starts: Sequence[datetime] | None,
    source_code: str | None = None,
    grace: timedelta = DEAD_OWNER_GRACE,
    timeout: timedelta = STALE_RUN_TIMEOUT,
) -> tuple[AbandonedRun, ...]:
    """Mark unfinished runs whose owner is gone as ``cancelled`` (abandoned).

    Their requests are left for :func:`finalize_run_requests`, which the
    caller runs next in the same transaction.
    """
    clause = ""
    parameters: list[Any] = [list(UNFINISHED_RUN_STATUSES)]
    if source_code:
        clause = " AND run.source_code = %s"
        parameters.append(source_code.strip().upper())
    cursor.execute(_UNFINISHED_RUNS.format(clause=clause), tuple(parameters))
    abandoned: list[AbandonedRun] = []
    for (
        run_id,
        run_source,
        started_at,
        created_at,
        updated_at,
        last_activity,
        observed_at,
    ) in cursor.fetchall():
        idle = observed_at - (last_activity or updated_at)
        reason = abandonment_reason(
            run_started_at=started_at or created_at,
            idle=idle,
            live_dag_run_starts=live_dag_run_starts,
            grace=grace,
            timeout=timeout,
        )
        if reason is None:
            continue
        cursor.execute(
            _ABANDON_RUN,
            (
                reason,
                str(run_id),
                run_source,
                list(UNFINISHED_RUN_STATUSES),
                updated_at,
            ),
        )
        if cursor.rowcount and cursor.rowcount > 0:
            abandoned.append(AbandonedRun(run_id, run_source, idle, reason))
    return tuple(abandoned)


def find_aborted_runs(
    cursor: Any, source_code: str | None = None
) -> list[tuple[UUID, str]]:
    """Return runs that stopped without finalizing their control rows."""
    clause = ""
    parameters: list[Any] = [
        sorted(ABORTED_RUN_STATUSES),
        list(UNFINISHED_REQUEST_STATUSES),
    ]
    if source_code:
        clause = " AND run.source_code = %s"
        parameters.append(source_code.strip().upper())
    cursor.execute(
        f"""
        SELECT DISTINCT run.run_id, run.source_code
          FROM control.ingestion_run AS run
         WHERE run.status = ANY(%s)
           AND (
               EXISTS (
                   SELECT 1 FROM control.ingestion_request AS request
                    WHERE request.run_id = run.run_id
                      AND request.status = ANY(%s)
               )
               OR EXISTS (
                   SELECT 1 FROM control.usda_nass_slice AS slice
                    WHERE slice.run_id = run.run_id
                      AND slice.status = 'preflighted'
               )
           ){clause}
         ORDER BY run.source_code, run.run_id
        """,
        tuple(parameters),
    )
    return [(row[0], row[1]) for row in cursor.fetchall()]


def finalize_aborted_runs(
    connection: Any,
    *,
    source_code: str | None = None,
    abandon_stale: bool = False,
    live_dag_run_starts: Sequence[datetime] | None = None,
) -> FinalizationReport:
    """Finalize every aborted run's control rows in one transaction.

    The caller owns the transaction so this composes with the assessment that
    follows it: either the control plane is consistent before the rules read
    it, or nothing changed and the assessment reports the inconsistency.

    With ``abandon_stale``, unfinished runs whose owner is gone are first
    marked abandoned (:func:`abandon_stale_runs`), so their requests are
    finalized in the same pass.
    """
    with connection.cursor() as cursor:
        abandoned: tuple[AbandonedRun, ...] = ()
        if abandon_stale:
            abandoned = abandon_stale_runs(
                cursor,
                live_dag_run_starts=live_dag_run_starts,
                source_code=source_code,
            )
            for run in abandoned:
                logger.warning(
                    "Run %s (%s) left unfinished; marked cancelled: %s",
                    run.run_id,
                    run.source_code,
                    run.reason,
                )
        aborted = find_aborted_runs(cursor, source_code)
        if not aborted:
            return FinalizationReport(abandoned=abandoned)
        run_ids = [str(run_id) for run_id, _ in aborted]
        runs = tuple(
            finalize_run_requests(cursor, run_id, run_source)
            for run_id, run_source in aborted
        )
        ledger_rows = {
            name: finalizer(cursor, run_ids)
            for name, finalizer in LEDGER_FINALIZERS.items()
        }
    report = FinalizationReport(
        runs=tuple(run for run in runs if run.changed),
        ledger_rows={name: count for name, count in ledger_rows.items() if count},
        abandoned=abandoned,
    )
    if report.changed:
        logger.warning(
            "Finalized %d aborted run(s) before assessment: %d request(s) "
            "(%d already captured, %d failed) and %d source ledger row(s). "
            "Run ids: %s",
            len(report.runs),
            report.requests_changed,
            sum(run.captured for run in report.runs),
            sum(run.failed for run in report.runs),
            report.ledger_rows_changed,
            ", ".join(str(run.run_id) for run in report.runs[:EVIDENCE_LIMIT]),
        )
    return report
