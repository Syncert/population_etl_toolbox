# Export after a dictionary refresh

In progress, 2026-12-31. Base 1438c5ac includes the recovery, ownership,
catalog reuse and log preservation changes. No deployment or installation.

## Acceptance and dependencies

1. Query every registered dataset and the overall status offline from the
   current manifest, publication list and file sizes. Keep the catalog reusable.
2. After committed harvest work, atomically publish the list and emit a
   dataset event. Verify coalescing with the Airflow 2.9.3 scheduler.
3. Requeue newer publications at the same watermark. Exercise the path
   through harvest to the signal, preserving explicit requeue.
4. Separate the manual full check, serialize both writers in one pool and
   observe shutdown readiness without launching work. Depends on 1–3.
5. Independently bring the UI catalog builder into scripts with safe swaps.
6. Independently include the kept WAL path on a failed swap.

## Checkpoint

Read AGENTS.md, the plan workflow, testing contract prose (including
Implementation Status, fixtures, DAG and database tiers, gates and evidence),
ETL-141, DAG-002/005/025, ENV-007, ARC-001/004/008 and DB-020. DB-020's
payload row does not describe the harvest despite the existing attribution.
Read the CI evidence map (etl-unit, dag-parse, scheduler-image and
postgres-integration), adapter checklist, beta reset §7 harvest guard and
ADR-0016 rules 5, 7, 9 and 10. No new adapter, role, DDL or API contract.

Windows validation uses the supplied venv and
`python -m pytest tests/unit/analytics_export tests/dags tests/unit/shared/test_repository_hygiene.py -q -p no:cacheprovider -rfs`.
Four known Windows path and line-ending failures are outside this change.
Keep this plan active until the real scheduler and database proofs run on
Linux with the pinned dependencies. No Airflow, PostGIS or Docker here.

Part 1. The views share SQL with the in-memory CLI. Shared glossary
lookups use the list read time. A catalog exclusively for custom datasets
keeps its own views. An old-format catalog is reusable and gets the new
views at its next rebuild. Four status tests and the fixed-cost and
2026-12-28 fault suites passed (27 tests). Next verify harvest signalling.

Part 2. Split the outlet task from the committed harvest. Publication,
scheduled and single-query checks passed (14). DAG-004/015/016 also apply.
The disposable Airflow scheduler proof is written and unrun. Next exercise
the same-watermark conflict and count through the signal.

Part 3. The existing unique key and harvest guard suffice. Conditional
upsert, duplicate and forced replay, identical fingerprints, processed
count and outlet decision covered by 51 passing offline tests including
the glossary suites. PostgreSQL plus DagRun proof unrun. Next separate
the full check and verify shutdown readiness and one-slot scheduling.

Part 4. DAG-026, DEPLOY-007. Both writers use the one-slot pool.
The manual pass keeps the previous record semantics (attempted all,
task still fails for a refused dataset). The read-only shutdown command
defaults to 900 seconds. Scheduled, publication, wait, deployment and
hygiene checks passed (39 tests). The extra probe failure, deployment
and catalog evidence checks passed (12 including repeated cases). The
register contains 791 rows. Six recovery and replay cases also use the
existing full_pass_due policy function. Retained its interface with
automatic full passes disabled. Both DAGs pass their mode explicitly.
All 18 scheduling and affected recovery cases passed together. Optional
parts 5 and 6 are independent of this checkpoint.

Next pickup on Linux with Airflow 2.9.3 and the disposable PostGIS service:
`RUN_DAG_TESTS=1 python -m pytest -m dag tests/dags`. Inspect the overlap,
pool and reread proofs before activation. If the overlap proof fails,
stop and review the scheduling design. Run the full export and repository
hygiene suites there as well. No service was enabled on Windows.

## Review on Linux (2026-12-31)

- **Abandoned claims.** A harvest that is killed leaves its events `processing`,
  and nothing claimed them again (present on dev before this plan). With
  `--wait-current` that would hold every later shutdown to its timeout. So
  `process_pending_events` now also claims a `processing` event, but only
  when no harvest is alive. That is checked, not guessed from the claim's
  age (one Census refresh has taken about 40 minutes): every harvest holds a
  PostgreSQL advisory lock shared, on its claim connection, for as long as it
  works, and only a harvest that can take the lock exclusively may reclaim.
  A killed harvest loses its connection and the lock with it. Checked against
  PostgreSQL 16 with a live harvest, a killed one and two at once.
- **`--wait-current` also waits on** a failed event (a publication the list
  does not hold) and on a queued or running `glossary_harvest` (the moment
  between the refresh and the list being written).
- **Scheduler proofs run** on Airflow 2.9.3: three signals during a run give
  one following run, never two at once, and the two export DAGs share the
  one-slot pool. The overlap proof counted scheduler turns; on SQLite a run
  made from a dataset event can wait up to a second before the scheduler
  starts it, so the proof now turns until the expected state, bounded at 5 s.
