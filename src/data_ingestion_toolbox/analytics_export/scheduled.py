"""The export as Airflow runs it: after each publication, and weekly in full.

Testable without Airflow; `dags/analytics_export_dag.py` only calls this.

- Hourly, every registered dataset is offered. A source that has published
  nothing since the current snapshot costs one small query and is skipped,
  so the hourly run is how the files follow each load without anyone
  remembering a command.
- Once a week, the hourly run is a full pass (`full=True`): every dataset is
  read even when its source has not published, which catches a corrected
  gold view. An unchanged partition still keeps its file. "Once a week" is
  counted from the last full pass that finished (`scheduled_full.json` in the
  export folder), not from a clock time, because the stack is often off: the
  first run after a week has passed does it, whenever the stack is up. One
  DAG does both so that two scheduled runs never write the same folder.
- ACS observations are left to the command line in both (see
  `SCHEDULED_EXCLUSIONS`).
- Publication states come from the glossary's copy (one query), not from
  each source's view (358 s for all of them, 2026-12-12). The copy lags a
  load until `glossary_harvest` runs, so a load made outside its DAG is
  seen after the next harvest or the weekly full pass. The command line
  reads the views (`scripts/analytics_export.py`).
- Not configured is not a failure: with `ANALYTICS_EXPORT_ROOT` unset the run
  says so and writes nothing, so a stack without the export folder does not
  fail a task every hour.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from data_ingestion_toolbox.analytics_export.catalog import build_catalog
from data_ingestion_toolbox.analytics_export.connection import (
    gold_only_connection_factory,
)
from data_ingestion_toolbox.analytics_export.export import (
    DEFAULT_MEMORY_LIMIT,
    DEFAULT_THREADS,
    EXPORT_ROOT_SETTING,
    MEMORY_LIMIT_SETTING,
    SCRATCH_SETTING,
    THREADS_SETTING,
    AnalyticsExportError,
    export_datasets,
    install_catalog,
    resolve_export_root,
    unrecorded_files,
)
from data_ingestion_toolbox.analytics_export.reader import PostgresGoldReader
from data_ingestion_toolbox.analytics_export.registry import DATASETS, Dataset
from data_ingestion_toolbox.analytics_export.target import DirectoryTarget

#: Datasets the schedule does not read, with why. Each is still exported by
#: `scripts/analytics_export.py --dataset <key>`.
SCHEDULED_EXCLUSIONS: dict[str, str] = {
    "census_acs.observations": (
        "about 2.6 billion rows: any ACS publication marks the whole source "
        "as published, and reading all of it takes about 19 hours. Run it by "
        "command until the export can tell which ACS partitions a "
        "publication changed."
    ),
}


#: Optional comma-separated sources to limit the scheduled run to; empty
#: means every registered source. For a deployment that wants only some
#: sources on a schedule, and for the orchestrated DAG test, whose warehouse
#: carries the full national geography.
SOURCES_SETTING = "ANALYTICS_EXPORT_SOURCES"

#: Milliseconds a single statement may run before Postgres cancels it and
#: that dataset fails; empty is `reader.DEFAULT_STATEMENT_TIMEOUT_MS`.
TIMEOUT_SETTING = "ANALYTICS_STATEMENT_TIMEOUT_MS"

FULL_EVERY = timedelta(days=7)
FULL_RECORD = "scheduled_full.json"


@dataclass
class ScheduledRun:
    status: str  # "not_configured", "unchanged" or "exported"
    message: str
    full: bool = False
    snapshot_id: str | None = None
    files_written: int = 0
    datasets: dict[str, str] = field(default_factory=dict)


def scheduled_datasets(sources: str = "") -> list[Dataset]:
    for key in SCHEDULED_EXCLUSIONS:
        if not any(entry.key == key for entry in DATASETS):
            raise AnalyticsExportError(f"scheduled exclusion {key} is not registered")
    chosen = {name.strip() for name in sources.split(",") if name.strip()}
    unknown = chosen - {entry.source for entry in DATASETS}
    if unknown:
        raise AnalyticsExportError(
            f"{SOURCES_SETTING} names no registered source: {', '.join(sorted(unknown))}"
        )
    return [
        entry
        for entry in DATASETS
        if entry.key not in SCHEDULED_EXCLUSIONS
        and (not chosen or entry.source in chosen)
    ]


def full_pass_due(root: Path, now: datetime) -> bool:
    """True when no full pass has finished in the last `FULL_EVERY`."""
    try:
        record = json.loads((root / FULL_RECORD).read_text(encoding="utf-8"))
        finished = datetime.fromisoformat(record["finished_at"])
    except (OSError, ValueError, KeyError, TypeError):
        return True
    return now - finished >= FULL_EVERY


def _record_full_pass(root: Path, now: datetime) -> None:
    DirectoryTarget(root).write_text(
        FULL_RECORD, json.dumps({"finished_at": now.isoformat()}) + "\n"
    )


def run_scheduled_export(
    environment: Mapping[str, str],
    variable_reader: Callable[[str], str] | None = None,
    *,
    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    export: Callable[..., Any] = export_datasets,
    catalog: Callable[..., Any] = build_catalog,
    connection_factory: Callable[[Mapping[str, str]], Any] = (
        gold_only_connection_factory
    ),
) -> ScheduledRun:
    try:
        root = resolve_export_root(variable_reader, environment)
    except AnalyticsExportError as error:
        return ScheduledRun("not_configured", str(error))
    if not root.is_dir():
        # The setting names a folder the container cannot see: the mount is
        # missing. That is a fault in a configured deployment, not a skip.
        raise AnalyticsExportError(
            f"{EXPORT_ROOT_SETTING}={root} is not a folder in this container. "
            "Is ANALYTICS_HOST_DIR mounted?"
        )
    full = full_pass_due(root, now())
    timeout = str(environment.get(TIMEOUT_SETTING) or "").strip()
    reader = PostgresGoldReader(
        connection_factory(environment),
        **({"statement_timeout_ms": int(timeout)} if timeout else {}),
    )
    summary = export(
        reader,
        root,
        scheduled_datasets(str(environment.get(SOURCES_SETTING) or "")),
        full=full,
        scratch_directory=str(environment.get(SCRATCH_SETTING) or "").strip() or None,
        memory_limit=str(environment.get(MEMORY_LIMIT_SETTING) or "").strip()
        or DEFAULT_MEMORY_LIMIT,
        threads=str(environment.get(THREADS_SETTING) or "").strip() or DEFAULT_THREADS,
        keep_going=True,
        catalog=catalog,
    )
    statuses = {outcome.key: outcome.status for outcome in summary.outcomes}
    if full:
        # Every dataset was attempted. One that failed is read again next
        # hour anyway (its source still reads as unpublished to it), so the
        # weekly pass is not repeated for it.
        _record_full_pass(root, now())
    listing = getattr(summary, "listing", None)
    if summary.snapshot_id:
        install_catalog(root, catalog, listing=listing)
    unrecorded_files(root, listing=listing)  # logged: a folder read counts them
    if summary.failures:
        # After the record and the catalog, so what finished is usable; the
        # task still fails, so the failure is seen in Airflow.
        raise AnalyticsExportError(
            f"{len(summary.failures)} dataset(s) failed, the rest finished: "
            + "; ".join(f"{item.key}: {item.error}" for item in summary.failures)
        )
    if not summary.snapshot_id:
        if summary.catalog_error:
            raise AnalyticsExportError(
                f"the catalog is out of date: {summary.catalog_error}"
            )
        return ScheduledRun(
            "unchanged",
            "nothing had changed since the current snapshot",
            full=full,
            datasets=statuses,
        )
    return ScheduledRun(
        "exported",
        f"snapshot {summary.snapshot_id}",
        full=full,
        snapshot_id=summary.snapshot_id,
        files_written=summary.files_written,
        datasets=statuses,
    )
