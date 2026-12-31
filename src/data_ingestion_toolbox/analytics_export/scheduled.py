"""The after-load export and the operator-triggered full check (ADR-0016).

Both use the glossary copy, skip an unset root and leave the long ACS
observations read to the command line. Only the manual DAG asks for a full
pass. Unchanged partitions keep their files in either mode.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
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
from data_ingestion_toolbox.analytics_export.registry import (
    DATASETS,
    SCHEDULED_EXCLUSIONS,
    Dataset,
)
from data_ingestion_toolbox.analytics_export.status import FULL_RECORD
from data_ingestion_toolbox.analytics_export.target import DirectoryTarget

#: Optional comma-separated sources to limit the scheduled run to; empty
#: means every registered source. For a deployment that wants only some
#: sources on a schedule, and for the orchestrated DAG test, whose warehouse
#: carries the full national geography.
SOURCES_SETTING = "ANALYTICS_EXPORT_SOURCES"

#: Milliseconds a single statement may run before Postgres cancels it and
#: that dataset fails; empty is `reader.DEFAULT_STATEMENT_TIMEOUT_MS`.
TIMEOUT_SETTING = "ANALYTICS_STATEMENT_TIMEOUT_MS"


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
    """Keep the scheduling policy callable for existing direct callers.

    No automatic full check is due, regardless of the clock or the record.
    Both Airflow tasks specify their mode explicitly.
    """
    return False


def _record_full_pass(root: Path, now: datetime) -> None:
    DirectoryTarget(root).write_text(
        FULL_RECORD, json.dumps({"finished_at": now.isoformat()}) + "\n"
    )


def configured_root(
    environment: Mapping[str, str], variable_reader: Callable[[str], str] | None
) -> Path | None:
    try:
        root = resolve_export_root(variable_reader, environment)
    except AnalyticsExportError:
        return None
    if not root.is_dir():
        # The setting names a folder the container cannot see: the mount is
        # missing. That is a fault in a configured deployment, not a skip.
        raise AnalyticsExportError(
            f"{EXPORT_ROOT_SETTING}={root} is not a folder in this container. "
            "Is ANALYTICS_HOST_DIR mounted?"
        )
    return root


def run_scheduled_export(
    environment: Mapping[str, str],
    variable_reader: Callable[[str], str] | None = None,
    *,
    full: bool | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    export: Callable[..., Any] = export_datasets,
    catalog: Callable[..., Any] = build_catalog,
    connection_factory: Callable[[Mapping[str, str]], Any] = (
        gold_only_connection_factory
    ),
) -> ScheduledRun:
    root = configured_root(environment, variable_reader)
    if root is None:
        return ScheduledRun("not_configured", f"{EXPORT_ROOT_SETTING} is not set")
    if full is None:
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
        # A finished pass records that every selected dataset was
        # attempted. Individual refusals still fail the task below.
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
