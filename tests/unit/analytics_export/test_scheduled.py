"""The export in the after-load and manual DAGs (DAG-025, DAG-026)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from data_ingestion_toolbox.analytics_export import AnalyticsExportError
from data_ingestion_toolbox.analytics_export.connection import (
    gold_only_connection_factory,
)
from data_ingestion_toolbox.analytics_export.registry import DATASETS
from data_ingestion_toolbox.analytics_export.scheduled import (
    FULL_RECORD,
    SCHEDULED_EXCLUSIONS,
    full_pass_due,
    run_scheduled_export,
    scheduled_datasets,
)

pytestmark = pytest.mark.unit

NOW = datetime(2026, 12, 12, 14, 17, tzinfo=timezone.utc)


@dataclass
class _Outcome:
    key: str
    status: str
    error: str | None = None


@dataclass
class _Summary:
    snapshot_id: str | None
    outcomes: list[_Outcome] = field(default_factory=list)
    files_written: int = 0
    catalog_error: str | None = None

    @property
    def failures(self) -> list[_Outcome]:
        return [item for item in self.outcomes if item.status == "failed"]


class _Export:
    def __init__(self, summary: _Summary | Exception) -> None:
        self.summary = summary
        self.calls: list[dict[str, Any]] = []

    def __call__(self, reader: Any, root: Path, datasets: Any, **options: Any):
        self.calls.append({"root": root, "datasets": list(datasets), **options})
        if isinstance(self.summary, Exception):
            raise self.summary
        return self.summary


def _run(
    tmp_path: Path,
    export: _Export,
    now: datetime = NOW,
    *,
    full=False,
    **environment: str,
):
    built: list[Path] = []
    result = run_scheduled_export(
        {"ANALYTICS_EXPORT_ROOT": str(tmp_path), **environment},
        now=lambda: now,
        full=full,
        export=export,
        catalog=built.append,
        connection_factory=lambda values: lambda: None,
    )
    return result, built


def test_unset_root_skips_and_reads_nothing():
    """Covers: DAG-025 — a stack with no export folder skips, it does not fail."""
    export = _Export(_Summary(None))
    result = run_scheduled_export(
        {}, lambda name: "", export=export, connection_factory=lambda v: None
    )
    assert result.status == "not_configured"
    assert "ANALYTICS_EXPORT_ROOT" in result.message
    assert export.calls == []


def test_a_root_the_container_cannot_see_fails(tmp_path):
    """Covers: DAG-025 — a configured but missing mount is a fault, not a skip."""
    with pytest.raises(AnalyticsExportError, match="ANALYTICS_HOST_DIR"):
        run_scheduled_export(
            {"ANALYTICS_EXPORT_ROOT": str(tmp_path / "absent")},
            export=_Export(_Summary(None)),
            connection_factory=lambda v: None,
        )


def test_the_manual_full_run_records_it(tmp_path):
    """Covers: DAG-025, DAG-026 — the manual run reads every dataset."""
    export = _Export(
        _Summary("20261212T141700Z", [_Outcome("bls.series", "changed")], 3)
    )
    leftover = tmp_path / f"{FULL_RECORD}.writing"
    leftover.write_bytes(b"private")
    result, built = _run(tmp_path, export, full=True)
    assert leftover.read_bytes() == b"private"
    assert export.calls[0]["full"] is True
    assert result.status == "exported" and result.full
    assert result.files_written == 3
    assert built == [tmp_path]
    record = json.loads((tmp_path / FULL_RECORD).read_text(encoding="utf-8"))
    assert record == {"finished_at": NOW.isoformat()}


def test_within_a_week_only_published_sources_are_read(tmp_path):
    """Covers: DAG-025 — between full passes a run reads what was published."""
    (tmp_path / FULL_RECORD).write_text(
        json.dumps({"finished_at": (NOW - timedelta(days=6)).isoformat()}),
        encoding="utf-8",
    )
    export = _Export(_Summary(None, [_Outcome("bls.series", "skipped")]))
    result, built = _run(tmp_path, export)
    assert export.calls[0]["full"] is False
    assert result.status == "unchanged" and not result.full
    assert built == []  # no new snapshot, no new catalog


def test_a_week_after_the_last_full_pass_only_manual_runs_are_full(tmp_path):
    """Covers: DAG-025, DAG-026 — the full check requires an explicit request."""
    (tmp_path / FULL_RECORD).write_text(
        json.dumps({"finished_at": (NOW - timedelta(days=9)).isoformat()}),
        encoding="utf-8",
    )
    assert not full_pass_due(tmp_path, NOW)
    record = tmp_path / FULL_RECORD
    old = record.read_bytes()
    export = _Export(_Summary(None))
    _run(tmp_path, export)
    assert export.calls[0]["full"] is False
    assert record.read_bytes() == old
    _run(tmp_path, export, full=True)
    assert export.calls[1]["full"] is True
    assert json.loads(record.read_text()) == {"finished_at": NOW.isoformat()}
    assert not full_pass_due(tmp_path, NOW + timedelta(hours=1))
    _run(tmp_path, export, NOW + timedelta(hours=1))
    assert export.calls[2]["full"] is False


def test_a_failed_full_pass_is_not_recorded(tmp_path):
    """Covers: DAG-025, DAG-026 — a stopped manual pass leaves no record."""
    export = _Export(AnalyticsExportError("a sum disagreed"))
    with pytest.raises(AnalyticsExportError):
        _run(tmp_path, export, full=True)
    assert not (tmp_path / FULL_RECORD).exists()
    assert not full_pass_due(tmp_path, NOW)
    assert export.calls[0]["full"] is True


def test_acs_observations_are_left_to_the_command_line(tmp_path):
    """Covers: DAG-025 — the 19-hour ACS read is never started by the schedule."""
    export = _Export(_Summary(None))
    _run(tmp_path, export)
    offered = {entry.key for entry in export.calls[0]["datasets"]}
    assert "census_acs.observations" not in offered
    assert offered == {entry.key for entry in DATASETS} - set(SCHEDULED_EXCLUSIONS)
    assert {entry.key for entry in scheduled_datasets()} == offered


def test_the_scratch_setting_reaches_the_export(tmp_path):
    """Covers: DAG-025 — work files go where the deployment says."""
    export = _Export(_Summary(None))
    _run(tmp_path, export, ANALYTICS_SCRATCH_DIR="/scratch")
    assert export.calls[0]["scratch_directory"] == "/scratch"


def test_the_export_login_is_never_the_warehouse_owner():
    """Covers: DAG-025 — no gold-only login set, no connection."""
    with pytest.raises(AnalyticsExportError, match="gold-only"):
        gold_only_connection_factory({"ANALYTICS_DB_USER": "analytics"})
    assert callable(
        gold_only_connection_factory({"ANALYTICS_API_DB_USER": "api_reader"})
    )


def test_a_deployment_can_limit_the_schedule_to_some_sources(tmp_path):
    """Covers: DAG-025 — ANALYTICS_EXPORT_SOURCES limits the run; a typo fails."""
    export = _Export(_Summary(None))
    _run(tmp_path, export, ANALYTICS_EXPORT_SOURCES="bls, fred")
    assert {entry.source for entry in export.calls[0]["datasets"]} == {"bls", "fred"}
    with pytest.raises(AnalyticsExportError, match="no registered source: blss"):
        _run(tmp_path, _Export(_Summary(None)), ANALYTICS_EXPORT_SOURCES="blss")


def test_a_failed_dataset_fails_the_task_after_the_rest_finish(tmp_path):
    """Covers: DAG-025 — one slow or refused dataset does not stop the others."""
    export = _Export(
        _Summary(
            "20261212T141700Z",
            [
                _Outcome("fbi.observations", "changed"),
                _Outcome("fbi.county_agency_rates", "failed", "QueryCanceled: timeout"),
            ],
            2,
        )
    )
    built: list[Path] = []
    with pytest.raises(
        AnalyticsExportError, match="1 dataset.*county_agency_rates.*timeout"
    ):
        run_scheduled_export(
            {
                "ANALYTICS_EXPORT_ROOT": str(tmp_path),
                "ANALYTICS_STATEMENT_TIMEOUT_MS": "60000",
            },
            now=lambda: NOW,
            full=True,
            export=export,
            catalog=built.append,
            connection_factory=lambda values: lambda: None,
        )
    assert export.calls[0]["keep_going"] is True
    assert built == [tmp_path]  # what finished is usable
    assert (tmp_path / FULL_RECORD).exists()  # manual pass attempted every dataset


def test_no_record_does_not_force_after_load_and_both_dags_exclude_acs(tmp_path):
    """Covers: DAG-025, DAG-026. A fresh root does not request a full check."""
    export = _Export(_Summary(None))
    _run(tmp_path, export)
    assert not export.calls[0]["full"] and not (tmp_path / FULL_RECORD).exists()
    _run(tmp_path, export, full=True)
    assert export.calls[1]["full"]
    for call in export.calls:
        assert {e.key for e in call["datasets"]} == {e.key for e in DATASETS} - {
            "census_acs.observations"
        }
