"""The three export faults of the 2026-12-28 FBI reload window, each held by a
test that fails on the code that had it.

1. A reread of a release moved the source's own publication time, but the
   export read the glossary's copy, which had not been harvested since, and
   a normal run skipped the source as "nothing published".
2. A run cut off between datasets had moved replaced files to
   `superseded/` while the catalog still named them: the catalog was built
   only at the end of a run.
3. The export's DuckDB step was given 4 GB and 4 threads by default, more
   than a run in a capped load window can spare.

Covers: ETL-141
"""

from __future__ import annotations

import functools
import importlib
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Self

import duckdb
import psycopg2
import pytest

from data_ingestion_toolbox.analytics_export import (
    AnalyticsExportError,
    build_catalog,
    export_datasets,
    read_current_manifest,
)
from data_ingestion_toolbox.analytics_export.catalog import (
    CATALOG_DIRECTORY,
    CATALOG_NAME,
)
from data_ingestion_toolbox.analytics_export import export as export_module
from data_ingestion_toolbox.analytics_export.reader import PostgresGoldReader
from data_ingestion_toolbox.analytics_export.registry import Dataset
from data_ingestion_toolbox.analytics_export.scheduled import run_scheduled_export
from tests.unit.analytics_export.test_export import COLUMNS, FACTS, StandInGold, _clock

pytestmark = pytest.mark.unit

GLOSSARY_COPY = ("2026-12-15", datetime(2026, 12, 15, 14, 42, tzinfo=timezone.utc))
VIEW_NOW = ("2026-12-15", datetime(2026, 12, 28, 13, 53, tzinfo=timezone.utc))


# --- 1. a reread that changed rows ----------------------------------------


class _Cursor:
    """The glossary's copy says the 12-15 publication; the source's own view
    says the 12-28 reread. Every statement is logged."""

    def __init__(self, log: list[str]) -> None:
        self.log = log
        self._last = ""

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, statement: Any, parameters: Any = None) -> None:
        self._last = str(statement)
        self.log.append(self._last)

    def fetchone(self) -> tuple[str, datetime]:
        assert "metric_publisher" in self._last
        return VIEW_NOW

    def fetchall(self) -> list[tuple[str, str, datetime]]:
        assert "dim_metric_catalog" in self._last
        return [("gold_fbi", *GLOSSARY_COPY)]


class _Connection:
    def __init__(self, log: list[str]) -> None:
        self.log = log

    def set_session(self, **_: Any) -> None:
        return None

    def cursor(self) -> _Cursor:
        return _Cursor(self.log)

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        return None


def test_the_command_line_reads_each_source_s_own_publication_state(monkeypatch):
    """Covers: ETL-141 — a reread the glossary has not harvested yet is seen by a normal command-line export."""
    script = importlib.import_module("scripts.analytics_export")
    log: list[str] = []
    monkeypatch.setattr(script.psycopg2, "connect", lambda **_: _Connection(log))

    reader = script.build_reader({"ANALYTICS_EXPORT_DB_USER": "export"}, {})
    reader.begin()
    try:
        state = reader.publisher_state("gold_fbi")
    finally:
        reader.end()

    assert state == (VIEW_NOW[0], VIEW_NOW[1].isoformat())
    assert not any("dim_metric_catalog" in line for line in log)


def test_the_glossary_copy_stays_available_and_is_read_once():
    """Covers: ETL-141 — the cheap copy is still one query for every source when asked for."""
    log: list[str] = []
    reader = PostgresGoldReader(lambda: _Connection(log), live_publication_state=False)
    for _ in range(3):
        reader.begin()
        assert reader.publisher_state("gold_fbi") == (
            GLOSSARY_COPY[0],
            GLOSSARY_COPY[1].isoformat(),
        )
        reader.end()
    assert sum("dim_metric_catalog" in line for line in log) == 1
    assert not any("metric_publisher" in line for line in log)


def _cli(monkeypatch, tmp_path, gold: StandInGold, *flags: str) -> list[str]:
    """Run the real command line against a fake database: the connection
    answers the publication-state queries (glossary copy 12-15, the source's
    view 12-28) and the reader's data methods come from `gold`. Returns the
    statements sent."""
    script = importlib.import_module("scripts.analytics_export")
    log: list[str] = []
    monkeypatch.setattr(script.psycopg2, "connect", lambda **_: _Connection(log))
    monkeypatch.setattr(
        _Cursor, "fetchall", lambda self: [("gold_fixture", *GLOSSARY_COPY)]
    )
    for method in ("columns", "partitions", "write_csv", "figures"):
        monkeypatch.setattr(PostgresGoldReader, method, getattr(gold, method))
    monkeypatch.setattr(script, "dataset", lambda key: FACTS)
    monkeypatch.setattr(
        script, "export_datasets", functools.partial(export_datasets, now=_clock())
    )
    monkeypatch.setattr(script, "build_catalog", lambda root, **_: root)
    env = tmp_path / "stack.env"
    env.write_text("ANALYTICS_EXPORT_DB_USER=export\n", encoding="utf-8")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "analytics_export",
            "--env-file",
            str(env),
            "--root",
            str(tmp_path / "root"),
            "--scratch",
            str(tmp_path),
            "--dataset",
            FACTS.key,
            *flags,
        ],
    )
    assert script.main() == 0
    return log


def test_a_normal_command_line_run_exports_a_reread_the_glossary_has_not_seen(
    monkeypatch, tmp_path, capsys
):
    """Covers: ETL-141 — the 12-28 case end to end: the last export took the 12-15 publication, the source was reread on 12-28 with a changed row, the glossary still says 12-15; a plain run must read and export it."""
    gold = StandInGold()
    gold.add(
        (1990, "55", "state:55|county:025", "m:a", 1, None, False),
        (1980, "55", "state:55|county:025", "m:a", 2, None, False),
    )
    gold.state = (GLOSSARY_COPY[0], GLOSSARY_COPY[1].isoformat())
    root = tmp_path / "root"
    export_datasets(gold, root, [FACTS], now=_clock())  # the 12-21 export
    gold.db.execute("UPDATE gold SET value = 3 WHERE year = 1980")  # the reread
    reads = gold.csv_writes

    _cli(monkeypatch, tmp_path, gold)

    state = read_current_manifest(root).datasets[FACTS.key]
    assert gold.csv_writes > reads, "the reread was skipped"
    assert state.gold_published_at == VIEW_NOW[1].isoformat()
    assert "changed" in capsys.readouterr().out


def test_a_reread_with_no_changed_row_rewrites_nothing(tmp_path):
    """Covers: ETL-141 — a new publication time reads the source; only changed partitions get new files."""
    gold = StandInGold()
    gold.add(
        (1990, "55", "state:55|county:025", "m:a", 1, None, False),
        (1980, "55", "state:55|county:025", "m:a", 2, None, False),
    )
    gold.state = (GLOSSARY_COPY[0], GLOSSARY_COPY[1].isoformat())
    export_datasets(gold, tmp_path, [FACTS], now=_clock())
    reads = gold.csv_writes

    # Not published again: not read at all.
    summary = export_datasets(gold, tmp_path, [FACTS], now=_clock())
    assert summary.outcomes[0].status == "skipped" and gold.csv_writes == reads

    # Reread with no row changed: read, every file kept.
    gold.state = (VIEW_NOW[0], VIEW_NOW[1].isoformat())
    summary = export_datasets(gold, tmp_path, [FACTS], now=_clock())
    assert summary.outcomes[0].status == "unchanged"
    assert summary.files_written == 0


def test_the_dry_run_makes_the_export_s_own_skip_decision(
    monkeypatch, tmp_path, capsys
):
    """Covers: ETL-141 — --dry-run says "read" where a run would read: --full, --only, an incomplete dataset, a missing file."""
    gold = StandInGold()
    gold.add((1990, "55", "state:55|county:025", "m:a", 1, None, False))
    gold.state = (VIEW_NOW[0], VIEW_NOW[1].isoformat())
    root = tmp_path / "root"
    export_datasets(gold, root, [FACTS], now=_clock())

    def verdict(*flags: str) -> str:
        _cli(monkeypatch, tmp_path, gold, "--dry-run", *flags)
        return capsys.readouterr().out.split()[1]

    assert verdict() == "skip"
    assert verdict("--full") == "read"
    assert verdict("--only", "year=1990") == "read"
    next((root / "data").rglob("*.parquet")).unlink()
    assert verdict() == "read"


# --- 2. a run cut off between datasets ------------------------------------

OTHER = Dataset(
    source="fixture",
    name="other",
    relation="gold_fixture.other_latest",
    publisher_schema="gold_fixture",
    sort_by=("metric_code",),
)


class _CutOff(BaseException):
    """The stack stopped under the run (not an error `keep_going` catches)."""


class _StopsAtOther(StandInGold):
    def __init__(self) -> None:
        super().__init__()
        self.stop = False

    def write_csv(self, dataset, columns, keys, path: Path) -> None:
        if self.stop and dataset.key == OTHER.key:
            raise _CutOff()
        super().write_csv(dataset, columns, keys, path)


def _every_view_resolves(root: Path) -> list[tuple[str, int]]:
    connection = duckdb.connect(
        str(root / CATALOG_DIRECTORY / CATALOG_NAME), read_only=True
    )
    try:
        connection.execute(f"SET file_search_path = '{root.as_posix()}'")
        views = connection.execute(
            "SELECT schema_name, view_name FROM duckdb_views() WHERE NOT internal "
            "ORDER BY 1, 2"
        ).fetchall()
        return [
            (
                f"{schema}.{name}",
                connection.execute(
                    f'SELECT count(*) FROM "{schema}"."{name}"'
                ).fetchone()[0],
            )
            for schema, name in views
        ]
    finally:
        connection.close()


def _seed(gold: StandInGold) -> None:
    gold.add(
        (1990, "55", "state:55|county:025", "m:a", 1, None, False),
        (1980, "55", "state:55|county:025", "m:a", 2, None, False),
    )


def test_a_run_cut_off_after_a_changed_dataset_leaves_a_catalog_that_resolves(
    tmp_path,
):
    """Covers: ETL-141 — a run stopped between datasets leaves every catalog view naming files that exist."""
    gold = _StopsAtOther()
    _seed(gold)
    export_datasets(gold, tmp_path, [FACTS, OTHER], now=_clock())
    build_catalog(tmp_path)  # what the command does at the end of a run
    assert _every_view_resolves(tmp_path) == [
        ("fixture.observations", 2),
        ("fixture.other", 2),
    ]

    # A reread changes a row, and the stack stops while the second dataset
    # is read: after the first was published and its old file moved aside.
    gold.db.execute("UPDATE gold SET value = 3 WHERE year = 1980")
    gold.state = ("2023", "t2")
    gold.stop = True
    with pytest.raises(_CutOff):
        export_datasets(gold, tmp_path, [FACTS, OTHER], now=_clock())

    assert list((tmp_path / "superseded").rglob("*.parquet"))  # one was moved
    assert _every_view_resolves(tmp_path) == [
        ("fixture.observations", 2),
        ("fixture.other", 2),
    ]
    rows = duckdb.connect(
        str(tmp_path / CATALOG_DIRECTORY / CATALOG_NAME), read_only=True
    )
    try:
        rows.execute(f"SET file_search_path = '{tmp_path.as_posix()}'")
        assert rows.execute(
            "SELECT value FROM fixture.observations WHERE year = 1980"
        ).fetchall() == [(3,)]
    finally:
        rows.close()


def test_replaced_files_stay_while_the_catalog_in_place_still_names_them(tmp_path):
    """Covers: ETL-141 — when the new catalog cannot replace the old (held open), nothing it names is moved."""
    gold = StandInGold()
    _seed(gold)
    export_datasets(gold, tmp_path, [FACTS], now=_clock())
    build_catalog(tmp_path)
    before = sorted(p.name for p in (tmp_path / "data").rglob("*.parquet"))

    def held_open(root: Path, *, manifest=None, **_: Any) -> Path:
        # build_catalog's answer when the old file cannot be replaced.
        return root / CATALOG_DIRECTORY / f"warehouse-{manifest.snapshot_id}.duckdb"

    gold.db.execute("UPDATE gold SET value = 3 WHERE year = 1980")
    gold.state = ("2023", "t2")
    export_datasets(gold, tmp_path, [FACTS], now=_clock(), catalog=held_open)

    assert not (tmp_path / "superseded").exists()
    after = sorted(p.name for p in (tmp_path / "data").rglob("*.parquet"))
    assert set(before) < set(after)  # the new file is there, the old one kept
    assert _every_view_resolves(tmp_path) == [("fixture.observations", 2)]

    # The next run whose catalog is in place moves the leftover aside.
    gold.db.execute("UPDATE gold SET value = 4 WHERE year = 1990")
    gold.state = ("2023", "t3")
    export_datasets(gold, tmp_path, [FACTS], now=_clock())
    files = list((tmp_path / "data").rglob("*.parquet"))
    state = read_current_manifest(tmp_path).datasets[FACTS.key]
    assert sorted(p.relative_to(tmp_path).as_posix() for p in files) == sorted(
        item.path for item in state.files
    )


# --- 3. the export's own memory -------------------------------------------


class _Recording:
    """Wraps a DuckDB connection and keeps every SET statement."""

    def __init__(self, inner: Any, log: list[str]) -> None:
        self._inner, self._log = inner, log

    def execute(self, statement: str, *args: Any):
        if statement.startswith("SET "):
            self._log.append(statement)
        return self._inner.execute(statement, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _settings(monkeypatch, tmp_path, **options) -> list[str]:
    log: list[str] = []
    real = duckdb.connect

    def connect(*args: Any, **kwargs: Any):
        connection = real(*args, **kwargs)
        return _Recording(connection, log) if not args else connection

    monkeypatch.setattr(duckdb, "connect", connect)
    gold = StandInGold()
    gold.add((1990, "55", "state:55|county:025", "m:a", 1, None, False))
    export_datasets(gold, tmp_path, [FACTS], now=_clock(), **options)
    return log


def test_the_export_gives_duckdb_one_gigabyte_and_two_threads_by_default(
    monkeypatch, tmp_path
):
    """Covers: ETL-141 — the default leaves the capped window room (it was 4 GB and 4 threads)."""
    log = _settings(monkeypatch, tmp_path)
    assert getattr(export_module, "DEFAULT_MEMORY_LIMIT", "4GB") == "1GB"
    assert getattr(export_module, "DEFAULT_THREADS", 4) == 2
    assert "SET memory_limit = '1GB'" in log
    assert "SET threads = 2" in log


def test_a_run_can_set_duckdb_memory_and_a_bad_size_is_refused(monkeypatch, tmp_path):
    """Covers: ETL-141 — the limit is the operator's, and only a size reaches the SET statement."""
    log = _settings(monkeypatch, tmp_path, memory_limit="512MB", threads="1")
    assert "SET memory_limit = '512MB'" in log and "SET threads = 1" in log
    with pytest.raises(AnalyticsExportError, match="not a size"):
        export_datasets(
            StandInGold(), tmp_path / "x", [FACTS], memory_limit="1GB'; DROP x; --"
        )
    with pytest.raises(AnalyticsExportError, match="threads"):
        export_datasets(StandInGold(), tmp_path / "y", [FACTS], threads=0)


def test_the_schedule_passes_the_configured_duckdb_memory(tmp_path):
    """Covers: ETL-141 — the hourly run takes ANALYTICS_DUCKDB_MEMORY_LIMIT and _THREADS."""
    calls: list[dict[str, Any]] = []

    class _Summary:
        snapshot_id = None
        outcomes: list = []
        files_written = 0
        failures: list = []
        catalog_error = None

    def export(reader: Any, root: Path, datasets: Any, **options: Any):
        calls.append(options)
        return _Summary()

    run_scheduled_export(
        {
            "ANALYTICS_EXPORT_ROOT": str(tmp_path),
            "ANALYTICS_DUCKDB_MEMORY_LIMIT": "768MB",
            "ANALYTICS_DUCKDB_THREADS": "1",
        },
        now=lambda: datetime(2026, 12, 28, tzinfo=timezone.utc),
        export=export,
        catalog=lambda root, **_: root,
        connection_factory=lambda values: lambda: None,
    )
    assert calls[0]["memory_limit"] == "768MB"
    assert calls[0]["threads"] == "1"


assert COLUMNS  # the stand-in's columns are the shared fixture's


# --- the stack stopping under a run ---------------------------------------


class _Gone(_Connection):
    """A connection the server closed: every call fails as psycopg2 does."""

    def cursor(self) -> _Cursor:
        raise psycopg2.OperationalError("server closed the connection unexpectedly")

    def rollback(self) -> None:
        raise psycopg2.InterfaceError("connection already closed")


def test_a_closed_connection_keeps_the_first_error_and_keep_going_goes_on(tmp_path):
    """Covers: ETL-141 — rollback on a connection the server closed must not replace the database error or escape keep_going."""
    reader = PostgresGoldReader(lambda: _Gone([]), live_publication_state=True)
    with pytest.raises(psycopg2.OperationalError, match="server closed"):
        try:
            reader.begin()
        finally:
            reader.end()

    summary = export_datasets(
        reader, tmp_path, [FACTS, OTHER], now=_clock(), keep_going=True
    )
    assert [o.status for o in summary.outcomes] == ["failed", "failed"]
    assert "server closed" in summary.outcomes[0].error
