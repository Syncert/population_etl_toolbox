"""The second review of PR 448 (Codex, at aa967dd2): cuts and faults the
first round did not reach. Covers: ETL-141.

Synthetic gold, scratch files and the checked-out CLI only. Changed from the
reviewer's file: the `window` fixture is imported, and the three cuts at
`pending_moves.json`, a file that no longer exists, are cuts at the steps
that replaced it (a new file staged, a new file moved into `data/`).
"""

from __future__ import annotations

import json
import shutil
import sys
from dataclasses import replace

import duckdb
import psycopg2
import pytest

from data_ingestion_toolbox.analytics_export import (
    catalog,
    read_current_manifest,
    scheduled,
)
from data_ingestion_toolbox.analytics_export.reader import PostgresGoldReader
from scripts import analytics_export as cli
from tests.unit.analytics_export.test_export import FACTS, _clock
from tests.unit.analytics_export.test_export_faults_20261228 import (
    GLOSSARY_COPY,
    OTHER,
    VIEW_NOW,
    _Connection,
    _Cursor,
)
from tests.unit.analytics_export.test_pr448_breakers import (
    MAIN,
    NEW,
    OLD,
    PowerCut,
    block_install,
    interrupt,
    rows,
    snapshot,
)

pytestmark = pytest.mark.unit


def folder_rows(root):
    with duckdb.connect() as db:
        paths = [str(path) for path in (root / "data").rglob("*.parquet")]
        return db.execute(
            "SELECT year, value::INT FROM read_parquet(?, hive_partitioning=false) "
            "ORDER BY year, value",
            [paths],
        ).fetchall()


@pytest.mark.parametrize(
    "stop",
    [
        ("_catalog_in_place", 2),  # first call is now startup
        ("unpublished", 2),  # both new files written, none in data/ yet
        ("data", 2),  # both moved into data/, before the manifest
    ],
)
def test_new_recovery_boundaries(window, monkeypatch, stop):
    """Covers: ETL-141."""
    root, _, run = window
    with monkeypatch.context() as patch:
        interrupt(patch, root, stop)
        with pytest.raises(PowerCut):
            run()
    assert snapshot(root)[0] in (OLD, NEW)
    run()
    assert snapshot(root) == (NEW, 0)
    assert not list((root / "unpublished").rglob("*.parquet"))


def test_skip_must_not_delete_unrelated_catalog_files(window):
    """Covers: ETL-141."""
    root, gold, run = window
    gold.state = ("2023", "t1")
    directory = root / MAIN.parent
    analyst = directory / "warehouse-analysis.duckdb"
    with duckdb.connect(str(analyst)) as db:
        db.execute("CREATE TABLE notes AS SELECT 42 AS keep_me")
    backup = directory / "warehouse-20261206T120000Z.duckdb.bak"
    shutil.copyfile(root / MAIN, backup)
    reads = gold.csv_writes
    run()
    assert gold.csv_writes == reads and snapshot(root) == (OLD, 0)
    lost = [p.name for p in (analyst, backup) if not p.exists()]
    assert not lost, f"unrelated files removed during skip: {lost}"


@pytest.mark.parametrize("stop", [("data", 1), ("progress", 2), ("_stray_files", 1)])
def test_interrupted_full_with_equal_stamp_does_not_leave_duplicates(
    window, monkeypatch, stop
):
    """Covers: ETL-141."""
    # ADR-0016 rule 5 permits a full reread after a view definition changes.
    root, gold, run = window
    gold.state = ("2023", "t1")
    with monkeypatch.context() as patch:
        interrupt(patch, root, stop)
        with pytest.raises(PowerCut):
            run("--full")
    assert rows(root, MAIN) == OLD
    for _ in range(2):
        run()
    actual, extras = snapshot(root)
    assert actual in (OLD, NEW)
    folder = folder_rows(root)
    assert folder == actual, f"{folder=}, {actual=}, {extras=}"


def test_after_pointer_cut_a_later_full_must_read_changed_rows(window, monkeypatch):
    """Covers: ETL-141."""
    root, gold, run = window
    with monkeypatch.context() as patch:
        interrupt(patch, root, ("current.json", 1))
        with pytest.raises(PowerCut):
            run()
    run()
    after_retry = snapshot(root)
    progress = root / "progress" / f"{FACTS.key}.json"
    before_full = json.loads(progress.read_bytes())
    reads = gold.csv_writes
    gold.db.execute("UPDATE gold SET value = value + 100")
    run("--full")
    result = snapshot(root)
    assert (after_retry, result, gold.csv_writes - reads) == (
        (NEW, 0),
        ([(1980, 111), (1990, 112)], 0),
        2,
    ), (
        f"{result=}, reads during full={gold.csv_writes - reads}, checkpoint={before_full['complete']}"
    )


def test_append_only_install_error_on_first_retry_is_visible(window, monkeypatch):
    """Covers: ETL-141."""
    root, gold, run = window
    gold.db.execute("UPDATE gold SET value = value - 10")
    gold.add((1995, "55", "county:025", "m:a", 3, None, False))
    with monkeypatch.context() as patch:
        block_install(patch, root, [OSError])
        with pytest.raises(OSError, match="injected"):
            run()
    assert rows(root, MAIN) == OLD
    assert read_current_manifest(root).datasets[FACTS.key].rows == 3
    with monkeypatch.context() as patch:
        block_install(patch, root, [OSError])
        try:
            run()
        except OSError:
            return
        assert snapshot(root) == (OLD + [(1995, 3)], 0), "stale catalog and exit 0"


def test_disconnect_after_first_publish_still_builds_catalog_and_continues(
    window, monkeypatch, capsys, caplog
):
    """Covers: ETL-141."""
    # Trigger the error in COPY (after begin) and fail rollback AND close.
    root, gold, _ = window
    capsys.readouterr()
    events = []
    third = replace(OTHER, name="third", relation="gold_fixture.third_latest")
    entries = {entry.key: entry for entry in (FACTS, OTHER, third)}

    class Gone(_Connection):
        def rollback(self):
            events.append("rollback")
            raise psycopg2.InterfaceError("connection already closed")

        def close(self):
            events.append("close")
            raise psycopg2.InterfaceError("also closed")

    connections = iter([_Connection([]), Gone([]), _Connection([])])
    reader = PostgresGoldReader(lambda: next(connections), live_publication_state=True)
    for name in ("columns", "partitions", "figures"):
        monkeypatch.setattr(reader, name, getattr(gold, name))

    def write(dataset, *args):
        if dataset == OTHER:
            raise psycopg2.OperationalError("lost during COPY")
        return gold.write_csv(dataset, *args)

    def final_catalog(path):
        events.append("final")
        return catalog.build_catalog(path)

    monkeypatch.setattr(reader, "write_csv", write)
    monkeypatch.setattr(cli, "build_reader", lambda *a, **kw: reader)
    monkeypatch.setattr(cli, "dataset", entries.__getitem__)
    monkeypatch.setattr(cli, "build_catalog", final_catalog)
    argv = [
        "analytics_export",
        "--env-file",
        str(root.parent / "no-env"),
        "--root",
        str(root),
        "--scratch",
        str(root.parent),
        "--memory-limit",
        "512MB",
    ]
    for key in entries:
        argv.extend(["--dataset", key])
    monkeypatch.setattr(sys, "argv", argv)
    assert cli.main() == 1
    output = capsys.readouterr().out
    assert "OperationalError: lost during COPY" in output
    assert "1 dataset(s) failed: fixture.other" in output
    assert "InterfaceError" not in output and "connection already closed" in caplog.text
    assert events == ["rollback", "close", "final"]
    assert set(read_current_manifest(root).datasets) == {FACTS.key, third.key}
    assert rows(root, MAIN) == NEW
    with duckdb.connect(str(root / MAIN), read_only=True) as db:
        db.execute("SET file_search_path = ?", [root.as_posix()])
        assert db.execute("SELECT sum(value) FROM fixture.third").fetchone() == (23,)


@pytest.mark.parametrize("correction", [False, True])
def test_scheduled_full_confirms_stale_copy_with_view(window, monkeypatch, correction):
    """Covers: ETL-141."""
    root, gold, run = window
    gold.state = (VIEW_NOW[0], VIEW_NOW[1].isoformat())
    run()
    log = []
    reads = gold.csv_writes
    expected = GLOSSARY_COPY if correction else VIEW_NOW
    monkeypatch.setattr(
        _Cursor, "fetchall", lambda self: [("gold_fixture", *GLOSSARY_COPY)]
    )
    monkeypatch.setattr(_Cursor, "fetchone", lambda self: expected)
    monkeypatch.setattr(scheduled, "scheduled_datasets", lambda sources: [FACTS])
    monkeypatch.setattr(scheduled, "full_pass_due", lambda root, now: True)
    for method in ("columns", "partitions", "write_csv", "figures"):
        monkeypatch.setattr(PostgresGoldReader, method, getattr(gold, method))
    scheduled.run_scheduled_export(
        {"ANALYTICS_EXPORT_ROOT": str(root), "ANALYTICS_DUCKDB_MEMORY_LIMIT": "512MB"},
        now=_clock(),
        export=cli.export_datasets,
        connection_factory=lambda env: lambda: _Connection(log),
    )
    assert sum("metric_publisher" in query for query in log) == 1
    assert gold.csv_writes == reads + 2
    assert (
        read_current_manifest(root).datasets[FACTS.key].gold_published_at
        == expected[1].isoformat()
    )
    with duckdb.connect(str(root / MAIN), read_only=True) as db:
        assert db.execute(
            "SELECT gold_published_at FROM meta.freshness"
        ).fetchone() == (expected[1].isoformat(),)


def hourly(root, monkeypatch, gold, copy, log):
    monkeypatch.setattr(_Cursor, "fetchall", lambda self: [("gold_fixture", *copy)])
    monkeypatch.setattr(scheduled, "scheduled_datasets", lambda sources: [FACTS])
    monkeypatch.setattr(scheduled, "full_pass_due", lambda root, now: False)
    for method in ("columns", "partitions", "write_csv", "figures"):
        monkeypatch.setattr(PostgresGoldReader, method, getattr(gold, method))
    return scheduled.run_scheduled_export(
        {"ANALYTICS_EXPORT_ROOT": str(root), "ANALYTICS_DUCKDB_MEMORY_LIMIT": "512MB"},
        now=_clock(),
        export=cli.export_datasets,
        connection_factory=lambda env: lambda: _Connection(log),
    )


def test_hourly_after_cut_in_live_reread_with_lagging_glossary(window, monkeypatch):
    """Covers: ETL-141."""
    root, gold, run = window
    gold.db.execute("UPDATE gold SET value = value - 10")
    gold.state = (GLOSSARY_COPY[0], GLOSSARY_COPY[1].isoformat())
    run()
    gold.db.execute("UPDATE gold SET value = value + 10")
    gold.state = (VIEW_NOW[0], VIEW_NOW[1].isoformat())
    with monkeypatch.context() as patch:
        interrupt(patch, root, ("data", 1))
        with pytest.raises(PowerCut):
            run()  # no --full, real publication advanced
    result = hourly(root, monkeypatch, gold, GLOSSARY_COPY, [])
    after = snapshot(root)
    folder = folder_rows(root)
    run()  # control for a later live CLI invocation after the hourly job
    assert snapshot(root) == (NEW, 0)
    assert folder == after[0], f"{result.datasets=}, {after=}, {folder=}"


def test_glossary_null_time_must_not_erase_known_live_time(window, monkeypatch):
    """Covers: ETL-141."""
    # The glossary DDL permits a null publication_time.
    root, gold, run = window
    published = VIEW_NOW[1].isoformat()
    gold.state = (VIEW_NOW[0], published)
    run()
    log = []
    hourly(root, monkeypatch, gold, (VIEW_NOW[0], None), log)
    state = read_current_manifest(root).datasets[FACTS.key]
    with duckdb.connect(str(root / MAIN), read_only=True) as db:
        stamp = db.execute("SELECT gold_published_at FROM meta.freshness").fetchone()[0]
    lookups = sum("metric_publisher" in query for query in log)
    assert (state.gold_published_at, stamp, lookups) == (published, published, 1)


def test_cut_before_the_manifest_reuses_both_finished_partitions(window, monkeypatch):
    """Covers: ETL-141."""
    root, gold, run = window
    with monkeypatch.context() as patch:
        interrupt(patch, root, ("data", 2))
        with pytest.raises(PowerCut):
            run()
    reads = gold.csv_writes
    run()
    assert snapshot(root) == (NEW, 0)
    assert gold.csv_writes == reads, (
        "completed partitions were moved away then recopied"
    )
