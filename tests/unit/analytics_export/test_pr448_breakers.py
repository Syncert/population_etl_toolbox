"""Interrupt the actual CLI on tiny, isolated Parquet snapshots. Covers: ETL-141."""

from __future__ import annotations

import json
import os
import shutil
import sys
from collections import Counter
from functools import partial
from pathlib import Path

import duckdb
import pytest

from data_ingestion_toolbox.analytics_export import (
    catalog,
    export,
    export_datasets,
    read_current_manifest,
    scheduled,
    target,
)
from data_ingestion_toolbox.analytics_export.reader import PostgresGoldReader
from scripts import analytics_export as cli
from tests.unit.analytics_export.test_export import FACTS, StandInGold, _clock
from tests.unit.analytics_export.test_export_faults_20261228 import (
    GLOSSARY_COPY,
    OTHER,
    VIEW_NOW,
    _Connection,
    _Cursor,
)

pytestmark = pytest.mark.unit
MAIN = Path("catalog/warehouse.duckdb")
UI = Path("workspace/warehouse_catalog.duckdb")
OLD = [(1980, 1), (1990, 2)]
NEW = [(1980, 11), (1990, 12)]


class PowerCut(BaseException):
    """Escape both keep_going and the catalog's Exception handler."""


@pytest.fixture
def window(tmp_path, monkeypatch):
    """Use distinct snapshot IDs and the real CLI's final catalog decision."""
    connect = duckdb.connect
    monkeypatch.setattr(
        duckdb,
        "connect",
        partial(connect, config={"memory_limit": "512MB", "threads": 2}),
    )
    # Keep the real catalog DDL, views and file replacement, omit unrelated labels.
    monkeypatch.setattr(catalog, "metric_definition_rows", lambda: [])
    root = tmp_path / "export"
    gold = StandInGold()
    gold.add(*[(y, "55", "county:025", "m:a", v, None, False) for y, v in OLD])
    monkeypatch.setattr(cli, "build_reader", lambda *a, **kw: gold)
    monkeypatch.setattr(cli, "dataset", lambda key: FACTS)
    monkeypatch.setattr(cli, "export_datasets", partial(export_datasets, now=_clock()))

    def run(*args):
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "analytics_export",
                "--env-file",
                str(tmp_path / "no-env"),
                "--root",
                str(root),
                "--scratch",
                str(tmp_path),
                "--dataset",
                FACTS.key,
                "--memory-limit",
                "512MB",
                "--threads",
                "2",
                *args,
            ],
        )
        assert cli.main() == 0

    try:
        run()
        # A second, independently rebuilt fixed file list, as in the window.
        # The external UI builder is not part of the checkout.
        (root / UI).parent.mkdir()
        shutil.copyfile(root / MAIN, root / UI)
        assert rows(root, MAIN) == rows(root, UI) == OLD
        gold.db.execute("UPDATE gold SET value = value + 10")
        gold.state = ("2023", "t2")
        yield root, gold, run
    finally:
        gold.db.close()


def rows(root, name):
    with duckdb.connect(str(root / name), read_only=True) as db:
        db.execute("SET file_search_path = ?", [root.as_posix()])
        return db.execute(
            "SELECT year, value::INT FROM fixture.observations ORDER BY year"
        ).fetchall()


def snapshot(root):
    manifest = read_current_manifest(root)
    paths = {item.path for item in manifest.datasets[FACTS.key].files}
    actual = {
        p.relative_to(root).as_posix() for p in (root / "data").rglob("*.parquet")
    }
    assert paths <= actual, "current.json names missing files"
    return rows(root, MAIN), len(actual - paths)


def interrupt(patch, root, stop):
    """Cut after each durable step, including between the two file moves."""
    counts = Counter()

    def point(name):
        counts[name] += 1
        if (name, counts[name]) == stop:
            raise PowerCut

    def swap(install, src, dst):
        path = Path(dst)
        if path == root / MAIN:
            point("built")
        install(src, dst)
        if not path.is_relative_to(root):
            return
        part = path.relative_to(root).parts[0]
        if part == "progress" and json.loads(path.read_bytes())["complete"]:
            part = "finished"
        point(part)

    patch.setattr(os, "replace", partial(swap, os.replace))
    patch.setattr(target, "_rename_data", partial(swap, target._rename_data))

    def after(module, name):
        original = getattr(module, name)

        def call(*args, **kwargs):
            result = original(*args, **kwargs)
            point(name)
            return result

        patch.setattr(module, name, call)

    after(export, "_stray_files")
    after(catalog, "_load_metric_definitions")
    after(export, "_catalog_in_place")
    after(export, "_move_replaced_aside")


@pytest.mark.parametrize(
    "step,n",
    [
        ("data", 1),
        ("progress", 1),
        ("data", 2),
        ("progress", 2),
        ("manifests", 1),
        ("current.json", 1),
        ("finished", 1),
        ("_stray_files", 1),
        ("_load_metric_definitions", 1),
        ("built", 1),
        ("catalog", 1),
        ("_catalog_in_place", 1),
        ("_stray_files", 2),
        ("superseded", 1),
        ("superseded", 2),
        ("_move_replaced_aside", 1),
        ("built", 2),
        ("catalog", 2),
    ],
)
def test_ordinary_retry_restores_catalog_and_folder_after_cut(
    window, monkeypatch, step, n
):
    """Covers: ETL-141. Check both views before any attempt at recovery."""
    root, _, run = window
    with monkeypatch.context() as patch:
        interrupt(patch, root, (step, n))
        with pytest.raises(PowerCut):
            run()

    at_cut, extras = snapshot(root)
    moved = len(list((root / "superseded").rglob("*.parquet")))
    assert at_cut in (OLD, NEW)
    if moved:
        assert at_cut == NEW
        with pytest.raises(duckdb.IOException, match="No files found"):
            rows(root, UI)
    else:
        assert rows(root, UI) == OLD
    run()
    retry = snapshot(root)
    # Check the forced recovery independently, even if normal recovery failed.
    run("--full")
    assert snapshot(root) == (NEW, 0)
    shutil.copyfile(root / MAIN, root / UI)
    assert rows(root, UI) == NEW
    assert retry == (NEW, 0), f"{at_cut=}, {extras=}, {moved=}, {retry=}"


def block_install(patch, root, failures):
    """Exercise build_catalog's actual PermissionError and generic error paths."""
    replace = os.replace
    errors = iter(failures)

    def swap(src, dst):
        if Path(dst) == root / MAIN:
            error = next(errors, None)
            if error:
                raise error("injected during catalog install")
        replace(src, dst)

    patch.setattr(os, "replace", swap)


@pytest.mark.parametrize("failure", [PermissionError, OSError])
@pytest.mark.parametrize("attempts", [1, 2, 3])
def test_unlock_then_normal_retry_finishes_deferred_work(
    window, monkeypatch, failure, attempts
):
    """Covers: ETL-141. A catalog may become writable on any of three attempts."""
    root, _, run = window
    with monkeypatch.context() as patch:
        block_install(patch, root, [failure] * attempts)
        if failure is OSError and attempts == 3:
            with pytest.raises(OSError, match="injected"):
                run()
        else:
            run()
    assert rows(root, MAIN) == (OLD if attempts == 3 else NEW)
    if attempts == 3:
        assert rows(root, UI) == OLD
        assert snapshot(root) == (OLD, 2)
    run()
    retry = snapshot(root)
    run("--full")
    assert snapshot(root) == (NEW, 0)
    assert retry == (NEW, 0)


def test_published_alternate_catalog_does_not_dangle_after_next_change(
    window, monkeypatch
):
    """Covers: ETL-141. Check the alternate path actually returned to a user."""
    root, gold, run = window
    with monkeypatch.context() as patch:
        block_install(patch, root, [PermissionError] * 3)
        run()
    (alternate,) = (root / "catalog").glob("warehouse-*.duckdb")
    assert rows(root, alternate) == NEW
    assert rows(root, MAIN) == OLD
    gold.state = ("2023", "t3")
    gold.db.execute("UPDATE gold SET value = value + 10")
    run()
    assert snapshot(root) == ([(1980, 21), (1990, 22)], 0)
    if alternate.exists():
        assert rows(root, alternate) == NEW


def test_append_only_change_reaches_catalog_on_retry(window, monkeypatch):
    """Covers: ETL-141. No obsolete file means no intermediate catalog build."""
    root, gold, run = window
    gold.db.execute("UPDATE gold SET value = value - 10")
    gold.add((1995, "55", "county:025", "m:a", 3, None, False))

    def cut_before_final_build(root):
        raise PowerCut

    with monkeypatch.context() as patch:
        patch.setattr(cli, "build_catalog", cut_before_final_build)
        with pytest.raises(PowerCut):
            run()
    assert read_current_manifest(root).datasets[FACTS.key].rows == 3
    run()
    retry = snapshot(root)
    run("--full")
    assert snapshot(root) == (OLD + [(1995, 3)], 0)
    assert retry == snapshot(root)


@pytest.mark.parametrize(
    "stop",
    [("manifests", 2), ("catalog", 1), ("superseded", 1), ("superseded", 2), None],
)
def test_second_dataset_install_recovers_deferred_first_dataset(
    window, monkeypatch, stop
):
    """Covers: ETL-141. Both datasets share one manifest name during a pass."""
    root, gold, run = window
    monkeypatch.setattr(
        cli, "dataset", {FACTS.key: FACTS, OTHER.key: OTHER}.__getitem__
    )
    both = ("--dataset", OTHER.key)
    gold.db.execute("UPDATE gold SET value = value - 10")
    gold.state = ("2023", "t1")
    run(*both)
    gold.db.execute("UPDATE gold SET value = value + 10")
    gold.state = ("2023", "t2")

    def check_both():
        states = read_current_manifest(root).datasets
        current = {item.path for state in states.values() for item in state.files}
        data = {
            p.relative_to(root).as_posix() for p in (root / "data").rglob("*.parquet")
        }
        assert current <= data
        with duckdb.connect(str(root / MAIN), read_only=True) as db:
            db.execute("SET file_search_path = ?", [root.as_posix()])
            totals = db.execute(
                "SELECT (SELECT sum(value) FROM fixture.observations), "
                "(SELECT sum(value) FROM fixture.other)"
            ).fetchone()
        assert totals in ((3, 3), (23, 23))
        return totals, len(data - current)

    with monkeypatch.context() as patch:
        block_install(patch, root, [PermissionError])
        if stop:
            interrupt(patch, root, stop)
            with pytest.raises(PowerCut):
                run(*both)
        else:
            run(*both)
    check_both()
    run(*both)
    retry = check_both()
    run(*both, "--full")
    assert check_both() == ((23, 23), 0)
    assert retry == ((23, 23), 0)


def test_hourly_copy_cannot_roll_back_a_live_publication(window, monkeypatch):
    """Covers: ETL-141. Current file values and both freshness stamps must agree."""
    root, gold, run = window
    published = VIEW_NOW[1].isoformat()
    gold.state = (VIEW_NOW[0], published)
    run()
    assert (
        read_current_manifest(root).datasets[FACTS.key].gold_published_at == published
    )
    reads = gold.csv_writes

    # The real scheduled reader sees an older copy for the same release.
    monkeypatch.setattr(
        _Cursor, "fetchall", lambda self: [("gold_fixture", *GLOSSARY_COPY)]
    )
    monkeypatch.setattr(scheduled, "scheduled_datasets", lambda sources: [FACTS])
    monkeypatch.setattr(scheduled, "full_pass_due", lambda root, now: False)
    for method in ("columns", "partitions", "write_csv", "figures"):
        monkeypatch.setattr(PostgresGoldReader, method, getattr(gold, method))
    scheduled.run_scheduled_export(
        {
            "ANALYTICS_EXPORT_ROOT": str(root),
            "ANALYTICS_SCRATCH_DIR": str(root.parent),
            "ANALYTICS_DUCKDB_MEMORY_LIMIT": "512MB",
            "ANALYTICS_DUCKDB_THREADS": "2",
        },
        now=_clock(),
        export=cli.export_datasets,
        connection_factory=lambda env: lambda: _Connection([]),
    )
    assert snapshot(root) == (NEW, 0)
    state = read_current_manifest(root).datasets[FACTS.key]
    with duckdb.connect(str(root / MAIN), read_only=True) as db:
        stamp = db.execute("SELECT gold_published_at FROM meta.freshness").fetchone()[0]
    assert (state.gold_published_at, stamp, gold.csv_writes) == (
        published,
        published,
        reads,
    )
