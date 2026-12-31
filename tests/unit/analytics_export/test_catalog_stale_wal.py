"""A write-ahead log left beside the catalog by a program that had it open
for writing and was killed. Covers: ETL-141."""

import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from data_ingestion_toolbox.analytics_export import catalog, read_current_manifest
from data_ingestion_toolbox.analytics_export.manifest import manifest_digest
from tests.unit.analytics_export.test_pr448_breakers import (
    MAIN,
    NEW,
    OLD,
    PowerCut,
    rows,
)

pytestmark = pytest.mark.unit

DEFINITION = ("m:a", "a", "Latest", "A", "unit", "", "", "", "draft", 1, [])


def wal_of(path):
    return Path(str(path) + ".wal")


def killed_writer(path):
    """Another program opens the catalog for writing, adds a table and is
    killed before it closes: DuckDB's log of that change stays beside it."""
    code = (
        "import duckdb, os, sys\n"
        "db = duckdb.connect(sys.argv[1])\n"
        "db.execute('CREATE TABLE analyst_notes AS SELECT 42 AS x')\n"
        "os._exit(0)\n"
    )
    subprocess.run([sys.executable, "-c", code, str(path)], check=True)
    assert wal_of(path).stat().st_size > 0


def tables(path):
    with duckdb.connect(str(path), read_only=True) as db:
        return {
            row[0]
            for row in db.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main'"
            ).fetchall()
        }


def is_current(root):
    return catalog.installed_build(root) == (
        manifest_digest(read_current_manifest(root)),
        "",
    )


def temporary_folders(root):
    return sorted(p.name for p in (root / "catalog").iterdir() if p.is_dir())


def test_a_log_left_by_a_killed_writer_does_not_break_the_next_catalog(window, caplog):
    """Covers: ETL-141. The new catalog must open: the log belonged to the
    catalog that was replaced and goes with it."""
    root, gold, run = window
    killed_writer(root / MAIN)
    assert "analyst_notes" in tables(root / MAIN)  # the old pair is readable
    with caplog.at_level(logging.WARNING):
        run()
    assert is_current(root) and rows(root, MAIN) == NEW
    assert not wal_of(root / MAIN).exists()
    assert "analyst_notes" not in tables(root / MAIN)
    assert "warehouse.duckdb.wal" in caplog.text
    assert not temporary_folders(root)


def test_a_log_beside_a_current_catalog_is_left_alone(window):
    """Covers: ETL-141. A run that replaces nothing touches nothing: the log
    matches the catalog in place, and readers replay it."""
    root, gold, run = window
    run()
    killed_writer(root / MAIN)
    size = wal_of(root / MAIN).stat().st_size
    run()  # nothing published since: no build, no refresh
    assert wal_of(root / MAIN).stat().st_size == size
    assert "analyst_notes" in tables(root / MAIN) and rows(root, MAIN) == NEW


def test_the_refresh_of_a_current_catalog_also_discards_the_log(window, monkeypatch):
    """Covers: ETL-141. The refresh at the end of a publishing run swaps a
    copy in; a log left before that swap must not stay beside the copy."""
    root, gold, run = window
    copy = shutil.copyfile
    seen = []

    def copying(src, dst, **kwargs):
        if Path(src) == root / MAIN:  # the refresh copies the installed catalog
            seen.append(dst)
            killed_writer(root / MAIN)
        return copy(src, dst, **kwargs)

    monkeypatch.setattr(catalog, "metric_definition_rows", lambda: [DEFINITION])
    with monkeypatch.context() as patch:
        patch.setattr(shutil, "copyfile", copying)
        run()
    assert len(seen) == 1
    assert is_current(root) and rows(root, MAIN) == NEW
    assert not wal_of(root / MAIN).exists()
    assert "analyst_notes" not in tables(root / MAIN)


def test_a_cut_between_setting_the_log_aside_and_the_swap(window, monkeypatch):
    """Covers: ETL-141. Whatever the moment of the cut, the catalog in place
    opens, and the next run finishes."""
    root, gold, run = window
    killed_writer(root / MAIN)
    replace = os.replace

    def swap(src, dst):
        if Path(dst) == root / MAIN:
            raise PowerCut
        replace(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", swap)
        with pytest.raises(PowerCut):
            run()
    assert rows(root, MAIN) == OLD  # the old catalog, without the log
    assert not wal_of(root / MAIN).exists()
    run()
    assert is_current(root) and rows(root, MAIN) == NEW
    assert not wal_of(root / MAIN).exists()


def test_a_held_catalog_keeps_its_log(window, monkeypatch):
    """Covers: ETL-141. The catalog cannot be replaced (a reader holds it,
    Windows): it stays with its own log, and the new one is an alternate."""
    root, gold, run = window
    killed_writer(root / MAIN)
    before = wal_of(root / MAIN).read_bytes()
    replace = os.replace

    def swap(src, dst):
        if Path(dst) == root / MAIN:
            raise PermissionError("held open by a reader")
        replace(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", swap)
        run()
    assert wal_of(root / MAIN).read_bytes() == before
    assert "analyst_notes" in tables(root / MAIN)
    (alternate,) = catalog.alternates(root)
    assert rows(root, alternate.relative_to(root)) == NEW
    gold.db.execute("UPDATE gold SET value = value + 100")
    gold.state = ("2023", "t3")
    run()
    assert is_current(root) and not catalog.alternates(root)
    assert not wal_of(root / MAIN).exists()


def test_a_log_held_by_a_live_writer_leaves_the_catalog_alone(window, monkeypatch):
    """Covers: ETL-141. The log itself cannot be moved (its writer is alive,
    Windows): the pair stays together and the new catalog is an alternate."""
    root, gold, run = window
    killed_writer(root / MAIN)
    before = (root / MAIN).read_bytes()
    replace = os.replace

    def swap(src, dst):
        if Path(src) == wal_of(root / MAIN):
            raise PermissionError("held open by its writer")
        replace(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", swap)
        run()
    assert (root / MAIN).read_bytes() == before and wal_of(root / MAIN).exists()
    assert "analyst_notes" in tables(root / MAIN)
    (alternate,) = catalog.alternates(root)
    assert rows(root, alternate.relative_to(root)) == NEW


def test_something_else_named_like_the_log_is_never_removed(window):
    """Covers: ETL-141. A folder (or a link) with the log's name is not
    DuckDB's file: the build refuses, and both it and the catalog stay."""
    root, gold, run = window
    odd = wal_of(root / MAIN)
    odd.mkdir()
    (odd / "keep.txt").write_text("mine")
    before = (root / MAIN).read_bytes()
    with pytest.raises(FileExistsError, match="warehouse.duckdb.wal"):
        catalog.build_catalog(root)
    assert (odd / "keep.txt").read_text() == "mine"
    assert (root / MAIN).read_bytes() == before
    assert temporary_folders(root) == [odd.name]  # no build folder left
    odd.joinpath("keep.txt").unlink()
    odd.rmdir()
    assert rows(root, MAIN) == OLD  # readable again once the folder is gone


def test_an_alternate_takes_its_log_with_it(window, monkeypatch):
    """Covers: ETL-141. An alternate that a killed writer left a log beside
    is retired with that log, so none is left under catalog/."""
    root, gold, run = window
    replace = os.replace

    def swap(src, dst):
        if Path(dst) == root / MAIN:
            raise PermissionError("held open by a reader")
        replace(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", swap)
        run()
    (alternate,) = catalog.alternates(root)
    killed_writer(alternate)
    gold.db.execute("UPDATE gold SET value = value + 100")
    gold.state = ("2023", "t3")
    run()
    assert is_current(root)
    assert sorted(p.name for p in (root / "catalog").glob("*.wal")) == []
