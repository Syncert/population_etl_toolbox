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


def kept_logs(root):
    return sorted((root / "catalog").glob("replaced-*.wal"))


def temporary_folders(root):
    return sorted(p.name for p in (root / "catalog").iterdir() if p.is_dir())


def test_a_log_left_by_a_killed_writer_does_not_break_the_next_catalog(window, caplog):
    """Covers: ETL-141. The new catalog must open: the log belonged to the
    catalog that was replaced and goes with it."""
    root, gold, run = window
    killed_writer(root / MAIN)
    assert "analyst_notes" in tables(root / MAIN)  # the old pair is readable
    before = wal_of(root / MAIN).read_bytes()
    with caplog.at_level(logging.WARNING):
        run()
    assert is_current(root) and rows(root, MAIN) == NEW
    assert not wal_of(root / MAIN).exists()
    assert "analyst_notes" not in tables(root / MAIN)
    (kept,) = kept_logs(root)  # moved out of the way, not deleted, and said
    assert kept.read_bytes() == before
    assert "warehouse.duckdb.wal" in caplog.text and kept.name in caplog.text
    run()  # a later run leaves the kept log alone
    assert kept_logs(root) == [kept] and is_current(root)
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
    (kept,) = kept_logs(root)  # the log outlives the cut under its kept name
    run()
    assert is_current(root) and rows(root, MAIN) == NEW
    assert not wal_of(root / MAIN).exists()
    assert kept_logs(root) == [kept]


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
    assert not kept_logs(root)  # put back under its own name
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
    rename = os.rename

    def move(src, dst):
        if Path(src) == wal_of(root / MAIN):
            raise PermissionError("held open by its writer")
        rename(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(os, "rename", move)
        run()
    assert (root / MAIN).read_bytes() == before and wal_of(root / MAIN).exists()
    assert not kept_logs(root)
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


def test_a_retired_alternate_leaves_its_log_under_a_kept_name(window, monkeypatch):
    """Covers: ETL-141. An alternate that a killed writer left a log beside
    is retired; its log is kept under a name no database answers to."""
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
    before = wal_of(alternate).read_bytes()
    gold.db.execute("UPDATE gold SET value = value + 100")
    gold.state = ("2023", "t3")
    run()
    assert is_current(root) and not catalog.alternates(root)
    (kept,) = kept_logs(root)
    assert kept.read_bytes() == before
    assert sorted((root / "catalog").glob("*.wal")) == [kept]


def test_a_failed_look_for_the_log_stops_the_build(window, monkeypatch):
    """Covers: ETL-141. Only "not found" means there is no log. A look that
    fails any other way must not let a catalog be put beside a log that may
    be there: the build stops and the old pair stays as it was."""
    root, gold, run = window
    killed_writer(root / MAIN)
    main, log = (root / MAIN).read_bytes(), wal_of(root / MAIN).read_bytes()
    lstat = Path.lstat

    def look(self, *args, **kwargs):
        if self == wal_of(root / MAIN):
            raise OSError(5, "Input/output error")
        return lstat(self, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "lstat", look)
        with pytest.raises(OSError, match="Input/output error"):
            catalog.build_catalog(root)
    assert (root / MAIN).read_bytes() == main
    assert wal_of(root / MAIN).read_bytes() == log and not kept_logs(root)
    assert "analyst_notes" in tables(root / MAIN)
    run()
    assert is_current(root) and rows(root, MAIN) == NEW


@pytest.mark.parametrize(
    "failure", [OSError(5, "Input/output error"), PermissionError("held")]
)
def test_a_log_that_cannot_be_put_back_is_kept_and_named(
    window, monkeypatch, caplog, failure
):
    """Covers: ETL-141. The swap fails and the log is not back beside its
    catalog (another kind of error, or the way back is refused): the log
    stays under its kept name, the name is logged, and the build fails
    rather than report an alternate over a pair it has changed."""
    root, gold, run = window
    killed_writer(root / MAIN)
    main, log = (root / MAIN).read_bytes(), wal_of(root / MAIN).read_bytes()
    replace, rename = os.replace, os.rename

    def swap(src, dst):
        if Path(dst) == root / MAIN:
            raise failure
        replace(src, dst)

    def move(src, dst):
        if Path(dst) == wal_of(root / MAIN):
            raise PermissionError("the way back is refused")
        rename(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", swap)
        patch.setattr(os, "rename", move)
        with caplog.at_level(logging.ERROR), pytest.raises(OSError):
            catalog.build_catalog(root)
    (kept,) = kept_logs(root)
    assert kept.read_bytes() == log and kept.name in caplog.text
    assert (root / MAIN).read_bytes() == main and rows(root, MAIN) == OLD
    assert not catalog.alternates(root)
    run()
    assert is_current(root) and rows(root, MAIN) == NEW
    assert kept_logs(root) == [kept]


def test_a_text_file_named_like_the_log_is_kept_too(window):
    """Covers: ETL-141. The export cannot prove a file with the log's name
    is DuckDB's, so it never deletes one: it is renamed and kept."""
    root, gold, run = window
    wal_of(root / MAIN).write_text("a note, not a log")
    run()
    assert is_current(root)
    (kept,) = kept_logs(root)
    assert kept.read_text() == "a note, not a log"
