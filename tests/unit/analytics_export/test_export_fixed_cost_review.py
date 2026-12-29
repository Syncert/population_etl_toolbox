"""The catalog refresh at the end of a publishing run, when it is cut or
the catalog is held open. Covers: ETL-141."""

import os
import shutil
from pathlib import Path

import duckdb
import pytest

from data_ingestion_toolbox.analytics_export import catalog, read_current_manifest
from data_ingestion_toolbox.analytics_export.manifest import manifest_digest
from tests.unit.analytics_export.test_pr448_breakers import (
    MAIN,
    NEW,
    PowerCut,
    rows,
)

pytestmark = pytest.mark.unit

DEFINITION = ("m:a", "a", "Latest", "A", "unit", "", "", "", "draft", 1, [])


def definitions(path):
    with duckdb.connect(str(path), read_only=True) as db:
        return db.execute("SELECT * FROM meta.metric_definitions").fetchall()


def is_current(root):
    return catalog.installed_build(root) == (
        manifest_digest(read_current_manifest(root)),
        "",
    )


def waiting(root):
    """Replaced files still under data/: more Parquet files than the manifest names."""
    named = {
        item.path
        for state in read_current_manifest(root).datasets.values()
        for item in state.files
    }
    return sorted(
        path.relative_to(root).as_posix()
        for path in (root / "data").rglob("*.parquet")
        if path.relative_to(root).as_posix() not in named
    )


def test_a_cut_during_the_refresh_copy_leaves_the_installed_catalog(
    window, monkeypatch
):
    """Covers: ETL-141. The copy is cut half-way: the catalog in place is the
    one the run had already installed, whole, and the next run finishes."""
    root, gold, run = window
    copy = shutil.copyfile
    cut = []

    def half(src, dst, **kwargs):
        if Path(src) == root / MAIN:
            Path(dst).write_bytes(
                Path(src).read_bytes()[: Path(src).stat().st_size // 2]
            )
            cut.append(dst)
            raise PowerCut
        return copy(src, dst, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(shutil, "copyfile", half)
        with pytest.raises(PowerCut):
            run()
    assert len(cut) == 1
    assert is_current(root) and rows(root, MAIN) == NEW
    monkeypatch.setattr(catalog, "metric_definition_rows", lambda: [DEFINITION])
    gold.db.execute("UPDATE gold SET value = value + 100")
    gold.state = ("2023", "t3")
    run()
    assert is_current(root) and definitions(root / MAIN) == [DEFINITION]
    assert not waiting(root)


def test_a_half_copied_catalog_left_by_a_kill_is_not_used(window, monkeypatch):
    """Covers: ETL-141. A kill leaves the private folder and half a file
    under catalog/. Later runs neither open it nor fail on it."""
    root, gold, run = window
    left = root / "catalog" / "tmpkilled00"
    left.mkdir()
    half = (root / MAIN).read_bytes()
    (left / catalog.BUILDING_NAME).write_bytes(half[: len(half) // 2])
    run()
    assert is_current(root) and rows(root, MAIN) == NEW
    assert (left / catalog.BUILDING_NAME).stat().st_size == len(half) // 2
    assert not waiting(root)


def test_a_catalog_held_open_at_the_refresh_gets_an_alternate(window, monkeypatch):
    """Covers: ETL-141. The run's own rebuild is installed, then a reader
    holds the catalog at the final refresh (Windows). The refreshed copy is
    left as a listed alternate, nothing leaves data/ while it exists, and
    the next run puts things right."""
    root, gold, run = window
    replace = os.replace
    seen = []

    def swap(src, dst):
        if Path(dst) == root / MAIN:
            seen.append(src)
            if len(seen) == 2:
                raise PermissionError("held open by a reader")
        replace(src, dst)

    monkeypatch.setattr(catalog, "metric_definition_rows", lambda: [DEFINITION])
    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", swap)
        run()
    assert len(seen) == 2
    (alternate,) = catalog.alternates(root)
    assert alternate.name.startswith("warehouse-")
    assert is_current(root) and rows(root, MAIN) == NEW
    assert rows(root, alternate.relative_to(root)) == NEW
    assert definitions(alternate) == [DEFINITION]
    held = waiting(root)
    gold.db.execute("UPDATE gold SET value = value + 100")
    gold.state = ("2023", "t3")
    run()
    assert not catalog.alternates(root) and not alternate.exists()
    assert is_current(root) and definitions(root / MAIN) == [DEFINITION]
    assert not waiting(root), held
