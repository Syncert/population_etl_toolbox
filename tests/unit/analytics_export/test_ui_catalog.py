"""The attachable catalog is also replaced beside a killed writer's log."""

import duckdb
import pytest

from data_ingestion_toolbox.analytics_export.catalog import build_catalog
from data_ingestion_toolbox.analytics_export.manifest import (
    PartitionFile,
    publish_manifest,
)
from scripts import build_ui_catalog
from tests.unit.analytics_export.test_catalog_stale_wal import killed_writer, wal_of
from tests.unit.analytics_export.test_status import _copy

pytestmark = pytest.mark.unit


def test_ui_swap_keeps_a_killed_writers_log_and_views_resolve_without_search_path(
    tmp_path,
):
    """Covers: ETL-141. Rebuild the UI catalog over an actual uncheckpointed WAL."""
    root = tmp_path / "analyst's root"
    target, manifest, _ = _copy(root)
    for name in ("bls.observations", "census_acs.observations"):
        relative = "data/" + name.replace(".", "/") + "/file.parquet"
        file = root / relative
        file.parent.mkdir(parents=True)
        duckdb.sql("select 42 as x").write_parquet(str(file))
        manifest.datasets[name].files = [
            PartitionFile({}, relative, "f", 1, file.stat().st_size, "digest")
        ]
    publish_manifest(target, manifest)
    build_catalog(root)
    ui = root / "workspace" / "warehouse_catalog.duckdb"
    assert build_ui_catalog.main(["--root", str(root)]) == 0
    killed_writer(ui)
    original = wal_of(ui).read_bytes()
    assert build_ui_catalog.main(["--root", str(root)]) == 0
    assert not wal_of(ui).exists()
    (kept,) = ui.parent.glob("replaced-*.wal")
    assert kept.read_bytes() == original
    with duckdb.connect(str(ui), read_only=True) as db:
        assert db.execute("select snapshot_id from main.about").fetchone() == (
            manifest.snapshot_id,
        )
        assert db.execute("select * from bls.observations").fetchall() == [(42,)]
        assert db.execute("select * from census_acs.observations").fetchall() == [(42,)]
        assert db.execute("select count(*) from fred.series").fetchone() == (0,)
        assert db.execute(
            "select status from meta.export_status_overall"
        ).fetchone() == ("current",)
        (root / "published.json").unlink()
        assert db.execute(
            "select distinct status from meta.export_status"
        ).fetchall() == [("unknown",)]
