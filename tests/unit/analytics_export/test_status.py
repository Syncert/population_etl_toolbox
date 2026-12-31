"""An analyst can check the whole copy without opening the warehouse."""

import json
import sys
from datetime import datetime, timedelta, timezone

import duckdb
import pytest

from data_ingestion_toolbox.analytics_export.catalog import build_catalog
from data_ingestion_toolbox.analytics_export.manifest import (
    DatasetState,
    Manifest,
    PartitionFile,
    publish_manifest,
)
from data_ingestion_toolbox.analytics_export.registry import DATASETS
from data_ingestion_toolbox.analytics_export.status import write_published
from data_ingestion_toolbox.analytics_export.target import DirectoryTarget
from scripts import analytics_export

pytestmark = pytest.mark.unit
STAMP = "2026-01-02T00:00:00+00:00"
LONG = "census_acs.observations"


def _copy(root, *, omit=()):
    manifest = Manifest("20260102T010000Z", STAMP)
    publishers = {}
    for entry in DATASETS:
        if entry.publisher_schema:
            publishers[entry.publisher_schema] = ("release", STAMP)
        if entry.key not in omit:
            manifest.datasets[entry.key] = DatasetState(
                entry.source,
                entry.name,
                entry.relation,
                entry.kind,
                entry.sharing,
                entry.version,
                [["x", "INTEGER"]],
                [],
                "release" if entry.publisher_schema else None,
                STAMP if entry.publisher_schema else None,
                "2026-01-02T01:00:00+00:00",
                manifest.snapshot_id,
                None,
            )
    target = DirectoryTarget(root)
    write_published(target, publishers, datetime.fromisoformat(STAMP))
    return target, manifest, publishers


def _cli(root, monkeypatch, capsys, code):
    monkeypatch.setattr(
        sys, "argv", ["analytics_export", "--root", str(root), "--status"]
    )
    monkeypatch.setattr(
        analytics_export, "build_reader", lambda *a, **kw: pytest.fail("warehouse")
    )
    assert analytics_export.main() == code
    return json.loads(capsys.readouterr().out)


def test_live_views_and_command_agree_after_a_move_and_a_deletion(
    tmp_path, monkeypatch, capsys
):
    """Covers: ETL-141. Every status, history, relative paths and live changes."""
    root = tmp_path / "before"
    target, manifest, publishers = _copy(root, omit={"bls.measures"})
    publishers.pop("gold_fred")
    publishers["gold_census"] = ("release", "2026-01-03T00:00:00+00:00")
    write_published(target, publishers, datetime.fromisoformat(STAMP))
    history = next(k for k in manifest.datasets if k.endswith("_history"))
    path = "data/test/history/a.parquet"
    (root / path).parent.mkdir(parents=True)
    duckdb.sql("select 1 as x").write_parquet(str(root / path))
    manifest.datasets[history].files = [
        PartitionFile({}, path, "abc", 1, (root / path).stat().st_size, "hash")
    ]
    publish_manifest(target, manifest)
    built = build_catalog(root)
    moved = root.rename(tmp_path / "after")
    with duckdb.connect(str(moved / "catalog" / built.name), read_only=True) as db:
        db.execute("SET file_search_path = ?", [moved.as_posix()])

        def statuses():
            return dict(
                db.execute(
                    "select dataset_key, status from meta.export_status"
                ).fetchall()
            )

        states = statuses()
        assert states.keys() == {entry.key for entry in DATASETS}
        assert states[LONG] == "behind"
        assert states["bls.measures"] == "never exported"
        assert states["fred.observations"] == "unknown"
        assert states["glossary.geography"] == states[history] == "current"
        (moved / path).write_bytes(b"short")
        assert statuses()[history] == "file missing"
        (moved / path).unlink()
        assert statuses()[history] == "file missing"
        result = _cli(moved, monkeypatch, capsys, 1)
        assert {r["dataset_key"]: r["status"] for r in result["datasets"]} == statuses()
        overall = db.execute("from meta.export_status_overall")
        assert result["overall"] == dict(
            zip([c[0] for c in overall.description], overall.fetchone())
        )
        assert result["overall"]["file_missing_count"] == 1
        assert result["overall"]["oldest_behind"].startswith("census_acs.")
        (moved / "published.json").unlink()
        assert set(statuses().values()) == {"unknown"}
        assert _cli(moved, monkeypatch, capsys, 1)["overall"]["unknown_count"] == len(
            DATASETS
        )


def test_only_the_long_run_can_lag_and_check_age_is_live(tmp_path, monkeypatch, capsys):
    """Covers: ETL-141. No catalog rebuild for a new list or a full check."""
    target, manifest, publishers = _copy(tmp_path)
    (tmp_path / "published.json").unlink()
    publish_manifest(target, manifest)
    catalog = build_catalog(tmp_path, manifest=manifest)
    with duckdb.connect(str(catalog), read_only=True) as db:
        db.execute("SET file_search_path = ?", [tmp_path.as_posix()])
        sql = "select status, days_since_full_check from meta.export_status_overall"
        assert db.execute(sql).fetchone() == ("behind", None)
        write_published(target, publishers, datetime.fromisoformat(STAMP))
        assert db.execute(sql).fetchone() == ("current", None)
        assert _cli(tmp_path, monkeypatch, capsys, 0)["overall"]["status"] == "current"
        ago = datetime.now(timezone.utc) - timedelta(days=8, hours=1)
        target.write_text(
            "scheduled_full.json", json.dumps({"finished_at": ago.isoformat()})
        )
        assert db.execute(sql).fetchone() == ("current", 8)
    manifest.datasets[LONG].gold_published_at = "2026-01-01T00:00:00+00:00"
    publish_manifest(target, manifest)
    result = _cli(tmp_path, monkeypatch, capsys, 0)
    assert result["overall"]["status"] == "current_except_long_run"
    row = next(r for r in result["datasets"] if r["dataset_key"] == LONG)
    assert row["excluded_from_schedule"] and row["exclusion_reason"]
    assert result["overall"]["oldest_behind"] == LONG
    manifest.datasets["bls.measures"].complete = False
    publish_manifest(target, manifest)
    assert _cli(tmp_path, monkeypatch, capsys, 1)["overall"]["status"] == "behind"


def test_a_stale_list_cannot_roll_back_a_newer_export(tmp_path, monkeypatch, capsys):
    """Covers: ETL-141. Missing manifest, older publication and shared lookups."""
    target, manifest, publishers = _copy(tmp_path)
    empty = _cli(tmp_path, monkeypatch, capsys, 1)
    assert empty["overall"]["never_exported_count"] == len(DATASETS)
    publish_manifest(target, manifest)
    publishers["gold_bls"] = ("release", "2026-01-01T23:59:59+00:00")
    write_published(
        target, publishers, datetime.fromisoformat(STAMP) + timedelta(days=1)
    )
    states = {
        r["dataset_key"]: r["status"]
        for r in _cli(tmp_path, monkeypatch, capsys, 1)["datasets"]
    }
    assert states["bls.measures"] == "unknown"
    assert states["glossary.metric_catalog"] == "behind"
    assert states["fred.series"] == "current"


def test_one_registered_dataset_exposes_the_entire_registry(tmp_path):
    """Covers: ETL-141. Partial warehouse exports include even never-exported sources."""
    target, manifest, _ = _copy(tmp_path)
    manifest.datasets = {LONG: manifest.datasets[LONG]}
    publish_manifest(target, manifest)
    with duckdb.connect(str(build_catalog(tmp_path)), read_only=True) as db:
        db.execute("SET file_search_path = ?", [tmp_path.as_posix()])
        assert db.execute(
            "SELECT current_count, never_exported_count FROM meta.export_status_overall"
        ).fetchone() == (1, len(DATASETS) - 1)
