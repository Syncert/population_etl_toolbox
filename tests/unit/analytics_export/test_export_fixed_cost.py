"""The fixed filesystem work of an export. Covers: ETL-141, DAG-025."""

import hashlib
from collections import Counter
from pathlib import Path

import duckdb
import pytest

from data_ingestion_toolbox.analytics_export import (
    catalog,
    export,
    read_current_manifest,
    scheduled,
)
from data_ingestion_toolbox.analytics_export.manifest import manifest_digest
from data_ingestion_toolbox.analytics_export.target import (
    DirectoryTarget,
    ExportTargetError,
)
from scripts import analytics_export as cli
from tests.unit.analytics_export.test_export import FACTS, _clock
from tests.unit.analytics_export.test_pr448_breakers import MAIN, NEW, OLD, snapshot

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("hourly", [False, True], ids=["command", "hourly"])
def test_one_walk_per_tree_and_one_build_only_on_change(
    window, monkeypatch, caplog, hourly
):
    """Covers: ETL-141, DAG-025. Replace two partitions, then skip the dataset."""
    root, gold, command = window
    monkeypatch.setattr(scheduled, "scheduled_datasets", lambda sources: [FACTS])
    monkeypatch.setattr(scheduled, "PostgresGoldReader", lambda *a, **kw: gold)
    now = _clock()
    counts = Counter()
    files, populate = DirectoryTarget.files, catalog._populate

    def walk(self, directory):
        # Count a second walk even if it starts at the dataset's subfolder.
        counts[directory.split("/")[0]] += 1
        return files(self, directory)

    def build(*args, **kwargs):
        counts["build"] += 1
        return populate(*args, **kwargs)

    monkeypatch.setattr(DirectoryTarget, "files", walk)
    monkeypatch.setattr(catalog, "_populate", build)
    observed = []
    for status in ("exported", "unchanged"):
        counts.clear()
        if hourly:
            result = scheduled.run_scheduled_export(
                {
                    "ANALYTICS_EXPORT_ROOT": str(root),
                    "ANALYTICS_SCRATCH_DIR": str(root.parent),
                    "ANALYTICS_DUCKDB_MEMORY_LIMIT": "512MB",
                },
                now=now,
                export=cli.export_datasets,
                connection_factory=lambda env: None,
            )
            assert result.status == status
        else:
            command()
        observed.append((counts["data"], counts["unpublished"], counts["build"]))
        assert snapshot(root) == (NEW, 0)
        assert catalog.installed_build(root) == (
            manifest_digest(read_current_manifest(root)),
            "",
        )
        assert "left in data/" not in caplog.text
    assert observed == [(1, 1, 1), (1, 1, 0)]


def test_catalog_checks_each_existing_folder_once_and_every_leaf(window, monkeypatch):
    """Covers: ETL-141. Even a matching catalog checks all the manifest paths."""
    root, _, _ = window
    manifest = read_current_manifest(root)
    paths = [root / item.path for item in manifest.datasets[FACTS.key].files]
    expected = {
        path
        for leaf in paths
        for path in (leaf, *leaf.parents)
        if path.is_relative_to(root / "data")
    }
    checks = Counter()
    lstat = Path.lstat

    def count(path, *args, **kwargs):
        if path.is_relative_to(root / "data"):
            checks[path] += 1
        return lstat(path, *args, **kwargs)

    monkeypatch.setattr(Path, "lstat", count)
    catalog.build_catalog(root, manifest=manifest)
    assert checks == Counter(expected)


@pytest.mark.parametrize("tree", ["data", "unpublished"])
def test_a_listing_neither_proves_ownership_nor_rules_out_a_later_file(
    window, monkeypatch, capsys, tree
):
    """Covers: ETL-141. Replace, remove and add candidates after the scan."""
    root, gold, run = window
    gold.state = ("2023", "t1")
    original = b"written"
    digest = hashlib.sha256(original).hexdigest()
    folder = root / tree / "other"
    folder.mkdir()
    replaced, gone, late = [folder / (c * 32 + ".parquet") for c in "abc"]
    for path in (replaced, gone, late):
        DirectoryTarget(root).append_line(
            export.WRITTEN_LIST, f"data/other/{path.name}\t{len(original)}\t{digest}"
        )
    replaced.write_bytes(original)
    gone.write_bytes(original)
    files = DirectoryTarget.files

    def scan(self, directory):
        names = files(self, directory)
        if directory == tree:
            replaced.write_bytes(b"private")
            gone.unlink()
            late.write_bytes(original)
        return names

    with monkeypatch.context() as patch:
        patch.setattr(DirectoryTarget, "files", scan)
        run()
    output = capsys.readouterr().out
    assert gone.name not in output
    assert (replaced.name in output) == (tree == "data")
    assert replaced.read_bytes() == b"private"
    assert late.read_bytes() == original
    run()
    assert replaced.read_bytes() == b"private"
    assert (root / "superseded" / "other" / late.name).read_bytes() == original


def test_new_staged_twin_is_settled_even_when_promotion_adopts(window, monkeypatch):
    """Covers: ETL-141. An identical arrival can leave both new names in place."""
    root, _, run = window
    move = DirectoryTarget.move
    adopted = []

    def place(self, relative, directory):
        if not adopted and directory == "data":
            live = root / "data" / Path(relative).relative_to("unpublished")
            live.write_bytes((root / relative).read_bytes())
            adopted.append(live)
        return move(self, relative, directory)

    monkeypatch.setattr(DirectoryTarget, "move", place)
    run()
    (live,) = adopted
    assert snapshot(root) == (NEW, 0)
    assert not list((root / "unpublished").rglob("*.parquet"))
    saved = root / "superseded" / live.relative_to(root / "data")
    assert saved.read_bytes() == live.read_bytes()


def test_missing_folder_is_not_trusted_when_it_appears_as_a_link(tmp_path):
    """Covers: ETL-141. Only cache folders positively checked in this batch."""
    target = DirectoryTarget(tmp_path)
    outside = tmp_path / "sibling"
    outside.mkdir()
    link = tmp_path / "data"

    def paths():
        yield "data/first"
        link.symlink_to(outside, target_is_directory=True)
        yield "data/second"

    with pytest.raises(ExportTargetError, match="link or reparse point"):
        target.check_paths(paths())


@pytest.mark.parametrize("parent", [True, False], ids=["folder", "leaf"])
def test_catalog_rechecks_links_before_reuse(window, parent):
    """Covers: ETL-141. A previously checked path can be redirected later."""
    root, _, _ = window
    manifest = read_current_manifest(root)
    catalog.build_catalog(root, manifest=manifest)
    leaf = root / manifest.datasets[FACTS.key].files[-1].path
    path = leaf.parent if parent else leaf
    saved = root.parent / "saved"
    path.rename(saved)
    path.symlink_to(saved, target_is_directory=parent)
    with pytest.raises(ExportTargetError, match="link or reparse point"):
        catalog.build_catalog(root, manifest=manifest)


@pytest.mark.parametrize("change", ["reader_root", "manifest"])
def test_final_install_rejects_stale_views_even_with_the_same_snapshot_id(
    window, change
):
    """Covers: ETL-141. Either input can invalidate the catalog independently."""
    root, _, _ = window
    manifest = read_current_manifest(root)
    if change == "reader_root":
        catalog.build_catalog(root, reader_root=str(root))
    else:
        manifest.datasets[FACTS.key].files.pop()
        catalog.build_catalog(root, manifest=manifest)
    current = read_current_manifest(root)
    expected = (manifest_digest(current), "")
    assert catalog.installed_build(root) != expected
    export.install_catalog(root)
    assert catalog.installed_build(root) == expected
    assert snapshot(root) == (OLD, 0)


def test_final_install_reuses_views_and_refreshes_definitions(window, monkeypatch):
    """Covers: ETL-141. Definitions can change after the last replacement."""
    root, _, run = window
    install = cli.install_catalog
    definition = ("m:a", "a", "Latest", "A", "unit", "", "", "", "draft", 1, [])
    builds = []

    def read_build():
        with duckdb.connect(str(root / MAIN), read_only=True) as db:
            return db.execute("SELECT built_at FROM meta.catalog_build").fetchone()

    def finish(*args, **kwargs):
        builds.append(read_build())
        monkeypatch.setattr(catalog, "metric_definition_rows", lambda: [definition])
        return install(*args, **kwargs)

    monkeypatch.setattr(cli, "install_catalog", finish)
    run()
    assert builds == [read_build()]
    with duckdb.connect(str(root / MAIN), read_only=True) as db:
        assert db.execute("SELECT * FROM meta.metric_definitions").fetchall() == [
            definition
        ]
    assert snapshot(root) == (NEW, 0)
