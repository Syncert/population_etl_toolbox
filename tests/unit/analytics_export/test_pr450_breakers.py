"""PR 450 review. Local stand-in, tiny scratch exports, real CLI. Covers: ETL-141."""

from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path

import duckdb
import pytest

from data_ingestion_toolbox.analytics_export import read_current_manifest, target
from data_ingestion_toolbox.analytics_export.export import AnalyticsExportError
from data_ingestion_toolbox.analytics_export.target import sha256_of
from scripts import analytics_export as cli
from tests.unit.analytics_export.test_export import FACTS
from tests.unit.analytics_export.test_export_faults_20261228 import OTHER
from tests.unit.analytics_export.test_export_recovery import folder_rows, manifest_rows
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

# Each occurrence, including startup vs post-publish calls and the final CLI build.
COUNTS = {
    "_catalog_in_place": 2,
    "_stray_files": 3,
    "_move_replaced_aside": 2,
    "unpublished": 2,
    "progress": 3,
    "data": 2,
    "manifests": 1,
    "current.json": 1,
    "finished": 1,
    "_load_metric_definitions": 2,
    "built": 2,
    "catalog": 2,
    "superseded": 2,
}
CUTS = [(s, i) for s, n in COUNTS.items() for i in range(1, n + 1)]


def cut(root, run, monkeypatch, step, number, *args):
    with monkeypatch.context() as patch:
        interrupt(patch, root, (step, number))
        with pytest.raises(PowerCut):
            run(*args)


def record(request, **values):
    request.node.user_properties.append(("observation", json.dumps(values)))


@pytest.mark.parametrize("same_stamp", [False, True], ids=["live", "full"])
@pytest.mark.parametrize("step,number", CUTS)
def test_readers_at_cut_and_after_one_ordinary_retry(
    window, monkeypatch, request, same_stamp, step, number
):
    """Covers: ETL-141. Observe all three readers *before* repair, then prove convergence."""
    root, gold, run = window
    if same_stamp:
        gold.state = ("2023", "t1")
    cut(root, run, monkeypatch, step, number, *(["--full"] if same_stamp else []))
    installed, extras = snapshot(root)
    published = manifest_rows(root)
    folder = folder_rows(root)
    waiting = len(list((root / "unpublished").rglob("*.parquet")))
    reads = gold.csv_writes
    record(
        request,
        step=step,
        n=number,
        same=same_stamp,
        main=installed,
        pointer=published,
        folder=folder,
        extra=extras,
        staged=waiting,
        reads=reads,
    )
    assert installed in (OLD, NEW)
    assert published in (OLD, NEW)
    assert len(folder) == len(published) + extras
    if step == "data":
        assert published == installed == OLD
        assert folder == sorted(OLD + NEW[:number])
        assert waiting == 2 - number
    if step == "superseded" and number == 2:
        assert published == installed == folder == NEW
    run()
    expected = published if same_stamp else NEW
    assert snapshot(root) == (expected, 0)
    assert folder_rows(root) == manifest_rows(root) == expected
    if step in {"data", "manifests"}:
        assert gold.csv_writes == reads


@pytest.mark.parametrize("number", [1, 2])
@pytest.mark.parametrize("same_stamp", [False, True])
def test_recut_while_startup_is_moving_back(window, monkeypatch, number, same_stamp):
    """Covers: ETL-141. A second stop during startup before any dataset is offered."""
    root, gold, run = window
    if same_stamp:
        gold.state = ("2023", "t1")
    cut(root, run, monkeypatch, "data", 2, "--full")
    cut(root, run, monkeypatch, "unpublished", number)
    assert rows(root, MAIN) == manifest_rows(root) == OLD
    assert len(folder_rows(root)) == 4 - number
    run()
    assert rows(root, MAIN) == folder_rows(root) == (OLD if same_stamp else NEW)


@pytest.mark.parametrize(
    "step", ["data", "manifests", "current.json", "built", "catalog"]
)
def test_append_only_reader_cut(window, monkeypatch, request, step):
    """Covers: ETL-141. An append has no old files to cause an intermediate rebuild."""
    root, gold, run = window
    gold.db.execute("UPDATE gold SET value = value - 10")
    gold.add((1995, "55", "county:025", "m:a", 3, None, False))
    expected = OLD + [(1995, 3)]
    cut(root, run, monkeypatch, step, 1)
    published = manifest_rows(root)
    installed = rows(root, MAIN)
    record(
        request, step=step, pointer=published, main=installed, folder=folder_rows(root)
    )
    assert published == (OLD if step in {"data", "manifests"} else expected)
    assert installed == (expected if step == "catalog" else OLD)
    assert folder_rows(root) == expected
    run()
    assert manifest_rows(root) == folder_rows(root) == rows(root, MAIN) == expected


HEX = "abcdef01" * 4 + ".parquet"


def put(path, data=b"private"):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def test_all_skip_foreign_data_and_unpublished_files(window, request):
    """Covers: ETL-141. No producer history exists for any of these names."""
    root, gold, run = window
    gold.state = ("2023", "t1")
    parent = "data/fixture/observations/year=1980/state_fips=55"
    names = [
        f"{parent}/notes.parquet",
        f"{parent}/{HEX}.bak",
        f"{parent}/{HEX}",
        f"data/fixture/other/{HEX}",
        f"data/unregistered/no_dataset/{HEX}",
        f"data/{HEX}",
        f"data/working/{HEX}.writing",
        "unpublished/notes.txt",
        "unpublished/backup.duckdb.bak",
        f"unpublished/other/{HEX}.writing",
    ]
    for name in names:
        put(root / name, name.encode())
    reads = gold.csv_writes
    run()
    assert gold.csv_writes == reads
    moved = [name for name in names if not (root / name).exists()]
    for name in moved:
        saved = root / "superseded" / name.split("/", 1)[1]
        assert saved.read_bytes() == name.encode()
    record(request, moved=moved, untouched=sorted(set(names) - set(moved)))
    assert not moved, moved


def test_all_skip_catalog_backup_and_other_snapshot(window, request):
    """Covers: ETL-141. A renamed copy of a genuine main inherits its build row."""
    root, gold, run = window
    gold.state = ("2023", "t1")
    directory = root / MAIN.parent
    stamp = read_current_manifest(root).snapshot_id
    main = root / MAIN
    mine = directory / f"warehouse-{stamp}.duckdb"
    shutil.copyfile(main, mine)
    with duckdb.connect(str(mine)) as db:
        db.execute("CREATE TABLE my_notes AS SELECT 42 AS keep_me")
    backup = directory / f"warehouse-{stamp}.duckdb.bak"
    shutil.copyfile(main, backup)
    mismatch = directory / "warehouse-20250101T000000Z.duckdb"
    shutil.copyfile(main, mismatch)
    other = directory / "warehouse-20250102T000000Z.duckdb"
    shutil.copyfile(main, other)
    with duckdb.connect(str(other)) as db:
        db.execute(
            "UPDATE meta.catalog_build SET snapshot_id='20250102T000000Z', "
            "reader_root='foreign-root/'"
        )
    files = [mine, backup, mismatch, other]
    before = {p: sha256_of(p) for p in files}
    reads = gold.csv_writes
    run()
    lost = [p.name for p in files if not p.exists()]
    record(request, lost=lost, untouched=[p.name for p in files if p.exists()])
    assert gold.csv_writes == reads and rows(root, MAIN) == OLD
    assert all(sha256_of(p) == before[p] for p in (backup, mismatch))
    assert not lost, lost


def test_all_skip_file_symlink(window, request):
    """Covers: ETL-141. Link objects and their targets have distinct ownership."""
    root, gold, run = window
    gold.state = ("2023", "t1")
    source = put(root.parent / "my-notes.txt")
    link = root / "data" / HEX
    stamp = read_current_manifest(root).snapshot_id
    alternate = root / MAIN.parent / f"warehouse-{stamp}.duckdb"
    db_copy = root.parent / "my-copy.duckdb"
    shutil.copyfile(root / MAIN, db_copy)
    link.symlink_to(source)
    alternate.symlink_to(db_copy)
    run()
    assert source.read_bytes() == b"private" and db_copy.is_file()
    moved = (root / "superseded" / HEX).is_symlink()
    record(
        request, data_link_moved=moved, catalog_link_removed=not alternate.is_symlink()
    )
    assert link.is_symlink() and alternate.is_symlink()


def test_nested_directory_symlink_and_control_folder(window, request):
    """Covers: ETL-141. Check a nested link and a link directly at a scan root."""
    root, gold, run = window
    gold.state = ("2023", "t1")
    outside = root.parent / "elsewhere"
    nested = put(outside / "nested" / HEX)
    unowned = put(outside / "scratch" / "private.txt")
    (root / "data/linked").symlink_to(nested.parent, target_is_directory=True)
    stage = root / "unpublished"
    if stage.exists():
        # Preserve the fixture's empty staging directories.
        stage.rename(root / "original-staging")
    stage.symlink_to(unowned.parent, target_is_directory=True)
    try:
        run()
        record(request, nested=nested.exists(), scan_root=unowned.exists())
        assert nested.is_file() and unowned.is_file()
    finally:
        stage.unlink()


def test_junction_escape_during_skip(window):
    """Covers: ETL-141. A real Windows reparse point, inside our own tmp_path."""
    if os.name != "nt":
        pytest.skip("Windows junctions only")
    import _winapi

    root, gold, run = window
    gold.state = ("2023", "t1")
    file = put(root.parent / "analyst" / HEX)
    junction = root / "data" / "linked"
    _winapi.CreateJunction(str(file.parent), str(junction))
    try:
        run()
        assert file.is_file(), list((root / "superseded").rglob(HEX))
    finally:
        junction.rmdir()


def test_catalog_build_does_not_remove_files_outside_root(window):
    """Covers: ETL-141. A build folder redirected to another project."""
    root, _, run = window
    building = root / MAIN.parent / "building"
    if building.exists():
        building.rename(building.with_name("original-building"))
    outside = root.parent / "independent"
    unrelated = put(outside / "warehouse.duckdb")
    sidecar = put(outside / "warehouse.duckdb.wal")
    building.symlink_to(outside, target_is_directory=True)
    try:
        run()
        assert unrelated.exists() and sidecar.exists()
        assert unrelated.read_bytes() == sidecar.read_bytes() == b"private"
    finally:
        building.unlink()


def test_corrupted_stage_must_not_publish_in_place_of_verified_data(
    window, monkeypatch
):
    """Covers: ETL-141. Substitute a readable file of the same schema at a checkpoint."""
    root, _, run = window
    cut(root, run, monkeypatch, "progress", 1)
    (waiting,) = (root / "unpublished").rglob("*.parquet")
    old = read_current_manifest(root).datasets[FACTS.key].files[0]
    shutil.copyfile(root / old.path, waiting)
    assert cli.main() == 1
    assert sha256_of(waiting) == old.sha256
    assert rows(root, MAIN) == manifest_rows(root) == OLD
    waiting.rename(root / "saved-copy.parquet")
    run()
    actual = rows(root, MAIN)
    item = read_current_manifest(root).datasets[FACTS.key].files[0]
    assert (actual, sha256_of(root / item.path)) == (NEW, item.sha256)


def test_windows_case_change_must_not_retire_live_files(window):
    """Covers: ETL-141. The Windows directory keeps its spelling when a key changes case."""
    if os.name != "nt":
        pytest.skip("case-insensitive local filesystem only")
    root, gold, run = window
    gold.db.execute("UPDATE gold SET state_fips = 'ab'")
    run()
    gold.db.execute("UPDATE gold SET state_fips = 'AB'")
    gold.state = ("2023", "t3")
    try:
        run()
    finally:
        current = read_current_manifest(root).datasets[FACTS.key]
        missing = [
            item.path for item in current.files if not (root / item.path).is_file()
        ]
        assert not missing, missing


@pytest.mark.parametrize("plain_first", [False, True])
def test_two_full_passes_with_a_second_unstamped_change(
    window, monkeypatch, request, plain_first
):
    """Covers: ETL-141. Characterize documented --full resume and its workaround."""
    root, gold, run = window
    gold.state = ("2023", "t1")
    cut(root, run, monkeypatch, "progress", 1, "--full")
    reads = gold.csv_writes
    gold.db.execute("UPDATE gold SET value = value + 100")
    if plain_first:
        run()
        assert gold.csv_writes == reads
    run("--full")
    actual = rows(root, MAIN)
    record(request, values=actual, reads=gold.csv_writes - reads)
    assert actual == manifest_rows(root) == folder_rows(root)
    if plain_first:
        assert actual == [(1980, 111), (1990, 112)] and gold.csv_writes - reads == 2
    else:
        assert actual == [(1980, 11), (1990, 112)] and gold.csv_writes - reads == 1


@pytest.mark.parametrize("fault", [PermissionError, OSError])
def test_already_published_checkpoint_after_one_startup_fault(
    window, monkeypatch, request, fault
):
    """Covers: ETL-141. First run is ordinary. Its checkpoint has already been published."""
    root, gold, run = window
    cut(root, run, monkeypatch, "current.json", 1)
    assert manifest_rows(root) == NEW and rows(root, MAIN) == OLD
    gold.db.execute("UPDATE gold SET value = value + 100")
    reads = gold.csv_writes
    with monkeypatch.context() as patch:
        block_install(patch, root, [fault])
        run("--full")
    actual = rows(root, MAIN)
    record(request, values=actual, reads=gold.csv_writes - reads)
    assert manifest_rows(root) == folder_rows(root) == actual
    assert (actual, gold.csv_writes - reads) == ([(1980, 111), (1990, 112)], 2)


@pytest.mark.parametrize("fault", [PermissionError, OSError])
def test_final_install_released_must_settle_folder_before_success(
    window, monkeypatch, request, fault
):
    """Covers: ETL-141. Main install succeeds on the CLI's third (final) try."""
    root, _, run = window
    with monkeypatch.context() as patch:
        block_install(patch, root, [fault, fault])
        run()
    assert rows(root, MAIN) == manifest_rows(root) == NEW
    folder = folder_rows(root)
    record(request, visible_at_success=folder)
    run()
    assert folder_rows(root) == NEW
    assert folder == NEW


def test_held_alternate_still_resolves_after_main_is_replaced(
    window, monkeypatch, request
):
    """Covers: ETL-141. An alternate opened by a reader cannot be removed on Windows."""
    root, gold, run = window
    with monkeypatch.context() as patch:
        block_install(patch, root, [PermissionError] * 3)
        run()
    (alternate,) = (root / MAIN.parent).glob("warehouse-*.duckdb")
    assert rows(root, alternate) == NEW
    gold.db.execute("UPDATE gold SET value = value + 10")
    gold.state = ("2023", "t3")
    remove = os.remove

    def hold(path, *args, **kwargs):
        if Path(path) == alternate:
            raise PermissionError("alternate still open")
        return remove(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "remove", hold)
        run()
    assert rows(root, MAIN) == [(1980, 21), (1990, 22)]
    record(request, exists=alternate.exists(), name=alternate.name)
    if alternate.exists():
        assert rows(root, alternate) == NEW


@pytest.mark.parametrize("phase", ["writing", "unpublished", "data"])
def test_interleaved_skip_takes_the_writers_file(window, monkeypatch, request, phase):
    """Covers: ETL-141. Run B starts with A paused at a precise rename in an equal-stamp full."""
    root, gold, run = window
    gold.state = ("2023", "t1")
    rename_data = target._rename_data
    observed = {}

    def skip(path):
        observed["before"] = path.is_file()
        result = cli.export_datasets(gold, root, [FACTS], scratch_directory=root.parent)
        observed["skip"] = result.outcomes[0].status
        observed["after"] = path.is_file()
        observed["destination"] = [
            p.relative_to(root).as_posix() for p in root.rglob(path.name) if p.is_file()
        ]

    def interleave(src, dst):
        path = Path(dst)
        if not observed and path.is_relative_to(root) and path.suffix == ".parquet":
            area = path.relative_to(root).parts[0]
            if phase == "writing" and area == "unpublished":
                skip(Path(src))  # closed, verified, immediately before the last rename
            elif area == phase:
                rename_data(src, dst)
                skip(path)
                return
        rename_data(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(target, "_rename_data", interleave)
        if phase == "writing":
            # Changed from the review's original, which recorded exit 1 here:
            # a file still under its temporary name is no longer moved, so
            # the second run leaves it and the writer finishes.
            run("--full")
            assert observed["before"] and observed["after"]
            assert observed["skip"] == "skipped"
            assert rows(root, MAIN) == manifest_rows(root) == folder_rows(root)
            return
        elif phase == "unpublished":
            with pytest.raises(AnalyticsExportError, match="another export running"):
                run("--full")
        else:
            with pytest.raises(duckdb.IOException, match="No files found"):
                run("--full")
    assert observed["before"] and observed["skip"] == "skipped"
    assert not observed["after"] and len(observed["destination"]) == 1
    missing = [
        item.path
        for item in read_current_manifest(root).datasets[FACTS.key].files
        if not (root / item.path).exists()
    ]
    record(request, **observed, missing=missing)
    assert rows(root, MAIN) == OLD
    assert len(missing) == int(phase == "data")
    run()
    assert manifest_rows(root) == folder_rows(root) == rows(root, MAIN)


def test_interleaved_other_dataset_loses_a_successful_publication(
    window, monkeypatch, request
):
    """Covers: ETL-141. A loads its old pointer, B completes, A publishes its stale map."""
    root, gold, run = window
    begin = gold.begin
    published = []

    def start_b():
        monkeypatch.setattr(gold, "begin", begin)
        with monkeypatch.context() as patch:
            patch.setattr(cli, "dataset", lambda key: OTHER)
            patch.setattr(
                sys, "argv", [OTHER.key if x == FACTS.key else x for x in sys.argv]
            )
            assert cli.main() == 0
        published.extend(read_current_manifest(root).datasets)
        begin()

    monkeypatch.setattr(gold, "begin", start_b)
    run()
    final = sorted(read_current_manifest(root).datasets)
    record(request, at_b=published, at_a=final)
    assert set(published) == {FACTS.key, OTHER.key}
    assert final == [FACTS.key]
    assert rows(root, MAIN) == NEW
    # The missing dataset's files are treated as strays on the next run.
    run()
    assert not list((root / "data/fixture/other").rglob("*.parquet"))
    assert list((root / "superseded/fixture/other").rglob("*.parquet"))


@pytest.mark.parametrize("area", ["data", "unpublished"])
def test_real_windows_open_partial_during_skip(window, request, area):
    """Covers: ETL-141. A file another program is still writing is left alone.

    Changed from the review's original, which recorded WinError 32 and then
    a move to superseded/: a file under a temporary name, in no record of
    the export, is no longer moved at all."""
    if os.name != "nt":
        pytest.skip("Windows sharing modes only")
    root, gold, run = window
    gold.state = ("2023", "t1")
    path = root / area / "other" / (HEX + ".writing")
    path.parent.mkdir(parents=True)
    with path.open("wb") as out:
        out.write(b"working")
        out.flush()
        run()
        assert path.exists()
        out.write(b"-done")
    run()
    saved = root / "superseded/other" / path.name
    record(request, area=area, moved=saved.exists())
    assert path.read_bytes() == b"working-done" and not saved.exists()


def test_real_windows_main_and_alternate_lock(window, request):
    """Covers: ETL-141. Ordinary open handles on tiny fixture catalogs, no injected errors."""
    if os.name != "nt":
        pytest.skip("Windows sharing modes only")
    root, gold, run = window
    with (root / MAIN).open("rb"):
        run()
        (alternate,) = (root / MAIN.parent).glob("warehouse-*.duckdb")
        assert rows(root, MAIN) == OLD and rows(root, alternate) == NEW
    gold.db.execute("UPDATE gold SET value = value + 10")
    gold.state = ("2023", "t3")
    with alternate.open("rb"):
        run()
        assert rows(root, MAIN) == [(1980, 21), (1990, 22)]
        record(request, retained=alternate.exists(), raw=folder_rows(root))
        assert rows(root, alternate) == NEW


@pytest.mark.parametrize("step,number", [("catalog", 1), ("data", 3), ("manifests", 2)])
def test_two_dataset_reader_cut_without_install_fault(
    window, monkeypatch, request, step, number
):
    """Covers: ETL-141. Per-dataset publication can expose a partially completed run."""
    root, gold, run = window
    monkeypatch.setattr(cli, "dataset", {d.key: d for d in (FACTS, OTHER)}.__getitem__)
    both = ("--dataset", OTHER.key)
    gold.db.execute("UPDATE gold SET value = value - 10")
    gold.state = ("2023", "t1")
    run(*both)
    gold.db.execute("UPDATE gold SET value = value + 10")
    gold.state = ("2023", "t2")

    def sums():
        states = read_current_manifest(root).datasets
        installed, published, folders = [], [], []
        with duckdb.connect(str(root / MAIN), read_only=True) as db:
            db.execute("SET file_search_path = ?", [root.as_posix()])
            for name in (FACTS.key, OTHER.key):
                state = states[name]
                listed = [str(root / f.path) for f in state.files]
                base = root / "data" / state.source / state.dataset
                visible = [str(p) for p in base.rglob("*.parquet")]
                query = "SELECT sum(value)::INT FROM read_parquet(?, hive_partitioning=false)"
                published.append(db.execute(query, [listed]).fetchone()[0])
                folders.append(db.execute(query, [visible]).fetchone()[0])
                installed.append(
                    db.execute(f"SELECT sum(value)::INT FROM {name}").fetchone()[0]
                )
        return installed, published, folders

    cut(root, run, monkeypatch, step, number, *both)
    installed, published, visible = sums()
    record(
        request,
        step=step,
        hit=number,
        catalog=installed,
        manifest=published,
        raw=visible,
    )
    assert installed == [23, 3]
    assert published == ([23, 23] if step == "manifests" else [23, 3])
    assert visible == ([26, 3] if step == "catalog" else [23, 26])
    run(*both)
    assert sums() == ([23, 23], [23, 23], [23, 23])


def test_skip_another_dataset_with_case_preserved_on_disk(window, monkeypatch, request):
    """Covers: ETL-141. The folder spelling is different, but every named file opens."""
    if os.name != "nt":
        pytest.skip("case-insensitive local filesystem only")
    root, gold, _ = window
    gold.state = ("2023", "t1")
    gold.db.execute("UPDATE gold SET value = value - 10")
    monkeypatch.setattr(cli, "dataset", {d.key: d for d in (FACTS, OTHER)}.__getitem__)
    monkeypatch.setattr(
        sys, "argv", [OTHER.key if arg == FACTS.key else arg for arg in sys.argv]
    )
    assert cli.main() == 0
    original = root / "data/fixture/observations"
    renamed = original.with_name("Observations")
    original.rename(renamed)
    assert original.samefile(renamed)
    assert rows(root, MAIN) == OLD
    reads = gold.csv_writes
    assert cli.main() == 0
    assert gold.csv_writes == reads
    items = read_current_manifest(root).datasets[FACTS.key].files
    missing = [f.path for f in items if not (root / f.path).is_file()]
    record(request, missing=missing, reads=gold.csv_writes - reads)
    assert rows(root, MAIN) == OLD and not missing
