"""Publication, ownership and retained readers on a tiny real export. Covers: ETL-141."""

import json
import os
import shutil
import sys
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

import pytest

from data_ingestion_toolbox.analytics_export import (
    catalog,
    export,
    read_current_manifest,
)
from data_ingestion_toolbox.analytics_export.manifest import publish_manifest
from data_ingestion_toolbox.analytics_export.target import DirectoryTarget, sha256_of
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
    rows,
)
from tests.unit.analytics_export.test_pr450_breakers import cut, put

pytestmark = pytest.mark.unit
windows = pytest.mark.skipif(
    os.name != "nt", reason="Windows path and sharing semantics"
)


def files(root):
    return read_current_manifest(root).datasets[FACTS.key].files


def _fd_path(fd):
    """Identify the file at fsync, including on Windows without /proc."""
    if os.name != "nt":
        return Path(os.readlink(f"/proc/self/fd/{fd}"))

    import ctypes
    import msvcrt
    from ctypes import wintypes

    final_path = ctypes.WinDLL(
        "kernel32", use_last_error=True
    ).GetFinalPathNameByHandleW
    final_path.argtypes = [
        wintypes.HANDLE,
        wintypes.LPWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
    ]
    final_path.restype = wintypes.DWORD
    buf = ctypes.create_unicode_buffer(32768)
    length = final_path(msvcrt.get_osfhandle(fd), buf, len(buf), 0)
    assert 0 < length < len(buf), ctypes.get_last_error()
    return Path(buf.value)


def _ordinary_retry(root):
    assert cli.main() == 0
    assert rows(root, MAIN) == manifest_rows(root) == folder_rows(root) == NEW


def _recover_cut(root, caplog):
    (left,) = root.rglob("*.writing")
    before = left.read_bytes()
    _ordinary_retry(root)
    assert left.read_bytes() == before and left.name in caplog.text


def test_cut_while_copying_a_data_file(window, monkeypatch, caplog):
    """Covers: ETL-141. Cut while copying a data file."""
    root, _, run = window

    def partial_copy(source, out, *args):
        out.write(source.read(10))
        out.flush()
        raise PowerCut

    with monkeypatch.context() as patch:
        patch.setattr(shutil, "copyfileobj", partial_copy)
        with pytest.raises(PowerCut):
            run()
    _recover_cut(root, caplog)


def _before_first_install(patch, root, area, action):
    """Intercept the filesystem operation, after all preflight checks."""
    fired = False

    def before_install(install, src, dst):
        nonlocal fired
        if (
            not fired
            and Path(dst).suffix == ".parquet"
            and Path(dst).is_relative_to(root / area)
        ):
            fired = True
            action(Path(src), Path(dst))
        return install(src, dst)

    for operation in ("rename", "link", "replace"):
        patch.setattr(os, operation, partial(before_install, getattr(os, operation)))


def test_cut_just_before_staging_rename(window, monkeypatch, caplog):
    """Covers: ETL-141. Cut just before staging rename."""
    root, _, run = window

    def stop(src, dst):
        raise PowerCut

    with monkeypatch.context() as patch:
        _before_first_install(patch, root, "unpublished", stop)
        with pytest.raises(PowerCut):
            run()
    _recover_cut(root, caplog)
    assert not list((root / "unpublished").rglob("*.parquet"))


@pytest.mark.parametrize("which", ["progress", "manifests", "current.json"])
def test_cut_while_writing_a_small_text_file(window, monkeypatch, caplog, which):
    """Covers: ETL-141. Cut while writing a small text file."""
    root, _, run = window
    # A retry within the same second reuses even the timestamped manifest name.
    if which == "manifests":
        now = datetime(2026, 12, 6, 12, 1, tzinfo=timezone.utc)
        monkeypatch.setattr(
            cli, "export_datasets", partial(cli.export_datasets, now=lambda: now)
        )
    fsync = os.fsync

    def before_sync(fd):
        path = _fd_path(fd)
        if path.suffix == ".writing" and (
            path.parent.name == which or path.name.startswith(which + ".")
        ):
            raise PowerCut
        return fsync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", before_sync)
        with pytest.raises(PowerCut):
            run()
    _recover_cut(root, caplog)


@pytest.mark.parametrize("area", ["unpublished", "data"])
@pytest.mark.parametrize("identical", [False, True])
def test_destination_appears_at_install(window, monkeypatch, area, identical):
    """Covers: ETL-141. Destination appears at install."""
    root, _, _ = window
    occupied = []

    def race(src, dst):
        put(dst, src.read_bytes() if identical else b"private")
        occupied.append((dst, dst.stat().st_ino))

    _before_first_install(monkeypatch, root, area, race)
    if identical:
        _ordinary_retry(root)
        assert (root / files(root)[0].path).stat().st_ino == occupied[0][1]
    else:
        assert cli.main() == 1
        assert occupied[0][0].read_bytes() == b"private"
        assert rows(root, MAIN) == manifest_rows(root) == OLD


@pytest.mark.parametrize("area", ["data", "unpublished", "writing"])
def test_occupied_destination(window, area):
    """Covers: ETL-141. Occupied destination."""
    root, gold, _ = window
    donor = root.parent / "donor"
    cli.export_datasets(gold, donor, [FACTS], scratch_directory=root.parent)
    new = files(donor)[0]
    relative = new.path if area == "data" else export._staged(new.path)
    occupied = root / (relative + (".writing" if area == "writing" else ""))
    old = read_current_manifest(root)
    put(occupied, (root / files(root)[0].path).read_bytes())
    original = sha256_of(occupied)
    assert (
        original != new.sha256
        and new.path not in (root / export.WRITTEN_LIST).read_text()
    )

    if area == "writing":
        journal = root / export.WRITTEN_LIST
        legacy = "".join(item.path + "\n" for item in files(root))
        journal.write_text(legacy, encoding="utf-8")
        pointer = put(root / "current.json.writing")
        progress = put(root / f"progress/{FACTS.key}.json.writing")
        _ordinary_retry(root)
        assert sha256_of(occupied) == original
        assert pointer.read_bytes() == progress.read_bytes() == b"private"
        assert journal.read_text(encoding="utf-8").startswith(legacy + new.path + "\t")
        return
    assert cli.main() == 1
    assert sha256_of(occupied) == original
    assert read_current_manifest(root) == old and rows(root, MAIN) == OLD


def test_unverified_stage_overwrites_live_data(window, monkeypatch):
    """Covers: ETL-141. Unverified stage overwrites live data."""
    root, gold, _ = window
    gold.db.execute("UPDATE gold SET value = value - 10")
    gold.state = ("2023", "t1")
    live = files(root)[0]
    (root / "unpublished").rename(root / "empty")
    staged = export._staged(live.path)
    if os.name == "nt":
        staged = staged.replace("fixture/", "Fixture/")
    twin = put(root / staged, (root / files(root)[1].path).read_bytes())
    original = sha256_of(twin)
    assert original != live.sha256
    monkeypatch.setattr(sys, "argv", [*sys.argv, "--full"])

    assert cli.main() == 1
    assert sha256_of(twin) == original
    assert sha256_of(root / live.path) == live.sha256 and rows(root, MAIN) == OLD


@pytest.mark.parametrize("area", ["data", "unpublished"])
def test_conflict_after_checkpoint(window, monkeypatch, area):
    """Covers: ETL-141. Conflict after checkpoint."""
    root, _, _ = window
    write = DirectoryTarget.write_text
    old = files(root)[0]
    occupied = []
    before = set((root / "data").rglob("*.parquet"))

    def inject(self, relative, text):
        write(self, relative, text)
        if not occupied and relative == f"progress/{FACTS.key}.json":
            checkpoint = json.loads(text)["files"]
            if len(checkpoint) < 2:
                return
            path = checkpoint[1]["path"]
            dest = root / (path if area == "data" else export._staged(path))
            occupied.append(put(dest, (root / old.path).read_bytes()))

    monkeypatch.setattr(DirectoryTarget, "write_text", inject)
    assert cli.main() == 1
    assert sha256_of(occupied[0]) == old.sha256
    assert files(root)[0] == old and rows(root, MAIN) == OLD
    assert set((root / "data").rglob("*.parquet")) - set(occupied) == before


def test_intent_before_any_copy(window, monkeypatch):
    """Covers: ETL-141. Intent before any copy."""
    root, gold, run = window
    attempted = []

    def abort(self, local, relative, **kwargs):
        attempted.append(relative.replace("unpublished/", "data/", 1))
        raise PowerCut

    with monkeypatch.context() as patch:
        patch.setattr(DirectoryTarget, "put_file", abort)
        with pytest.raises(PowerCut):
            run()
    (path,) = attempted
    assert not (root / path).exists() and not (root / export._staged(path)).exists()
    victim = put(root / path)
    gold.state = ("2023", "t1")
    run()
    assert victim.read_bytes() == b"private"
    assert path not in (root / export.WRITTEN_LIST).read_text()


@pytest.mark.parametrize(
    "kind", ["history", "aborted", "intent", "staged-mirror", "copy", "legacy", "size"]
)
def test_reused_path(window, monkeypatch, kind):
    """Covers: ETL-141. Reused path."""
    root, gold, run = window
    old = files(root)[0]
    journal = root / export.WRITTEN_LIST
    payload = b"private"
    if kind in ("history", "size"):
        journal.unlink()
        previous = read_current_manifest(root)
        payload = (root / old.path).read_bytes()
        run()
        relative = old.path
        if kind == "history":  # same length, different digest
            payload = b"!" + payload[1:]
        else:  # matching digest, wrong recorded length
            old_manifest = root / "manifests" / f"{previous.snapshot_id}.json"
            previous.datasets[FACTS.key].files[0].bytes += 1
            old_manifest.write_text(previous.to_json(), encoding="utf-8")
    else:
        if kind in ("aborted", "intent"):
            cut(
                root,
                run,
                monkeypatch,
                "progress" if kind == "aborted" else "unpublished",
                1,
            )
            (staged,) = (root / "unpublished").rglob("*.parquet")
            relative = "data/" + staged.relative_to(root / "unpublished").as_posix()
            staged.unlink()
            assert relative in journal.read_text()
        elif kind == "staged-mirror":
            relative = export._staged(old.path)
        else:
            relative = "data/fixture/other/" + "c3" * 16 + ".parquet"
            if kind == "legacy":
                with journal.open("a", encoding="utf-8") as handle:
                    handle.write(relative + "\n")
            else:
                note = {"datasets": {FACTS.key: {"files": [{"path": relative}]}}}
                put(root / "manifests/notes.bak", json.dumps(note).encode())
        gold.state = ("2023", "t1")
    assert not (root / relative).exists()
    victim = put(root / relative, payload)
    reads = gold.csv_writes
    run()
    assert victim.read_bytes() == payload and gold.csv_writes == reads
    if relative.startswith("data/"):
        assert relative in export.unrecorded_files(root)


@windows
def test_recorded_junction(window):
    """Covers: ETL-141. Recorded junction."""
    import _winapi

    root, gold, run = window
    old = files(root)[0]
    gold.db.execute("UPDATE gold SET state_fips = '56'")
    run()
    directory = (root / old.path).parent
    outside = root.parent / "sibling"
    directory.rename(outside)
    # Even identical bytes outside the export root must never move.
    saved = root / old.path.replace("data/", "superseded/", 1)
    victim = put(outside / saved.name, saved.read_bytes())
    _winapi.CreateJunction(str(outside), str(directory))
    try:
        run()
        assert sha256_of(victim) == old.sha256
    finally:
        directory.rmdir()
        outside.rename(directory)


def test_staging_symlink(window):
    """Covers: ETL-141. Staging symlink."""
    root, _, _ = window
    stage = root / "unpublished"
    stage.rename(root / "empty")
    outside = root.parent / "other"
    outside.mkdir()
    stage.symlink_to(outside, target_is_directory=True)
    try:
        assert cli.main() == 1
        assert not list(outside.iterdir()) and rows(root, MAIN) == OLD
    finally:
        stage.unlink()


def test_temporary_build_names(window):
    """Covers: ETL-141. Temporary build names."""
    root, _, run = window
    names = [
        put(root / MAIN.parent / (catalog.BUILDING_NAME + s)) for s in ("", ".wal")
    ]
    run()
    assert all(p.read_bytes() == b"private" for p in names)
    assert rows(root, MAIN) == NEW


@windows
@pytest.mark.parametrize(
    "form", ["dot", "space", "backslash", "mixed", "absolute", "extended"]
)
def test_alias_at_skip_other_dataset(window, monkeypatch, form):
    """Covers: ETL-141. Alias at skip other dataset."""
    root, gold, _ = window
    gold.state = ("2023", "t1")
    gold.db.execute("UPDATE gold SET value = value - 10")
    monkeypatch.setattr(cli, "dataset", {d.key: d for d in (FACTS, OTHER)}.__getitem__)
    monkeypatch.setattr(
        sys, "argv", [OTHER.key if a == FACTS.key else a for a in sys.argv]
    )
    assert cli.main() == 0
    manifest = read_current_manifest(root)
    item = manifest.datasets[FACTS.key].files[0]
    path = item.path
    live = root / path
    item.path = {
        "dot": path + ".",
        "space": path + " ",
        "backslash": path.replace("/", "\\"),
        "mixed": path.replace("fixture/", "fixture\\"),
        "absolute": str(live),
        "extended": "\\\\?\\" + str(live),
    }[form]
    assert (root / item.path).samefile(live)
    publish_manifest(DirectoryTarget(root), manifest)
    reads = gold.csv_writes

    assert cli.main() == 1
    assert gold.csv_writes == reads
    assert sha256_of(live) == item.sha256 and rows(root, MAIN) == OLD
    assert path not in export._stray_files(DirectoryTarget(root), manifest, None)


@pytest.mark.parametrize("fault", ["missing-pointer", "wrong-digest"])
def test_listed_alternate_keeps_its_files(window, monkeypatch, fault):
    """Covers: ETL-141. Listed alternate keeps its files."""
    root, gold, run = window
    with monkeypatch.context() as patch:
        block_install(patch, root, [PermissionError] * 3)
        run()
    (alternate,) = catalog.alternates(root)
    assert rows(root, alternate) == NEW
    if fault == "missing-pointer":
        (root / "current.json").unlink()
        cli.export_datasets(gold, root, [], scratch_directory=root.parent)
    else:
        index = alternate.parent / "alternates.json"
        index.write_text(json.dumps({alternate.name: "0" * 64}), encoding="utf-8")
        gold.state = ("2023", "t3")
        gold.db.execute("UPDATE gold SET value = value + 10")
        run()
    assert rows(root, alternate) == NEW
    assert catalog.alternates(root) == [alternate]


@windows
def test_two_locked_catalogs(window):
    """Covers: ETL-141. Two locked catalogs."""
    root, gold, run = window
    with (root / MAIN).open("rb") as main:
        run()
        (alternate,) = catalog.alternates(root)
        assert rows(root, alternate) == NEW
        with alternate.open("rb"):
            index = alternate.parent / "alternates.json"
            before = index.read_bytes()
            assert cli.main() == 1
            after = index.read_bytes()
            main.close()
            gold.state = ("2023", "t3")
            gold.db.execute("UPDATE gold SET value = value + 10")
            run()
            assert rows(root, MAIN) == [(1980, 21), (1990, 22)]
            assert after == before and catalog.alternates(root) == [alternate]
            assert rows(root, alternate) == NEW
    run()
    assert not alternate.exists() and not catalog.alternates(root)
