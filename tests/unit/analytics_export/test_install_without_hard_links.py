"""Placing a finished data file where the filesystem has no hard links.

The export container writes to a Windows drive through a bind mount, where
a hard link or `renameat2` may be refused. Each way of placing a file must
refuse a name that is taken, and a refusal that is not "unsupported" must
not be worked around.
"""

from __future__ import annotations

import errno
import os
from pathlib import Path

import pytest

from data_ingestion_toolbox.analytics_export import target as target_module
from scripts import analytics_export as cli
from tests.unit.analytics_export.test_export_recovery import folder_rows, manifest_rows
from tests.unit.analytics_export.test_pr448_breakers import (
    MAIN,
    NEW,
    PowerCut,
    rows,
    window,  # noqa: F401 - the fixture
)

pytestmark = [
    pytest.mark.unit,
    pytest.mark.skipif(os.name == "nt", reason="Windows places files with os.rename"),
]


def _no_links(*_args, **_kwargs):
    raise OSError(errno.EPERM, "Operation not permitted")


def _no_renameat2(*_args, **_kwargs):
    raise OSError(errno.EINVAL, "Invalid argument")


def _restrict(monkeypatch, mode):
    monkeypatch.setattr(target_module, "_warned_no_atomic_install", False)
    if mode != "link":
        monkeypatch.setattr(os, "link", _no_links)
    if mode == "check":
        monkeypatch.setattr(target_module, "_rename_noreplace", _no_renameat2)


MODES = ["link", "renameat2", "check"]


@pytest.mark.parametrize("mode", MODES)
def test_each_way_places_a_file_and_refuses_a_taken_name(
    tmp_path, monkeypatch, caplog, mode
):
    """Covers: ETL-141. Hard link, `renameat2(RENAME_NOREPLACE)` (the real
    call), and check-then-rename: the file gets its name, and a second file
    is refused that name with both left as they were. Only the last way,
    which is not one step, is announced in the log."""
    _restrict(monkeypatch, mode)
    source, destination = tmp_path / "new", tmp_path / "placed"
    source.write_bytes(b"new")
    target_module._rename_data(source, destination)
    assert destination.read_bytes() == b"new" and not source.exists()
    assert ("neither hard links" in caplog.text) == (mode == "check")
    source.write_bytes(b"other")
    with pytest.raises(FileExistsError):
        target_module._rename_data(source, destination)
    assert destination.read_bytes() == b"new" and source.read_bytes() == b"other"


def test_a_failure_that_is_not_unsupported_is_not_worked_around(tmp_path, monkeypatch):
    """Covers: ETL-141. A full disk is a failure, not a reason to try
    another way of placing the file."""

    def full(*_args, **_kwargs):
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(os, "link", full)
    source, destination = tmp_path / "new", tmp_path / "placed"
    source.write_bytes(b"new")
    with pytest.raises(OSError) as raised:
        target_module._rename_data(source, destination)
    assert raised.value.errno == errno.ENOSPC
    assert source.exists() and not destination.exists()


def test_a_name_that_cannot_be_looked_at_is_never_taken_as_free(tmp_path, monkeypatch):
    """Covers: ETL-141. Check-then-rename, with the destination occupied
    and the look at it failing (an I/O error): the error is raised and the
    occupant is not replaced. `os.path.lexists` would have said "free"."""
    _restrict(monkeypatch, "check")
    source, destination = tmp_path / "new", tmp_path / "placed"
    source.write_bytes(b"new")
    destination.write_bytes(b"theirs")
    lstat = Path.lstat

    def unreadable(self, *args, **kwargs):
        if self == destination:
            raise OSError(errno.EIO, "Input/output error")
        return lstat(self, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "lstat", unreadable)
        with pytest.raises(OSError) as raised:
            target_module._rename_data(source, destination)
    assert raised.value.errno == errno.EIO
    assert destination.read_bytes() == b"theirs" and source.read_bytes() == b"new"


def test_the_check_then_rename_warning_is_given_in_every_run(
    window,  # noqa: F811
    monkeypatch,
    caplog,
):
    """Covers: ETL-141. A root that relies on check-then-rename says so in
    the log of each run, not only the first of a process."""
    _, gold, run = window
    _restrict(monkeypatch, "check")
    run()
    assert caplog.text.count("neither hard links") == 1
    gold.db.execute("UPDATE gold SET value = value + 100")
    gold.state = ("2023", "t3")
    run()
    assert caplog.text.count("neither hard links") == 2


@pytest.mark.parametrize("mode", MODES)
def test_an_export_publishes_whichever_way_files_are_placed(
    window,  # noqa: F811
    monkeypatch,
    mode,
):
    """Covers: ETL-141. A whole run (stage, promote, retire the replaced
    files) with hard links refused, and with `renameat2` refused as well."""
    root, _, run = window
    _restrict(monkeypatch, mode)
    run()
    assert rows(root, MAIN) == manifest_rows(root) == folder_rows(root) == NEW


@pytest.mark.parametrize("mode", MODES)
def test_a_stranger_at_a_data_path_is_refused_whichever_way(
    window,  # noqa: F811
    monkeypatch,
    capsys,
    mode,
):
    """Covers: ETL-141. A file that appears at a data path between the
    checks and the placing is not replaced, with or without hard links."""
    root, _, _ = window
    _restrict(monkeypatch, mode)
    planted = []
    place = target_module._rename_data

    def stranger_first(source, destination):
        if not planted and destination.is_relative_to(root / "data"):
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(b"not the export's")
            planted.append(destination)
        return place(source, destination)

    monkeypatch.setattr(target_module, "_rename_data", stranger_first)
    assert cli.main() == 1
    assert planted and planted[0].read_bytes() == b"not the export's"


def test_a_cut_between_the_link_and_removing_the_old_name_recovers(
    window,  # noqa: F811
    monkeypatch,
):
    """Covers: ETL-141. The hard-link way leaves two complete names if it
    is cut in the middle. One ordinary run puts that right."""
    root, _, run = window
    link = os.link
    done = []

    def link_then_cut(source, destination):
        link(source, destination)
        if not done:
            done.append(destination)
            raise PowerCut

    with monkeypatch.context() as patch:
        patch.setattr(os, "link", link_then_cut)
        with pytest.raises(PowerCut):
            run()
    run()
    assert rows(root, MAIN) == manifest_rows(root) == folder_rows(root) == NEW


def test_the_mount_probe_reports_and_leaves_nothing_behind(
    tmp_path, monkeypatch, capsys
):
    """Covers: ETL-141. The probe an operator runs on the mounted root
    works only inside a folder it creates and removes, and says which ways
    of placing a file are there."""
    from scripts import probe_export_mount

    (tmp_path / "theirs.txt").write_text("untouched")
    monkeypatch.setattr("sys.argv", ["probe_export_mount.py", str(tmp_path)])
    assert probe_export_mount.main() == 0
    output = capsys.readouterr().out
    assert "1 hard link: works; a taken name is refused" in output
    assert "2 renameat2 noreplace: works; a taken name is refused" in output
    assert [path.name for path in tmp_path.iterdir()] == ["theirs.txt"]

    monkeypatch.setattr(os, "link", _no_links)
    monkeypatch.setattr(probe_export_mount, "_renameat2", _no_renameat2)
    assert probe_export_mount.main() == 3
    assert "only check-then-rename is left" in capsys.readouterr().out
    assert [path.name for path in tmp_path.iterdir()] == ["theirs.txt"]

    # An error the export does not move on from: it would stop there.
    def broken(*_args, **_kwargs):
        raise OSError(errno.EIO, "Input/output error")

    monkeypatch.setattr(os, "link", broken)
    assert probe_export_mount.main() == 1
    assert "1 hard link: FAILS" in capsys.readouterr().out

    # No exclusive create: no write of the export could even begin.
    monkeypatch.setattr(os, "link", _no_links)
    monkeypatch.setattr(probe_export_mount, "_exclusive", broken)
    assert probe_export_mount.main() == 1
    assert "no exclusive create" in capsys.readouterr().out
    assert [path.name for path in tmp_path.iterdir()] == ["theirs.txt"]
    assert probe_export_mount.NOT_SUPPORTED == target_module._NOT_SUPPORTED
