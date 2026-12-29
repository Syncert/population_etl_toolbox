"""Where the export's files are kept (ADR-0016 rule 8).

The export writes through four operations: put a finished file at a relative
path, read and replace a small text file, and move a file between the root's
top folders (`unpublished/` to `data/` when it is published, `data/` to
`superseded/` when it is replaced).
One implementation exists, a directory. A local folder, a bind mount and a
mounted network share are all a directory, so changing between them is
configuration. Object storage would be a second implementation of the same
operations and is refused until it is built.

Temporary writes use fresh names in the destination folder. Metadata can
be replaced atomically. Installing immutable data requires a no-replace
rename: `os.rename` on Windows; elsewhere a hard link, or where the
filesystem has none `renameat2(RENAME_NOREPLACE)`, or where it has neither
a check followed by a rename (see `_rename_data`).
"""

from __future__ import annotations

import ctypes
import errno
import hashlib
import logging
import os
import re
import shutil
import stat
from collections.abc import Callable, Iterable
from pathlib import Path, PurePosixPath
from uuid import uuid4

LOGGER = logging.getLogger(__name__)
DATA_DIRECTORY = "data"
SUPERSEDED_DIRECTORY = "superseded"
#: Files a pass has written and no manifest names yet. Outside `data/`, so
#: a reader of the folder never sees them beside the rows they replace.
UNPUBLISHED_DIRECTORY = "unpublished"
_TEMPORARY = re.compile(r"(?:parquet|.+\.json)\.[0-9a-f]{32}\.writing")
_CHUNK = 4 * 1024 * 1024


class ExportTargetError(RuntimeError):
    """The home of the files cannot be used as configured."""


def _redirected(info: os.stat_result) -> bool:
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while chunk := handle.read(_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def _temporary(path: Path) -> Path:
    # Replace the long fingerprint in a partition's temporary name. Appending
    # a second 32-hex token can exceed the Windows path limit in Hive folders.
    label = "parquet" if path.suffix == ".parquet" else path.name
    return path.with_name(f"{label}.{uuid4().hex}.writing")


#: What a filesystem answers when it has no hard links or no
#: `renameat2(RENAME_NOREPLACE)`: a share, FAT, or a Windows drive seen from a
#: Linux container. Anything else (no space, a read-only mount) is a failure.
_NOT_SUPPORTED = frozenset(
    {
        errno.EPERM,
        errno.EACCES,
        errno.ENOSYS,
        errno.ENOTSUP,
        errno.EOPNOTSUPP,
        errno.EINVAL,
        errno.EMLINK,
        errno.EXDEV,
    }
)
_warned_no_atomic_install = False


def announce_placing_again() -> None:
    """Start of a run: the check-then-rename warning is due once more."""
    global _warned_no_atomic_install
    _warned_no_atomic_install = False


def _rename_noreplace(source: Path, destination: Path) -> None:
    """Linux `renameat2(RENAME_NOREPLACE)`: one step, refuses a taken name."""
    renameat2 = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if renameat2 is None:
        raise OSError(errno.ENOSYS, "renameat2 is not available")
    at_cwd, noreplace = -100, 1
    if renameat2(
        at_cwd, os.fsencode(source), at_cwd, os.fsencode(destination), noreplace
    ):
        number = ctypes.get_errno()
        raise OSError(number, os.strerror(number), str(destination))


def _rename_data(source: Path, destination: Path) -> None:
    """Give a finished file its name, never replacing a file that has it.

    Windows: `os.rename` refuses a taken name. Elsewhere, the first of
    these the filesystem supports:

    1. hard link, then remove the old name. A cut between the two leaves
       two complete names, never a partial file.
    2. `renameat2(RENAME_NOREPLACE)`, one step.
    3. look, then rename. Not one step: a file that appears between the
       look and the rename would be replaced. Only a second writer can do
       that, and one writer per root is the rule (ADR-0016 rule 10). Used
       only where 1 and 2 are refused as unsupported, and said once in the
       log of every run, so that it is known which roots rely on it. A
       name that cannot be looked at is an error, never taken as free.

    A taken name raises `FileExistsError` in all three.
    """
    global _warned_no_atomic_install
    if os.name == "nt":
        os.rename(source, destination)
        return
    try:
        os.link(source, destination)
    except FileExistsError:
        raise
    except OSError as error:
        if error.errno not in _NOT_SUPPORTED:
            raise
    else:
        source.unlink()
        return
    try:
        _rename_noreplace(source, destination)
        return
    except FileExistsError:
        raise
    except OSError as error:
        if error.errno not in _NOT_SUPPORTED:
            raise
    try:
        # Not os.path.lexists: that answers False for any error, and a name
        # that could not be looked at (EIO, EACCES) may well be taken.
        destination.lstat()
    except FileNotFoundError:
        pass
    else:
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), str(destination))
    if not _warned_no_atomic_install:
        _warned_no_atomic_install = True
        LOGGER.warning(
            "%s supports neither hard links nor a no-replace rename; files "
            "are placed by a check and a rename, which relies on this being "
            "the only export writing to the root",
            destination.parent,
        )
    os.rename(source, destination)


class DirectoryTarget:
    """The files' home as a directory the process can see."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def check_paths(self, relatives: Iterable[str]) -> None:
        """Check one batch of paths. Never carry trust across catalog checks."""
        checked: set[tuple[str, ...]] = set()
        for relative in relatives:
            self._resolve(relative, checked_folders=checked)

    def _resolve(
        self, relative: str, *, checked_folders: set[tuple[str, ...]] | None = None
    ) -> Path:
        pure = PurePosixPath(relative)
        if (
            not pure.parts
            or pure.is_absolute()
            or relative != pure.as_posix()
            or "\\" in relative
            or ":" in relative
            or any(part.endswith((".", " ")) for part in pure.parts)
        ):
            raise ExportTargetError(f"{relative!r} is not a path inside the root")
        path = self.root
        for depth, part in enumerate(pure.parts, start=1):
            path /= part
            # Exact spelling, even on Windows. Only a parent we actually
            # inspected in this batch can be skipped, never the leaf.
            parents = checked_folders if depth < len(pure.parts) else None
            if parents is not None and pure.parts[:depth] in parents:
                continue
            try:
                info = path.lstat()
            except FileNotFoundError:
                break
            if _redirected(info):
                raise ExportTargetError(f"{path} is a link or reparse point")
            if parents is not None and stat.S_ISDIR(info.st_mode):
                parents.add(pure.parts[:depth])
        return self.root.joinpath(*pure.parts)

    def exists(self, relative: str) -> bool:
        return self._resolve(relative).is_file()

    def size(self, relative: str) -> int:
        return self._resolve(relative).stat().st_size

    def matches(self, relative: str, size: int, digest: str) -> bool:
        path = self._resolve(relative)
        return path.stat().st_size == size and sha256_of(path) == digest

    def _install_data(self, source: Path, destination: Path) -> bool:
        """Return False if identical bytes were already in place."""
        try:
            _rename_data(source, destination)
        except FileExistsError as error:
            relative = destination.relative_to(self.root).as_posix()
            if self.exists(relative) and self.matches(
                relative, source.stat().st_size, sha256_of(source)
            ):
                return False
            raise ExportTargetError(f"{relative} is already occupied") from error
        return True

    def put_file(
        self,
        local: Path,
        relative: str,
        *,
        sha256: str,
        on_verified: Callable[[], None] | None = None,
    ) -> None:
        """Copy exclusively and record the verified bytes before the rename."""
        target = self._resolve(relative)
        target.parent.mkdir(parents=True, exist_ok=True)
        writing = _temporary(target)
        with local.open("rb") as source, writing.open("xb") as out:
            shutil.copyfileobj(source, out, _CHUNK)
        if sha256_of(writing) != sha256:
            raise ExportTargetError(
                f"{relative}: the copy does not match the file that was "
                "written. It was left under its temporary name."
            )
        if on_verified:
            on_verified()
        if not self._install_data(writing, target):
            LOGGER.warning(
                "Identical destination found. Left temporary file %s", writing
            )

    def read_text(self, relative: str) -> str | None:
        path = self._resolve(relative)
        if not path.is_file():
            return None
        return path.read_text(encoding="utf-8")

    def write_text(self, relative: str, text: str) -> None:
        """Replace a small text file in one rename."""
        path = self._resolve(relative)
        path.parent.mkdir(parents=True, exist_ok=True)
        writing = _temporary(path)
        with open(writing, "x", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(writing, path)

    def append_line(self, relative: str, line: str) -> None:
        """Add a line to a text file and have it on disk before returning."""
        path = self._resolve(relative)
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "a", encoding="utf-8", newline="\n") as handle:
            handle.write(line + "\n")
            handle.flush()
            os.fsync(handle.fileno())

    def files(self, directory: str) -> list[str]:
        """List regular files without traversing links or Windows junctions."""
        try:
            base = self._resolve(directory)
        except ExportTargetError:
            return []
        if not base.is_dir():
            return []
        pending = [base]
        found = []
        while pending:
            with os.scandir(pending.pop()) as entries:
                for entry in entries:
                    info = entry.stat(follow_symlinks=False)
                    if _redirected(info):
                        continue
                    if stat.S_ISDIR(info.st_mode):
                        pending.append(Path(entry.path))
                    elif stat.S_ISREG(info.st_mode):
                        found.append(Path(entry.path).relative_to(self.root).as_posix())
        return sorted(found)

    def report_temporaries(
        self, unpublished: Iterable[str], *metadata_directories: str
    ) -> None:
        """Report possible interrupted writes. A name never proves ownership."""
        for path in sorted(unpublished):
            if _TEMPORARY.fullmatch(Path(path).name):
                LOGGER.warning("Left temporary file %s", path)
        for directory in ("", *metadata_directories):
            try:
                parent = self._resolve(directory) if directory else self.root
            except ExportTargetError:
                continue
            for path in parent.glob("*.writing"):
                if _TEMPORARY.fullmatch(path.name):
                    LOGGER.warning(
                        "Left temporary file %s", path.relative_to(self.root)
                    )

    def move(self, relative: str, directory: str) -> str:
        """Move a file to the same path under another top folder of the
        root (`data/a/b` to `superseded/a/b`). Nothing is deleted: a name
        already taken under `superseded/` gets a number. Elsewhere adopt
        only an identical occupant."""
        inner = PurePosixPath(*PurePosixPath(relative).parts[1:]).as_posix()
        moved = f"{directory}/{inner}"
        target = self._resolve(moved)
        target.parent.mkdir(parents=True, exist_ok=True)
        source = self._resolve(relative)
        if directory == SUPERSEDED_DIRECTORY:
            counter = 0
            while True:
                try:
                    _rename_data(source, target)
                    break
                except FileExistsError:
                    counter += 1
                    target = self._resolve(f"{moved}.{counter}")
        elif (
            not self._install_data(source, target)
            and directory == UNPUBLISHED_DIRECTORY
        ):
            # A cut after link but before unlink left both names. Keep the
            # staged copy and get the verified duplicate out of data/.
            return self.move(relative, SUPERSEDED_DIRECTORY)
        return target.relative_to(self.root).as_posix()


def open_target(configured: str | Path) -> DirectoryTarget:
    """The target a configured root names. A URL is refused: only a
    directory is built (ADR-0016 rule 8, phases 0 and 1)."""
    text = str(configured)
    if "://" in text:
        scheme = text.split("://", 1)[0]
        raise ExportTargetError(
            f"ANALYTICS_EXPORT_ROOT is a {scheme}:// address. Only a folder "
            "is supported: a local path, a bind mount or a mounted share."
        )
    return DirectoryTarget(Path(text))
