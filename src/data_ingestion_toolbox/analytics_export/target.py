"""Where the export's files are kept (ADR-0016 rule 8).

The export writes through four operations: put a finished file at a relative
path, read and replace a small text file, and move a file between the root's
top folders (`unpublished/` to `data/` when it is published, `data/` to
`superseded/` when it is replaced).
One implementation exists, a directory. A local folder, a bind mount and a
mounted network share are all a directory, so changing between them is
configuration. Object storage would be a second implementation of the same
operations and is refused until it is built.

Only operations a network share does reliably are used: write under a
temporary name, then rename. No locks, no links, no reliance on modified
times, and nothing is deleted.
"""

from __future__ import annotations

import hashlib
import os
import shutil
from pathlib import Path, PurePosixPath

DATA_DIRECTORY = "data"
SUPERSEDED_DIRECTORY = "superseded"
#: Files a pass has written and no manifest names yet. Outside `data/`, so
#: a reader of the folder never sees them beside the rows they replace.
UNPUBLISHED_DIRECTORY = "unpublished"
_WRITING = ".writing"
_CHUNK = 4 * 1024 * 1024


class ExportTargetError(RuntimeError):
    """The home of the files cannot be used as configured."""


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while chunk := handle.read(_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


class DirectoryTarget:
    """The files' home as a directory the process can see."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def _resolve(self, relative: str) -> Path:
        pure = PurePosixPath(relative)
        if pure.is_absolute() or ".." in pure.parts:
            raise ExportTargetError(f"{relative!r} is not a path inside the root")
        return self.root.joinpath(*pure.parts)

    def exists(self, relative: str) -> bool:
        return self._resolve(relative).is_file()

    def size(self, relative: str) -> int:
        return self._resolve(relative).stat().st_size

    def put_file(self, local: Path, relative: str, *, sha256: str) -> None:
        """Copy a finished file into place, checked, under a temporary name
        first. A file already there is left as it is: names are fingerprints
        of the rows, so the same name is the same content."""
        target = self._resolve(relative)
        if target.is_file():
            return
        target.parent.mkdir(parents=True, exist_ok=True)
        writing = target.with_name(target.name + _WRITING)
        shutil.copyfile(local, writing)
        if sha256_of(writing) != sha256:
            raise ExportTargetError(
                f"{relative}: the copy does not match the file that was "
                "written. It was left under its temporary name."
            )
        os.replace(writing, target)

    def read_text(self, relative: str) -> str | None:
        path = self._resolve(relative)
        if not path.is_file():
            return None
        return path.read_text(encoding="utf-8")

    def write_text(self, relative: str, text: str) -> None:
        """Replace a small text file in one rename."""
        path = self._resolve(relative)
        path.parent.mkdir(parents=True, exist_ok=True)
        writing = path.with_name(path.name + _WRITING)
        with open(writing, "w", encoding="utf-8", newline="\n") as handle:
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
        """Every file under `directory`, as paths relative to the root."""
        base = self._resolve(directory)
        if not base.is_dir():
            return []
        return sorted(
            path.relative_to(self.root).as_posix()
            for path in base.rglob("*")
            if path.is_file()
        )

    def move(self, relative: str, directory: str) -> str:
        """Move a file to the same path under another top folder of the
        root (`data/a/b` to `superseded/a/b`). Nothing is deleted: a name
        already taken under `superseded/` gets a number; anywhere else the
        names are fingerprints, so the same name is the same content."""
        inner = PurePosixPath(*PurePosixPath(relative).parts[1:]).as_posix()
        moved = f"{directory}/{inner}"
        target = self._resolve(moved)
        counter = 0
        while directory == SUPERSEDED_DIRECTORY and target.exists():
            counter += 1
            target = self._resolve(f"{moved}.{counter}")
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(self._resolve(relative), target)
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
