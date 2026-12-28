#!/usr/bin/env python3
"""Which ways of placing a file without replacing one a folder supports.

    python probe_export_mount.py /opt/analytics

Run it where the export runs (inside its container, on the mounted root)
before the export code that places data files with a no-replace step is
used there. It needs nothing but Python: no repository code, no database.

It creates one new folder `probe_mount_<random>` directly under the folder
given, works only inside it, and removes it. It touches no other file. If
that folder cannot be removed it says so and names it.

For each way it reports `works` or the error, and whether a taken name was
refused with both files left as they were:

1. hard link, then remove the old name          (the export's first choice)
2. renameat2(RENAME_NOREPLACE)                  (its second)
3. exclusive create                             (how temporary files start)
4. plain rename onto a free name                (its last resort, after a check)

It judges as the export does. A way counts as "not supported" only for the
errors the export itself moves on from (EPERM, EACCES, ENOSYS, ENOTSUP,
EOPNOTSUPP, EINVAL, EMLINK, EXDEV). Any other error is one the export would
stop on, and so is a failed exclusive create, which every write begins with.

Exit 0 if 1 or 2 works and 3 works. Exit 3 if only the check-then-rename
way is left (the export still runs, relying on one writer per root). Exit 1
if the export would fail here, or the probe could not clean up.
"""

from __future__ import annotations

import ctypes
import errno
import os
import sys
import uuid
from pathlib import Path


#: The same set as `analytics_export.target._NOT_SUPPORTED`. Copied, because
#: this file must run without the repository.
NOT_SUPPORTED = frozenset(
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


def _renameat2(source: Path, destination: Path) -> None:
    call = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if call is None:
        raise OSError(errno.ENOSYS, "renameat2 is not available in this C library")
    if call(-100, os.fsencode(source), -100, os.fsencode(destination), 1):
        number = ctypes.get_errno()
        raise OSError(number, os.strerror(number))


def _try(name, place, folder: Path) -> str:
    """'works', 'unsupported' (the export moves on) or 'fails' (it stops)."""
    new, taken = folder / f"{name}.new", folder / f"{name}.placed"
    new.write_bytes(b"first")
    try:
        place(new, taken)
    except OSError as error:
        moves_on = error.errno in NOT_SUPPORTED
        print(
            f"{name}: {'NOT SUPPORTED' if moves_on else 'FAILS'} "
            f"({type(error).__name__}: {error})"
        )
        return "unsupported" if moves_on else "fails"
    if taken.read_bytes() != b"first" or new.exists():
        print(f"{name}: WRONG RESULT (the file did not simply move)")
        return "fails"
    new.write_bytes(b"second")
    try:
        place(new, taken)
    except FileExistsError:
        intact = taken.read_bytes() == b"first" and new.read_bytes() == b"second"
        print(f"{name}: works; a taken name is refused, both files intact: {intact}")
        return "works" if intact else "fails"
    except OSError as error:
        print(f"{name}: works, but a taken name gave {type(error).__name__}: {error}")
        return "fails"
    print(f"{name}: UNSAFE, a taken name was REPLACED (now {taken.read_bytes()!r})")
    return "fails"


def _link(source: Path, destination: Path) -> None:
    os.link(source, destination)
    source.unlink()


def _exclusive(source: Path, destination: Path) -> None:
    with open(destination, "xb") as out:
        out.write(source.read_bytes())
    source.unlink()


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__)
        return 1
    folder = Path(sys.argv[1]) / f"probe_mount_{uuid.uuid4().hex}"
    folder.mkdir()
    print(f"probing in {folder}")
    try:
        link = _try("1 hard link", _link, folder)
        noreplace = _try("2 renameat2 noreplace", _renameat2, folder)
        exclusive = _try("3 exclusive create", _exclusive, folder)
        free = folder / "4.new"
        free.write_bytes(b"first")
        try:
            os.rename(free, folder / "4.placed")
            plain = True
            print("4 plain rename onto a free name: works")
        except OSError as error:
            plain = False
            print(f"4 plain rename: NOT SUPPORTED ({type(error).__name__}: {error})")
    finally:
        for path in sorted(folder.iterdir()):
            path.unlink()
        folder.rmdir()
    if folder.exists():
        print(f"COULD NOT REMOVE {folder}")
        return 1
    print("scratch folder removed")
    if exclusive != "works":
        print("RESULT: the export would FAIL here: no exclusive create")
        return 1
    # The export tries 1, then 2, then check-and-rename, and stops at the
    # first that works or that fails with an error it does not move on from.
    for outcome in (link, noreplace):
        if outcome == "works":
            print("RESULT: the export can place files in one refusing step here")
            return 0
        if outcome == "fails":
            print("RESULT: the export would FAIL here, at the way marked above")
            return 1
    if plain:
        print("RESULT: only check-then-rename is left; the export says so in its log")
        return 3
    print("RESULT: the export would FAIL here: no way of placing a file works")
    return 1


if __name__ == "__main__":
    sys.exit(main())
