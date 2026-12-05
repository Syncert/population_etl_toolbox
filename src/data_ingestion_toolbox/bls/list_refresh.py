"""When each BLS list last refreshed, and since when it has been refused.

download.bls.gov's edge refuses the scheduler for stretches, and the loaders
then keep the series or area list already stored (ADR-0015). That keeps the
list true to source, but dated. ``raw_bls.bls_list_refresh`` holds one row
per list so DQ-BLS-010 can warn once a list goes six months without a
refresh, which is the point ADR-0015 says to revisit the decision.

Both writers take a cursor, so a refresh is recorded in the transaction that
stores the list: a list is never marked fresh unless it was stored.

When download.bls.gov refuses, the owner may download a list by hand and
drop it, under the name BLS gives it (``la.series``, ``cu.area``), into the
manual download folder (owner's decision, 2026-12-04, amending ADR-0015). A
loader refused for now reads a dropped file that is newer than the list's
last refresh, through the same parser, and records it ``manual`` as of the
file's own modified time, so the six-month warning asks for a new download.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from data_ingestion_toolbox.normalization import sanitize_error_message

#: How long a list may go without a refresh before DQ-BLS-010 warns.
STALE_AFTER = "6 months"

#: Where the owner drops BLS lists downloaded by hand, relative to the
#: repository root (on the deployment host, inside the folder the scheduler
#: mounts). ``BLS_MANUAL_LIST_DIR`` overrides it.
MANUAL_LIST_DIR = Path("manual_downloads") / "bls"

_RECORD_REFRESHED = """
    INSERT INTO raw_bls.bls_list_refresh (
        list_name, refreshed_via, last_refreshed_at, refused_since,
        last_refusal, updated_at
    ) VALUES (%s, %s, COALESCE(%s, NOW()), NULL, NULL, NOW())
    ON CONFLICT (list_name) DO UPDATE SET
        refreshed_via = EXCLUDED.refreshed_via,
        last_refreshed_at = EXCLUDED.last_refreshed_at,
        refused_since = NULL,
        last_refusal = NULL,
        updated_at = NOW()
"""

#: A refusal keeps the first refusal's time, so ``refused_since`` measures
#: the whole stretch rather than the latest attempt.
_RECORD_REFUSED = """
    INSERT INTO raw_bls.bls_list_refresh (
        list_name, refused_since, last_refusal, updated_at
    ) VALUES (%s, NOW(), %s, NOW())
    ON CONFLICT (list_name) DO UPDATE SET
        refused_since = COALESCE(raw_bls.bls_list_refresh.refused_since, NOW()),
        last_refusal = EXCLUDED.last_refusal,
        updated_at = NOW()
"""


def record_list_refreshed(
    cursor: Any,
    list_name: str,
    *,
    via: str,
    refreshed_at: datetime | None = None,
) -> None:
    """The list was read and stored in full by this run.

    ``refreshed_at`` is when the list was obtained, for a manual download
    the file's modified time; by default, now.
    """
    cursor.execute(_RECORD_REFRESHED, (list_name, via, refreshed_at))


def record_list_refused(cursor: Any, list_name: str, error: BaseException) -> None:
    """The provider refused the list for now; the stored one was kept."""
    cursor.execute(_RECORD_REFUSED, (list_name, sanitize_error_message(error)))


def manual_list_dir() -> Path:
    """The folder the owner drops hand-downloaded BLS lists into."""
    configured = os.environ.get("BLS_MANUAL_LIST_DIR")
    if configured:
        return Path(configured)
    # src/data_ingestion_toolbox/bls/list_refresh.py -> repository root.
    return Path(__file__).resolve().parents[3] / MANUAL_LIST_DIR


@dataclass(frozen=True)
class ManualList:
    """A list the owner downloaded by hand, and when the file was saved."""

    list_name: str
    path: Path
    modified_at: datetime

    def read(self) -> bytes:
        return self.path.read_bytes()


def manual_list(list_name: str, *, directory: Path | None = None) -> ManualList | None:
    """The dropped file for a list, if the owner has dropped one."""
    path = (directory or manual_list_dir()) / list_name
    if not path.is_file():
        return None
    modified = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
    # A clock ahead of the database's must not make a file look newer
    # than a refresh it predates.
    return ManualList(list_name, path, min(modified, datetime.now(timezone.utc)))


def newer_manual_list(cursor: Any, list_name: str) -> ManualList | None:
    """A dropped file newer than the list's last refresh, or ``None``.

    A file already loaded is not loaded again on every run, and a file older
    than a download that succeeded since never replaces it.
    """
    dropped = manual_list(list_name)
    if dropped is None:
        return None
    cursor.execute(
        "SELECT last_refreshed_at FROM raw_bls.bls_list_refresh WHERE list_name = %s",
        (list_name,),
    )
    row = cursor.fetchone()
    last = row[0] if row else None
    if last is not None and dropped.modified_at <= last:
        return None
    return dropped
