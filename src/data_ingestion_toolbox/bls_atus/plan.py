"""The ATUS requests one scheduled run makes (see ``utility.backfill``).

The period is a 20-year window and its slices are the batches of series the
registry lists for it, each named by its batch number and the digest of its
series. A run reads the newest window -- BLS adds a year each summer and
revises the year before -- and every window a batch of which has never been
published, so a fresh warehouse reads every window on its first run and later
runs read one. A batch whose series change counts as never published.

API cost: one request per batch and window. With S registered series that is
ceil(S / 50) requests for a scheduled run and twice that for a first load.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from data_ingestion_toolbox.bls_atus.registry import (
    registered_windows,
    requests_for_window,
)
from data_ingestion_toolbox.utility.backfill import (
    answered_periods,
    fetch_answered_slices,
    plan_capture,
)

RECENT_WINDOWS = 1

ANSWERED_SLICES_SQL = """
    SELECT DISTINCT window_start,
           LPAD(batch_no::TEXT, 3, '0') || ':' || series_digest
    FROM control.bls_atus_request
    WHERE status = ANY(%s)
"""


def answered_windows(connection: Any) -> set[int]:
    """The windows every registered batch of which has been published."""
    rows = fetch_answered_slices(connection, ANSWERED_SLICES_SQL, ())
    return answered_periods(
        ((int(start), str(scope)) for start, scope in rows),
        lambda start: [item.scope for item in requests_for_window(start)],
    )


def windows_to_capture(
    conf: dict[str, Any] | None,
    answered: set[int] | frozenset[int] = frozenset(),
    *,
    today: date | None = None,
) -> list[int]:
    """The newest window and each window never answered in full."""
    windows = registered_windows(today)
    return list(
        plan_capture(
            windows,
            windows[-RECENT_WINDOWS:],
            answered,
            history=bool(conf and conf.get("history")),
        )
    )


def request_count(windows: list[int]) -> int:
    """API requests the planned windows cost (one per batch and window)."""
    return sum(len(requests_for_window(start)) for start in windows)
