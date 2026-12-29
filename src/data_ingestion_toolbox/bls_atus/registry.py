"""The registered ATUS series and the API requests that read them.

``series.py`` lists the series chosen from BLS's own series list
(``tu.series``), each with the title BLS gave it there. The API answers at
most 50 series and 20 years per request, so the series are read in batches of
50, sorted by id, over 20-year windows from 2003: 2003-2022, 2023-2042. A
request is named by its window's first year and its batch number; its digest
names the series it asks for, so a change to the list plans that batch again.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import date
from typing import ClassVar

from .config import API_CONTRACT_VERSION, API_URL, BATCH_SIZE, FIRST_YEAR, WINDOW_YEARS
from .series import SERIES, Series

SERIES_BY_ID: dict[str, Series] = {item.series_id: item for item in SERIES}
if len(SERIES_BY_ID) != len(SERIES):
    raise ValueError("a series is registered twice")


@dataclass(frozen=True)
class SeriesRequest:
    """One API request: up to 50 series over one window of years."""

    window_start: int
    batch_no: int
    series_ids: tuple[str, ...]

    parser_contract: ClassVar[str] = API_CONTRACT_VERSION
    media_type: ClassVar[str] = "application/json"
    url: ClassVar[str] = API_URL

    @property
    def window_end(self) -> int:
        return self.window_start + WINDOW_YEARS - 1

    @property
    def key(self) -> str:
        return f"{self.window_start}:{self.batch_no:03d}"

    @property
    def series_digest(self) -> str:
        return hashlib.sha256("|".join(self.series_ids).encode()).hexdigest()[:16]

    @property
    def scope(self) -> str:
        """The slice a window's answer is complete for: batch and series."""
        return f"{self.batch_no:03d}:{self.series_digest}"

    def parameters(self) -> dict[str, str]:
        """What the capture records of the request; never the key."""
        return {
            "window_start": str(self.window_start),
            "window_end": str(self.window_end),
            "batch_no": str(self.batch_no),
            "series_digest": self.series_digest,
            "series_count": str(len(self.series_ids)),
        }


def registered_windows(today: date | None = None) -> tuple[int, ...]:
    """The first year of every window up to this year."""
    this_year = (today or date.today()).year
    return tuple(range(FIRST_YEAR, this_year + 1, WINDOW_YEARS))


def batches() -> tuple[tuple[str, ...], ...]:
    ids = sorted(SERIES_BY_ID)
    return tuple(tuple(ids[i : i + BATCH_SIZE]) for i in range(0, len(ids), BATCH_SIZE))


def requests_for_window(window_start: int) -> tuple[SeriesRequest, ...]:
    return tuple(
        SeriesRequest(window_start, number, ids)
        for number, ids in enumerate(batches(), start=1)
    )


def get_request(window_start: int, batch_no: int) -> SeriesRequest:
    for item in requests_for_window(window_start):
        if item.batch_no == batch_no:
            return item
    raise ValueError(f"unregistered ATUS request: {window_start}:{batch_no:03d}")
