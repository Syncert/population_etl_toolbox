"""Read FHWA's MV-1 series (DOT open data, dataset ``4dra-vxq7``) from its CSV.

The body must open with the registered header (``year, state, category,
type, vehicles``). Each row is one year, state, vehicle class and ownership.
The class and the ownership are read by their value, whichever of
``category`` and ``type`` holds them (the 2025 rows swap the two columns).
A row with no ownership is the class total (the series has no split before
2000). The count keeps the text the portal stores, decimals included; an
empty count is ``not_reported`` with no number, never zero. A 0 is kept as
written: the notes under the series say what a 0 before 2000 may mean.

Years in ``skip_years`` (those an MV-1 workbook covers) are counted and
skipped: the workbook, which also carries totals and FHWA's footnotes, is
the figure served for them.
"""

from __future__ import annotations

import csv
import io
from collections.abc import Collection
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from ..config import MV1_SERIES_LIMIT
from ..registry import (
    MV1_SERIES_CLASSES,
    MV1_SERIES_HEADER,
    MV1_SERIES_OWNERSHIP,
    MV1_SERIES_STATE_FIPS,
)


@dataclass(frozen=True)
class SeriesFigure:
    data_year: int
    area_name: str
    fips: str
    vehicle_class: str
    ownership: str
    source: str
    value: Decimal | None
    status: str  # valid | not_reported
    source_row_index: int  # the CSV line, the header being line 1


@dataclass(frozen=True)
class SetAside:
    source_row_index: int
    error_code: str
    error_summary: str


@dataclass(frozen=True)
class SeriesParse:
    figures: tuple[SeriesFigure, ...]
    quarantined: tuple[SetAside, ...]
    #: Rows of years a workbook covers, counted and not read.
    skipped_count: int
    row_count: int


def _whole(code: str, summary: str) -> SeriesParse:
    return SeriesParse((), (SetAside(0, code, summary),), 0, 0)


def _class_and_ownership(category: str, kind: str) -> tuple[str, str] | None:
    """(vehicle class, ownership) from the two columns, read by value."""
    values = [value for value in (category, kind) if value]
    classes = [MV1_SERIES_CLASSES[v] for v in values if v in MV1_SERIES_CLASSES]
    owners = [MV1_SERIES_OWNERSHIP[v] for v in values if v in MV1_SERIES_OWNERSHIP]
    if (
        len(classes) != 1
        or len(owners) > 1
        or len(classes) + len(owners) != len(values)
    ):
        return None
    return classes[0], owners[0] if owners else "total"


def parse_mv1_series(
    raw_bytes: bytes, *, skip_years: Collection[int] = ()
) -> SeriesParse:
    """Every row of the series, or the body set aside whole."""
    try:
        text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        return _whole("unregistered_layout", "the body is not UTF-8 text")
    reader = csv.reader(io.StringIO(text, newline=""))
    header = next(reader, None)
    if header is None or tuple(cell.strip() for cell in header) != MV1_SERIES_HEADER:
        return _whole(
            "unregistered_layout",
            "the header is not year, state, category, type, vehicles",
        )
    figures: list[SeriesFigure] = []
    quarantined: list[SetAside] = []
    seen: set[tuple[int, str, str, str]] = set()
    skipped = 0
    row_count = 0
    for line, cells in enumerate(reader, start=2):
        if not any(cell.strip() for cell in cells):
            continue
        row_count += 1
        if len(cells) != len(MV1_SERIES_HEADER):
            quarantined.append(
                SetAside(line, "unreadable_row", f"{len(cells)} cells, not 5")
            )
            continue
        year_text, state, category, kind, source = (cell.strip() for cell in cells)
        if not (year_text.isdigit() and 1900 <= int(year_text) <= 2100):
            quarantined.append(
                SetAside(line, "unreadable_year", f"{year_text!r} is not a year")
            )
            continue
        year = int(year_text)
        if year in skip_years:
            skipped += 1
            continue
        fips = MV1_SERIES_STATE_FIPS.get(state)
        if fips is None:
            quarantined.append(
                SetAside(
                    line, "unregistered_area", f"{state!r} is not a registered state"
                )
            )
            continue
        pair = _class_and_ownership(category, kind)
        if pair is None:
            quarantined.append(
                SetAside(
                    line,
                    "unregistered_vehicle_type",
                    f"category {category!r}, type {kind!r} is not a registered class",
                )
            )
            continue
        vehicle_class, ownership = pair
        key = (year, state, vehicle_class, ownership)
        if key in seen:
            quarantined.append(
                SetAside(
                    line, "repeated_figure", f"{year} {state} {category} {kind} repeats"
                )
            )
            continue
        if source == "":
            value, status = None, "not_reported"
        else:
            try:
                value = Decimal(source.replace(",", ""))
            except InvalidOperation:
                value = None
            if value is None or value < 0 or not value.is_finite():
                quarantined.append(
                    SetAside(line, "unreadable_value", f"{source!r} is not a count")
                )
                continue
            status = "valid"
        seen.add(key)
        figures.append(
            SeriesFigure(
                year, state, fips, vehicle_class, ownership, source, value, status, line
            )
        )
    if row_count >= MV1_SERIES_LIMIT:
        return _whole(
            "possibly_truncated",
            f"{row_count} rows reach the request limit of {MV1_SERIES_LIMIT}",
        )
    if row_count == 0:
        return _whole("unregistered_layout", "no rows under the header")
    return SeriesParse(tuple(figures), tuple(quarantined), skipped, row_count)
