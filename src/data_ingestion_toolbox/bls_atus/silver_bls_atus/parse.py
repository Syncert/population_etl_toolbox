"""Read one captured ATUS API answer into series and figures.

Every figure is BLS's published annual estimate (period ``A01``), as the
answer states it; nothing here is computed. ``-`` is BLS's mark for an
estimate it does not publish, with a footnote that says why: 2020, when
collection stopped for two months, and estimates that fail its publication
standard. Such a figure is ``missing`` with ``not_published`` and BLS's
footnote, never zero.

The catalog part of the answer names what each series measures (activity,
people, days, kind of estimate); it is kept beside the figures.

An answer that leaves out a series it was asked for, states a period that
is not annual, a year outside the window asked for, a year twice, or a value
that is neither a number nor ``-``, is refused whole and the reason recorded.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

NOT_PUBLISHED = "not_published"
_TAG = re.compile(r"<[^>]+>")


@dataclass(frozen=True)
class CatalogEntry:
    series_id: str
    series_title: str
    measure_data_type: str | None
    catalog: dict[str, Any]


@dataclass(frozen=True)
class Figure:
    series_id: str
    year: int
    value: Decimal | None
    value_source: str
    value_status: str
    missing_reason: str | None
    footnote: str | None


@dataclass(frozen=True)
class Refusal:
    error_code: str
    error_summary: str


@dataclass(frozen=True)
class ParsedAnswer:
    series: tuple[CatalogEntry, ...]
    figures: tuple[Figure, ...]
    quarantined: Refusal | None

    @property
    def rejected(self) -> bool:
        return self.quarantined is not None


class _Refused(ValueError):
    def __init__(self, code: str, summary: str) -> None:
        super().__init__(summary)
        self.code = code
        self.summary = summary


def _footnote(notes: Any) -> str | None:
    parts = []
    for note in notes or []:
        if not isinstance(note, dict) or not note:
            continue
        code = str(note.get("code") or "").strip()
        text = " ".join(_TAG.sub("", str(note.get("text") or "")).split())
        if code or text:
            parts.append(f"{code}: {text}" if code and text else code or text)
    return "; ".join(parts) or None


def _figure(series_id: str, row: dict[str, Any], start: int, end: int) -> Figure:
    period = row.get("period")
    if period != "A01":
        raise _Refused("not_annual", f"{series_id} states period {period!r}")
    try:
        year = int(row.get("year"))
    except (TypeError, ValueError) as exc:
        raise _Refused(
            "bad_year", f"{series_id} states year {row.get('year')!r}"
        ) from exc
    if not start <= year <= end:
        raise _Refused("year_outside_window", f"{series_id} states {year}")
    text = str(row.get("value", "")).strip()
    footnote = _footnote(row.get("footnotes"))
    if text == "-":
        return Figure(series_id, year, None, text, "missing", NOT_PUBLISHED, footnote)
    try:
        value = Decimal(text)
    except InvalidOperation as exc:
        raise _Refused("bad_value", f"{series_id} {year} states {text!r}") from exc
    if not value.is_finite():
        raise _Refused("bad_value", f"{series_id} {year} states {text!r}")
    return Figure(series_id, year, value, text, "valid", None, footnote)


def _read(
    raw_bytes: bytes, series_ids: tuple[str, ...], start: int, end: int
) -> tuple[tuple[CatalogEntry, ...], tuple[Figure, ...]]:
    try:
        document = json.loads(raw_bytes)
    except ValueError as exc:
        raise _Refused("not_json", "the answer is not JSON") from exc
    if not isinstance(document, dict) or document.get("status") != "REQUEST_SUCCEEDED":
        raise _Refused("request_not_succeeded", "the answer does not say it succeeded")
    entries = (document.get("Results") or {}).get("series")
    if not isinstance(entries, list):
        raise _Refused("no_series", "the answer lists no series")
    by_id: dict[str, dict[str, Any]] = {}
    for entry in entries:
        series_id = str(entry.get("seriesID") or "")
        if series_id not in series_ids:
            raise _Refused("series_not_asked_for", f"{series_id!r} was not asked for")
        if series_id in by_id:
            raise _Refused("series_repeated", f"{series_id} is stated twice")
        by_id[series_id] = entry
    missing = [item for item in series_ids if item not in by_id]
    if missing:
        raise _Refused(
            "series_left_out", f"{len(missing)} series left out, first {missing[0]}"
        )
    catalog: list[CatalogEntry] = []
    figures: list[Figure] = []
    for series_id in series_ids:
        entry = by_id[series_id]
        info = entry.get("catalog")
        if (
            not isinstance(info, dict)
            or not str(info.get("series_title") or "").strip()
        ):
            raise _Refused("no_catalog", f"{series_id} has no catalog title")
        catalog.append(
            CatalogEntry(
                series_id,
                str(info["series_title"]).strip(),
                (str(info.get("measure_data_type")).strip() or None)
                if info.get("measure_data_type") is not None
                else None,
                info,
            )
        )
        seen: set[int] = set()
        for row in entry.get("data") or []:
            figure = _figure(series_id, row, start, end)
            if figure.year in seen:
                raise _Refused(
                    "year_repeated", f"{series_id} states {figure.year} twice"
                )
            seen.add(figure.year)
            figures.append(figure)
    return tuple(catalog), tuple(figures)


def parse_answer(
    raw_bytes: bytes, *, series_ids: tuple[str, ...], window_start: int, window_end: int
) -> ParsedAnswer:
    """Every series and figure of one answer, or the reason it is refused."""
    try:
        catalog, figures = _read(raw_bytes, series_ids, window_start, window_end)
    except _Refused as refused:
        return ParsedAnswer((), (), Refusal(refused.code, refused.summary))
    return ParsedAnswer(catalog, figures, None)
