"""Read the rows of one CDC injury death dataset into figures.

Each row is one intent, place and period, and gives two figures: the death
count and the rate per 100,000 people. Nothing is computed; every number is
CDC's own, and its text is kept beside it.

How CDC marks what it does not state, and how each is kept:

* ``1-9`` in the county and state count: CDC withholds counts from one to
  nine. The count is ``missing`` with ``suppressed``, never zero.
* ``10-50`` (or another range) in the county count: CDC states only a range.
  The count is ``missing`` with ``range_only`` and the range kept as text.
* ``rate_m = 1`` in the county file: the rate came from CDC's Bayesian model
  (used where a county has 1 to 9 deaths). This warehouse does not show
  modeled figures, so the rate is ``missing`` with ``modeled`` and its text is
  ``rate_m=1``, not the model's number; the count of the same row is kept as
  published.
* ``-999`` in the rate: CDC calls it an unstable rate. ``missing`` with
  ``unstable``.

A ``0`` count is CDC's zero and is kept as zero. Drug overdose rows are in the
same files and were not asked for; they are counted and set aside.

A row whose intent, period, place code, count, rate or model flag is not as
registered, or a repeated row, refuses the whole dataset read, and the reason
is recorded.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any

from data_ingestion_toolbox.silver_ref.geography_contract import canonical_geo_id

from ..registry import INTENT_BY_CODE, SET_ASIDE_INTENTS, Dataset

SUPPRESSED = "suppressed"
RANGE_ONLY = "range_only"
MODELED = "modeled"
UNSTABLE = "unstable"
#: The text kept for a modeled rate in place of the model's number.
MODELED_SOURCE = "rate_m=1"

YEAR = "year"
MONTH = "month"
TRAILING_12_MONTHS = "trailing_12_months"

_YEAR = re.compile(r"^(19|20)[0-9]{2}$")
_COUNT = re.compile(r"^[0-9]+$")
_RANGE = re.compile(r"^([0-9]+)-([0-9]+)$")
_TTM = re.compile(
    r"^(January|February|March|April|May|June|July|August|September|October|"
    r"November|December), ([0-9]{4}) to (January|February|March|April|May|June|"
    r"July|August|September|October|November|December), ([0-9]{4})$"
)
_MONTHS = {
    name: number
    for number, name in enumerate(
        (
            "January",
            "February",
            "March",
            "April",
            "May",
            "June",
            "July",
            "August",
            "September",
            "October",
            "November",
            "December",
        ),
        start=1,
    )
}
_NATIONAL_TYPES = {"year": YEAR, "month": MONTH, "TTM": TRAILING_12_MONTHS}
_UNSTABLE_RATE = Decimal("-999")


@dataclass(frozen=True)
class Place:
    geo_id: str
    geo_type: str
    #: CDC's own code and name for the place.
    source_code: str
    name: str


@dataclass(frozen=True)
class Figure:
    metric_key: str
    place: Place
    period_type: str
    period_start: date
    period_end: date
    value: Decimal | None
    #: The text CDC published, unchanged.
    value_source: str
    value_status: str
    missing_reason: str | None
    data_as_of: date
    #: The trailing twelve months as CDC names them; ``None`` otherwise.
    period_label: str | None
    #: CDC's system row id.
    source_row_id: str

    @property
    def key(self) -> tuple[str, str, str, date, date]:
        return (
            self.metric_key,
            self.place.geo_id,
            self.period_type,
            self.period_start,
            self.period_end,
        )


@dataclass(frozen=True)
class Refusal:
    error_code: str
    error_summary: str


@dataclass
class ParsedDataset:
    figures: list[Figure] = field(default_factory=list)
    places: dict[str, Place] = field(default_factory=dict)
    rows_read: int = 0
    rows_set_aside: int = 0
    quarantined: Refusal | None = None

    @property
    def rejected(self) -> bool:
        return self.quarantined is not None


class _Refused(ValueError):
    def __init__(self, code: str, summary: str) -> None:
        super().__init__(summary)
        self.code = code
        self.summary = summary


def _month_end(year: int, month: int) -> date:
    if month == 12:
        return date(year, 12, 31)
    return date.fromordinal(date(year, month + 1, 1).toordinal() - 1)


def _day(value: Any, column: str) -> date:
    text = str(value or "")
    try:
        return date.fromisoformat(text[:10])
    except ValueError as exc:
        raise _Refused("unreadable_date", f"{column} {text!r} is not a date") from exc


def _trailing(label: Any) -> tuple[date, date, str]:
    match = _TTM.fullmatch(str(label or "").strip())
    if match is None:
        raise _Refused(
            "unreadable_period", f"trailing twelve months {label!r} is not a range"
        )
    first, first_year, last, last_year = match.groups()
    start = date(int(first_year), _MONTHS[first], 1)
    end = _month_end(int(last_year), _MONTHS[last])
    months = (end.year - start.year) * 12 + end.month - start.month + 1
    if months != 12:
        raise _Refused(
            "unreadable_period", f"trailing twelve months {label!r} spans {months}"
        )
    return start, end, str(label).strip()


def _period(
    dataset: Dataset, row: dict[str, Any]
) -> tuple[str, date, date, str | None]:
    period = str(row.get("period") or "")
    if dataset.level == "nation":
        kind = _NATIONAL_TYPES.get(str(row.get("type") or ""))
        if kind is None:
            raise _Refused("unexpected_period", f"type {row.get('type')!r}")
        start = _day(period, "period")
        if kind == TRAILING_12_MONTHS:
            ttm_start, ttm_end, label = _trailing(row.get("ttm_date_range"))
            # CDC dates the national row by the last month of the window.
            if (start.year, start.month) != (ttm_end.year, ttm_end.month):
                raise _Refused(
                    "unexpected_period",
                    f"period {period!r} is not the last month of {label!r}",
                )
            return kind, ttm_start, ttm_end, label
        if start.day != 1 or (kind == YEAR and start.month != 1):
            raise _Refused("unexpected_period", f"{kind} starting {period!r}")
        if kind == YEAR:
            return kind, start, date(start.year, 12, 31), None
        return kind, start, _month_end(start.year, start.month), None
    if period == "TTM":
        ttm_start, ttm_end, label = _trailing(row.get("ttm_date_range"))
        return TRAILING_12_MONTHS, ttm_start, ttm_end, label
    if _YEAR.fullmatch(period):
        return YEAR, date(int(period), 1, 1), date(int(period), 12, 31), None
    raise _Refused("unexpected_period", f"period {period!r}")


def _place(dataset: Dataset, row: dict[str, Any]) -> Place:
    code = str(row.get("geoid") or "")
    if dataset.level == "nation":
        if code != "USA":
            raise _Refused("unexpected_place", f"national geoid {code!r}")
        return Place(canonical_geo_id("nation"), "nation", code, "United States")
    name = str(row.get("name") or "").strip()
    if dataset.level == "state":
        if not re.fullmatch(r"[0-9]{2}", code):
            raise _Refused("unexpected_place", f"state geoid {code!r}")
        return Place(canonical_geo_id("state", state_fips=code), "state", code, name)
    if not re.fullmatch(r"[0-9]{5}", code) or str(row.get("st_geoid")) != code[:2]:
        raise _Refused("unexpected_place", f"county geoid {code!r}")
    return Place(
        canonical_geo_id("county", state_fips=code[:2], county_fips=code[2:]),
        "county",
        code,
        name,
    )


def _count(text: str) -> tuple[Decimal | None, str, str | None]:
    if _COUNT.fullmatch(text):
        return Decimal(text), "valid", None
    if text == "1-9":
        return None, "missing", SUPPRESSED
    match = _RANGE.fullmatch(text)
    if match and int(match.group(1)) < int(match.group(2)):
        return None, "missing", RANGE_ONLY
    raise _Refused("unreadable_count", f"count {text!r}")


def _rate(text: str, modeled: bool) -> tuple[Decimal | None, str, str | None]:
    try:
        number = Decimal(text)
    except InvalidOperation as exc:
        raise _Refused("unreadable_rate", f"rate {text!r}") from exc
    if number == _UNSTABLE_RATE:
        return None, "missing", UNSTABLE
    if number < 0 or not number.is_finite():
        raise _Refused("unreadable_rate", f"rate {text!r}")
    if modeled:
        return None, "missing", MODELED
    # Socrata writes 9.3 as 9.300000000000001; CDC's rates have one decimal.
    return number.quantize(Decimal("0.1")), "valid", None


def _modeled(dataset: Dataset, row: dict[str, Any]) -> bool:
    if not dataset.has_model_flag:
        return False
    flag = str(row.get("rate_m") or "")
    try:
        number = Decimal(flag)
    except InvalidOperation as exc:
        raise _Refused("unreadable_model_flag", f"rate_m {flag!r}") from exc
    if number not in (Decimal(0), Decimal(1)):
        raise _Refused("unreadable_model_flag", f"rate_m {flag!r}")
    return number == 1


def parse_rows(dataset: Dataset, rows: list[dict[str, Any]]) -> ParsedDataset:
    """Every figure of a dataset's rows, or the reason the read is refused."""
    parsed = ParsedDataset(rows_read=len(rows))
    seen: set[tuple[str, str, str]] = set()
    row_ids: set[str] = set()
    try:
        for row in rows:
            row_id = str(row.get(":id") or "")
            if not row_id or row_id in row_ids:
                raise _Refused("repeated_row", f"row id {row_id!r}")
            row_ids.add(row_id)
            code = str(row.get("intent") or "")
            if code in SET_ASIDE_INTENTS:
                parsed.rows_set_aside += 1
                continue
            intent = INTENT_BY_CODE.get(code)
            if intent is None:
                raise _Refused("unexpected_intent", f"intent {code!r}")
            place = _place(dataset, row)
            kind, start, end, label = _period(dataset, row)
            identity = (code, place.geo_id, f"{kind}:{start}:{end}")
            if identity in seen:
                raise _Refused(
                    "repeated_row", f"{code} {place.source_code} {kind} {start}"
                )
            seen.add(identity)
            as_of = _day(row.get("data_as_of"), "data_as_of")
            count_text = str(row.get(dataset.count_column) or "").strip()
            rate_text = str(row.get("rate") or "").strip()
            parsed.places.setdefault(place.geo_id, place)
            rate = _rate(rate_text, _modeled(dataset, row))
            # A modeled rate's number is not carried, not even as text: only
            # CDC's flag that says it was modeled (the capture keeps the row).
            rate_source = MODELED_SOURCE if rate[2] == MODELED else rate_text
            for metric_key, (value, status, reason), text in (
                (intent.count_key, _count(count_text), count_text),
                (intent.rate_key, rate, rate_source),
            ):
                parsed.figures.append(
                    Figure(
                        metric_key,
                        place,
                        kind,
                        start,
                        end,
                        value,
                        text,
                        status,
                        reason,
                        as_of,
                        label,
                        row_id,
                    )
                )
    except _Refused as refusal:
        return ParsedDataset(
            rows_read=len(rows),
            quarantined=Refusal(refusal.code, refusal.summary[:500]),
        )
    return parsed
