"""A silver transform stores each value exactly as its revision parsed it.

Covers: ETL-142

The BLS and FRED silver transforms read their revisions' `NUMERIC` values as
Python `Decimal`s and passed them through a polars frame built row-wise. Polars
inferred the column's decimal scale from the first 100 rows only and rounded
every later value to it. CES lists whole-number employment levels before the
earnings series, so average hourly earnings of 32.75 were stored as 33; CPI's
three-decimal indexes were cut to one decimal; JOLTS and CPS rates and eight
FRED series lost their decimals the same way. The revisions held the exact
values throughout, which is what these tests hold the transforms to.
"""

from __future__ import annotations

import uuid
from datetime import date
from decimal import Decimal
from typing import Any

import polars as pl
import pytest

from data_ingestion_toolbox.bls.silver_bls import transform as bls_transform
from data_ingestion_toolbox.fred.silver_fred import transform as fred_transform

pytestmark = pytest.mark.unit

#: Enough whole-number rows ahead of the fractional ones to fill polars'
#: default inference window (100 rows) several times over.
LEADING_WHOLE_ROWS = 250

FRACTIONAL = (Decimal("32.75"), Decimal("32.60"), Decimal("4.1"), Decimal("315.605"))


def _bls_rows() -> list[tuple[Any, ...]]:
    capture = uuid.uuid4()
    rows: list[tuple[Any, ...]] = []
    # CES0000000001 (total nonfarm, thousands of jobs) sorts ahead of the
    # earnings series, as it does in the warehouse.
    for index in range(LEADING_WHOLE_ROWS):
        year = 1990 + index // 12
        period = f"M{index % 12 + 1:02d}"
        rows.append(
            (
                "CES0000000001",
                "ce",
                year,
                period,
                None,
                Decimal(109000 + index),
                capture,
                "valid",
                str(109000 + index),
                "01",
                "S",
                "All employees, thousands, total nonfarm",
            )
        )
    for index, value in enumerate(FRACTIONAL):
        rows.append(
            (
                "CES0500000008",
                "ce",
                2026,
                f"M{index + 1:02d}",
                None,
                value,
                capture,
                "valid",
                str(value),
                "08",
                "S",
                "Average hourly earnings of production and nonsupervisory employees",
            )
        )
    return rows


def test_bls_silver_frame_keeps_each_revision_value_exact(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-142 — a fractional BLS value after 100 whole rows is not rounded."""

    def time_dim(_hook: Any, start: date, end: date) -> pl.DataFrame:
        days = [
            date(year, month, 1)
            for year in range(start.year, end.year + 1)
            for month in range(1, 13)
        ]
        return pl.DataFrame(
            {"time_sk": list(range(1, len(days) + 1)), "date_key": days},
            schema={"time_sk": pl.Int64, "date_key": pl.Date},
        )

    def geo_dim(_hook: Any, geos: pl.DataFrame) -> pl.DataFrame:
        return geos.with_columns(pl.lit(1, dtype=pl.Int64).alias("geo_sk"))

    monkeypatch.setattr(bls_transform, "_load_time_dim", time_dim)
    monkeypatch.setattr(bls_transform, "_load_geo_dim_for_list", geo_dim)
    monkeypatch.setattr(
        bls_transform, "persist_exact_resolution_outcomes", lambda *a, **k: None
    )

    frame = bls_transform._transform_rows_to_silver_df(object(), _bls_rows())

    stored = {
        row["period"]: row["value"]
        for row in frame.iter_rows(named=True)
        if row["series_id"] == "CES0500000008"
    }
    assert stored == {f"M{i + 1:02d}": v for i, v in enumerate(FRACTIONAL)}
    # Exact, not merely equal: no scale was imposed on the value either.
    assert [str(stored[f"M{i + 1:02d}"]) for i in range(len(FRACTIONAL))] == [
        str(v) for v in FRACTIONAL
    ]


class _Cursor:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def __enter__(self) -> _Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, *_args: Any) -> None:
        return None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


class _Connection:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def __enter__(self) -> _Connection:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def cursor(self) -> _Cursor:
        return _Cursor(self._rows)

    def commit(self) -> None:
        return None


class _Hook:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def get_conn(self) -> _Connection:
        return _Connection(self._rows)


def _fred_rows() -> list[tuple[Any, ...]]:
    capture = uuid.uuid4()
    start = date(1990, 1, 1)
    rows: list[tuple[Any, ...]] = []

    def row(series: str, day: date, value: Decimal) -> tuple[Any, ...]:
        return (
            series,
            day,
            value,
            False,
            str(value),
            "valid",
            start,
            date(9999, 12, 31),
            capture,
            "macro",
            series,
            "Percent",
            "Monthly",
            "NSA",
        )

    for index in range(LEADING_WHOLE_ROWS):
        day = date(1990 + index // 12, index % 12 + 1, 1)
        rows.append(row("AAAWHOLE", day, Decimal(100 + index)))
    for index, value in enumerate(FRACTIONAL):
        rows.append(row("MORTGAGE30US", date(2026, index + 1, 1), value))
    return rows


def test_fred_silver_upsert_keeps_each_revision_value_exact(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-142 — a fractional FRED value after 100 whole rows is not rounded."""
    rows = _fred_rows()
    written: list[tuple[Any, ...]] = []

    def time_dim(_hook: Any, start: date, end: date) -> pl.DataFrame:
        days = [
            date(year, month, 1)
            for year in range(start.year, end.year + 1)
            for month in range(1, 13)
        ]
        return pl.DataFrame(
            {"time_sk": list(range(1, len(days) + 1)), "date_key": days},
            schema={"time_sk": pl.Int64, "date_key": pl.Date},
        )

    def capture_values(_cur: Any, _sql: str, records: list[Any], **_kw: Any) -> None:
        written.extend(records)

    monkeypatch.setattr(fred_transform, "_get_hook", lambda: _Hook(rows))
    monkeypatch.setattr(fred_transform, "_load_time_dim", time_dim)
    monkeypatch.setattr(fred_transform, "execute_values", capture_values)

    assert fred_transform.transform_fred_to_silver("macro") == len(rows)

    # The record's seventh field is `value` (see the INSERT column list).
    stored = {
        record[3]: record[6] for record in written if record[4] == "MORTGAGE30US"
    }
    assert [str(stored[date(2026, i + 1, 1)]) for i in range(len(FRACTIONAL))] == [
        str(v) for v in FRACTIONAL
    ]


def test_the_fixture_reproduces_the_inference_it_guards_against() -> None:
    """Covers: ETL-142 — without the override, polars rounds these exact rows."""
    frame = pl.DataFrame(
        [(value,) for value in [Decimal(1)] * LEADING_WHOLE_ROWS + list(FRACTIONAL)],
        orient="row",
        schema=["value"],
    )
    assert frame["value"].to_list()[LEADING_WHOLE_ROWS] != FRACTIONAL[0], (
        "polars no longer rounds past its inference window; the override in the "
        "BLS and FRED silver transforms may be unnecessary, not wrong"
    )
