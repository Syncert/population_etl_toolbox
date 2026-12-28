"""Covers: ETL-107 — two agencies on one seven-character code both load.

From 2017 the FBI's Return A file gives some small agencies the same seven
characters as a city police department (``NV0020100``: Las Vegas Metro and
the City of Las Vegas Department of Public Safety). Up to parser contract v1
the loader kept the file's last line per code, so the police department
vanished. These tests rebuild that case from two verbatim fixture lines:
Green Bay police and the University of Wisconsin-Green Bay police, the second
given Green Bay's code.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from data_ingestion_toolbox.fbi_ucr.registry import ORI_PATTERN
from data_ingestion_toolbox.fbi_ucr.return_a import identity, load
from data_ingestion_toolbox.fbi_ucr.return_a.layout import (
    iter_records,
    violent_total,
)
from data_ingestion_toolbox.quality.sources import fbi_return_a_state_gap

from tests.support.return_a_identity import green_bay_owners, v2_suffix

pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def reviewed_owners(monkeypatch):
    green_bay_owners(monkeypatch)


SAMPLE = (
    Path(__file__).resolve().parents[2]
    / "fixtures/fbi_ucr/return_a/reta-2023-sample.txt"
)
GREEN_BAY = "WI00502"
CAMPUS = "WI00507"


def _lines() -> dict[str, str]:
    lines = SAMPLE.read_text(encoding="latin-1").split("\n")
    return {line[3:10]: line.rstrip("\r") for line in lines if line.strip()}


def _shared(*order: str) -> list:
    """The named fixture lines in this order, the campus line on Green Bay's code."""
    lines = _lines()
    chosen = [
        lines[code].replace(CAMPUS, GREEN_BAY, 1) if code == CAMPUS else lines[code]
        for code in order
    ]
    return list(iter_records("\n".join(chosen)))


def test_both_lines_load_and_the_police_department_keeps_the_code() -> None:
    """Covers: ETL-107 — the line with residents keeps the code, the other is marked."""
    records = _shared(GREEN_BAY, CAMPUS)
    assert [record.ori7 for record in records] == [GREEN_BAY, GREEN_BAY]

    agencies = load._agencies(records)

    assert len(agencies) == 2
    by_name = {agency.agency_name: agency for agency in agencies}
    assert by_name["GREEN BAY"].ori == "WI0050200"
    assert by_name["GREEN BAY"].population == 105521
    marked = by_name["UNIV OF WI: GREEN BAY"].ori
    assert re.fullmatch(r"WI00502Z[0-9A-Z]", marked)
    assert ORI_PATTERN.fullmatch(marked)
    # Green Bay's own crimes are still Green Bay's.
    january = by_name["GREEN BAY"].months[0]
    assert violent_total(january.actual) == violent_total(
        next(r for r in _shared(GREEN_BAY)).months[0].actual
    )


def test_the_file_order_does_not_decide_which_agency_keeps_the_code() -> None:
    """Covers: ETL-107 — last-line-wins is gone: either order gives the same codes."""
    first = {a.agency_name: a.ori for a in load._agencies(_shared(GREEN_BAY, CAMPUS))}
    last = {a.agency_name: a.ori for a in load._agencies(_shared(CAMPUS, GREEN_BAY))}
    assert first == last


def test_a_marked_code_follows_the_agency_name_and_never_clashes() -> None:
    """Covers: ETL-107 — the same name gets the same code; a clash moves on."""
    campus = _shared(CAMPUS)[0]
    suffix = v2_suffix(campus)
    assert campus.ori7 + suffix == load._agencies([campus])[0].ori
    owners = identity.allocate(identity.seed(), occupied={campus.ori7 + suffix})
    moved = load._agencies([campus], owners)[0].ori_suffix
    assert moved != suffix and moved.startswith("Z")


def test_a_line_repeated_exactly_is_one_agency_not_two() -> None:
    """Covers: ETL-107 — an exact repeat counts once, and the later copy loads."""
    records = _shared(GREEN_BAY, GREEN_BAY)
    lines = load._distinct_lines(records)
    assert [record.line_number for record in lines.kept] == [2]
    assert [record.line_number for record in lines.repeats] == [1]
    assert [agency.ori for agency in load._agencies(records)] == ["WI0050200"]


def test_one_agency_with_two_sets_of_figures_stops_the_year() -> None:
    """Covers: ETL-107 — same code and name, other figures: the year stops for a person."""
    lines = _lines()
    green_bay = lines[GREEN_BAY]
    # One digit of January's first cleared-by-arrest count changed
    # (month block at 305, cleared card at 17 + 2 x 28 x 5 within it).
    position = 305 + 17 + 2 * 28 * 5 + 3
    digit = green_bay[position]
    other = (
        green_bay[:position]
        + ("1" if digit != "1" else "2")
        + green_bay[position + 1 :]
    )
    records = list(iter_records(green_bay + "\n" + other))
    assert records[0].line_sha256 != records[1].line_sha256
    assert records[0].months[0].cleared != records[1].months[0].cleared
    # Which of the two is right is for a person: the year stops, naming both.
    with pytest.raises(load.ReturnAConflictingLines, match=r"line 1 \(.*line 2 \("):
        load._distinct_lines(records)
    with pytest.raises(load.ReturnAConflictingLines, match="WI00502 'GREEN BAY'"):
        load._agencies(records)


def test_the_line_with_more_residents_keeps_the_code() -> None:
    """Covers: ETL-107 — keeper by residents; DQ-FBI-016 names a code whose keeper changes."""
    records = _shared(CAMPUS, GREEN_BAY)
    keeper = next(a for a in load._agencies(records) if a.ori.endswith("00"))
    assert keeper.agency_name == "GREEN BAY"
    assert keeper.population > 0


def test_the_parser_contract_changed_so_stored_years_are_read_again() -> None:
    """Covers: ETL-107, ETL-122 — a year read under v1 is not skipped as unchanged."""
    from datetime import UTC, datetime

    ledger = load._LedgerYear("a" * 64, "fbi-return-a-v1", datetime.now(UTC))
    assert load.PARSER_VERSION != "fbi-return-a-v1"
    assert not load.unchanged(ledger, "a" * 64, None)


@pytest.mark.parametrize(
    ("return_a", "cde", "result"),
    [
        (10_000, 10_000, None),
        (9_980, 10_000, None),  # within 25 offenses
        (9_850, 10_000, None),  # within 2 percent
        (9_700, 10_000, "warn"),  # 3 percent: Knoxville-sized
        (5_400, 13_000, "fail"),  # Las Vegas Metro missing from Nevada
        (10_400, 10_000, "warn"),  # too many is named as well
        (0, 20, "fail"),  # nothing against something, however small
        (0, 0, None),
    ],
)
def test_a_state_gap_is_named_by_its_size(
    return_a: int, cde: float, result: str | None
) -> None:
    """Covers: ETL-107, DQ-FBI-016 — a small gap passes, a mid one warns, a large one fails."""
    found = fbi_return_a_state_gap("return_a_violent_crime", "NV", 2023, return_a, cde)
    assert (found[0] if found else None) == result
    if found:
        assert found[1].startswith(
            f"return_a_violent_crime NV 2023: agencies sum to {return_a}"
        )
