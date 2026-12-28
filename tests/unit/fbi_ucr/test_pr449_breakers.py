"""PR 449, ETL-107. Offline probes for Return A and ADR-0012.

The low-report functions live only in gold_fbi.sql. These Python mirrors
operate on a single release of staged facts and a single served county row.
They do not execute PostgreSQL. Reported months are numbered from 1.
"""

from __future__ import annotations

import csv
from collections import defaultdict
from dataclasses import replace
from pathlib import Path
from statistics import median
from typing import NamedTuple
from unittest.mock import Mock
from uuid import UUID

import pytest

from data_ingestion_toolbox.fbi_ucr.return_a import layout, load

pytestmark = pytest.mark.unit
FIXTURES = Path(__file__).resolve().parents[2] / "fixtures/fbi_ucr/return_a"


class Usual(NamedTuple):
    offenses: float
    references: int
    judged: bool
    flagged: tuple[int, ...]


def judge(history: dict[int, dict[int, int]]) -> dict[int, Usual]:
    """judge_return_a_low_months for one full ORI. Omit missing months."""
    result = {}
    for year, own in history.items():
        if not own:
            continue
        reference = [
            value
            for other, months in history.items()
            if 1 <= abs(other - year) <= 3
            for value in months.values()
        ]
        judged = len(reference) >= 6
        usual = median(reference if judged else own.values())
        # Integer counts give integral or half-integral medians.
        low = tuple(
            sorted(
                m
                for m, value in own.items()
                if judged and usual >= 20 and 10 * value <= usual
            )
        )
        result[year] = Usual(usual, len(reference), judged, low)
    return result


def county_low(
    contributors: dict[str, Usual], month: int, *, rate: float | None = 1
) -> tuple[str, ...]:
    """refresh_county_low_reports on the served total's contributing ORIs."""
    if rate is None:
        return ()
    low = sorted(ori for ori, u in contributors.items() if month in u.flagged)
    total = sum(u.offenses for u in contributors.values())
    weight = sum(contributors[ori].offenses for ori in low)
    return tuple(low) if total > 0 and 10 * weight >= total else ()


def _months(*values: int) -> dict[int, int]:
    return dict(enumerate(values, 1))


@pytest.mark.parametrize(("year", "direction"), [(2015, 1), (2025, -1)])
def test_start_stop_six_references_at_three_years_and_both_cutoffs(year, direction):
    # The fourth year of zeros must not change the continuous median of 20.
    """Covers: ETL-107 — start stop six references at three years and both cutoffs (Codex, PR 449 review)."""
    history = {
        year: _months(2, 3, 0),
        year + direction: {},
        year + 3 * direction: _months(19, 19, 19, 21, 21, 21),
        year + 4 * direction: _months(*([0] * 12)),
    }
    assert judge(history)[year] == Usual(20, 6, True, (1, 3))
    history[year + 3 * direction].pop(6)
    assert judge(history)[year] == Usual(2, 5, False, ())


@pytest.mark.parametrize("reference", [0, 19])
def test_small_median_is_never_flagged_but_sql_uses_it_for_the_county(reference):
    # Judged on six reference months even under 20: never flagged itself,
    # but its reference median counts towards the county (ADR-0012, as amended).
    """Covers: ETL-107 — small median is never flagged but sql uses it for the county (Codex, PR 449 review)."""
    small = judge({2021: _months(*([reference] * 6)), 2022: _months(0, 220, 220)})
    assert small[2022] == Usual(reference, 6, True, ())
    low = judge({2021: _months(*([20] * 6)), 2022: _months(2)})[2022]
    assert county_low({"A": low, "B": small[2022]}, 1) == ("A",)
    own = small[2022]._replace(offenses=220, judged=False)
    assert county_low({"A": low, "B": own}, 1) == ()


def test_exact_tenth_of_county_uses_joint_usual_and_the_new_agencys_own_median():
    """Covers: ETL-107 — exact tenth of county uses joint usual and the new agencys own median (Codex, PR 449 review)."""
    low = judge({2021: _months(*([20] * 6)), 2022: _months(2, 20)})[2022]
    new = judge({2022: _months(350, 370)})[2022]
    assert new == Usual(360, 0, False, ())
    group = {"Z": low, "A": low, "B": new}
    assert county_low(group, 1, rate=0) == ("A", "Z")
    assert county_low(group, 1, rate=None) == ()
    assert county_low(group, 2) == ()
    group["B"] = new._replace(offenses=360.5)
    assert county_low(group, 1) == ()


def test_sustained_collapse_can_hide_itself_and_one_reread_flips_a_neighbor():
    # Only the target year is excluded. A second bad year can become
    # the majority of the reference pool for a short-lived agency.
    """Covers: ETL-107 — sustained collapse can hide itself and one reread flips a neighbor (Codex, PR 449 review)."""
    history = {
        2021: _months(*([100] * 11)),
        2022: _months(*([1] * 12)),
        2023: _months(*([1] * 12)),
    }
    assert judge(history)[2022] == Usual(1, 23, True, ())
    history[2023] = _months(*([100] * 12))
    assert judge(history)[2022] == Usual(100, 23, True, tuple(range(1, 13)))


@pytest.fixture
def sample():
    text = (FIXTURES / "reta-2023-sample.txt").read_text(encoding="latin-1")
    return next(r for r in layout.iter_records(text) if r.ori7 == "WI00502")


def _reported(records):
    _, observations = load._fact_rows(
        records,
        {r.ori: (None, "agency_only") for r in records},
        year=records[0].data_year,
        release_key="2026-12-01",
        run_id=UUID(int=1),
        capture_id=UUID(int=2),
    )
    grouped = defaultdict(lambda: defaultdict(int))
    for row in observations:
        if row[3].endswith(":offense:absolute_total") and row[16] == "reported":
            grouped[row[5]][row[9].month] += row[15]
    return grouped


@pytest.mark.parametrize("header", [0, 12])
def test_card_not_header_or_clearance_controls_reference_and_target(sample, header):
    """Covers: ETL-107 — card not header or clearance controls reference and target (Codex, PR 449 review)."""
    blank = (0,) * layout.FIELDS_PER_CARD
    card = replace(
        sample.months[0],
        actual_card_type="5",
        included_in=None,
        actual=(4,) + (0,) * 15 + (6,) + (0,) * 11,
    )
    cards = (
        card,
        replace(card, month=2, actual_card_type="2", actual=blank),
        replace(card, month=3, actual_card_type="4", cleared_card_type="5"),
        replace(card, month=4, included_in=5),
        replace(card, month=5, actual_card_type="0"),
    )
    agency = replace(sample, months_reported=header, months=cards, covered_by=None)
    reported = _reported([agency])
    assert reported == {agency.ori: {1: 10, 2: 0}}
    assert _reported([replace(agency, covered_by="WI00500")]) == {}
    history = {2022: _months(*([100] * 6)), 2023: reported[agency.ori]}
    assert judge(history)[2023].flagged == (1, 2)


def test_shared_code_does_not_lend_history_when_a_sibling_starts_or_stops(sample):
    """Covers: ETL-107 — shared code does not lend history when a sibling starts or stops (Codex, PR 449 review)."""
    first = replace(sample, ori7="AL04701", agency_name="HUNTSVILLE", data_year=2020)
    next_year = replace(first, agency_name="OAKWOOD UNIVERSITY", data_year=2021)
    (old,) = load._agencies([first])
    (new,) = load._agencies([next_year])
    assert (old.ori, new.ori) == ("AL0470100", "AL04701ZJ")
    years = {old.ori: {2020: _months(*([200] * 12))}, new.ori: {2021: _months(0)}}
    assert judge(years[new.ori])[2021] == Usual(0, 0, False, ())
    # A merger retaining the very same nine characters inherits history.
    assert judge({**years[old.ori], **years[new.ori]})[2021].flagged == (1,)


def test_federal_drop_and_totals_use_fs_while_links_keep_the_ori_state(sample):
    """Covers: ETL-107 — federal drop and totals use fs while links keep the ori state (Codex, PR 449 review)."""
    fed = replace(sample, numeric_state="98", ori7="DC99999", covered_by=None)
    drop = replace(
        fed, months_reported=0, can_discard=True, line_number=999, line_sha256="0" * 64
    )
    cursor = Mock()
    cursor.fetchall.return_value = []
    lines = load._distinct_lines([fed, drop])
    load._write_dropped_lines(cursor, UUID(int=2), lines.dropped)
    (row,) = cursor.executemany.call_args.args[1]
    assert row[1:5] == ("fbi-return-a-v4-owners-3", 999, 2023, "FS")
    assert load.contract_state(fed) == "DC"
    totals = load._state_totals([fed, drop], [], [], repeats=[])
    for product in load.PRODUCTS:
        assert totals[product.product_id, "FS"].lines == 2


def test_real_fixture_has_the_claimed_alerts_and_all_five_controls_are_present():
    """Covers: ETL-107 — real fixture has the claimed alerts and all five controls are present (Codex, PR 449 review)."""
    histories = defaultdict(lambda: defaultdict(dict))
    with (FIXTURES / "low_report_months.csv").open(newline="") as handle:
        for row in csv.DictReader(handle):
            own = histories[row["ori"]][int(row["year"])]
            month = int(row["month"])
            assert month not in own
            own[month] = int(float(row["offenses"]))
    expected = {
        ("MD0020200", 2022): (1, 3, 4, 5, 6, 7, 8, 9, 10),
        ("MD0130000", 2022): (1, 2, 3, 5, 6, 9, 10, 11),
        ("NJ0160800", 2021): (6, 7, 8, 9, 10, 11, 12),
        ("GA0440200", 2017): (5, 8, 9, 11, 12),
    }
    for (ori, year), months in expected.items():
        assert judge(histories[ori])[year].flagged == months
    for ori, year, month in [
        ("NY0303000", 2020, 4),
        ("LA0100200", 2020, 9),
        ("LA0550100", 2021, 9),
        ("FL0360100", 2022, 10),
        ("HI0050000", 2023, 8),
        ("HI0050000", 2023, 9),  # the 0.70 month
    ]:
        assert month in histories[ori][year]
        usual = judge(histories[ori])[year]
        assert usual.judged and usual.offenses >= 20 and month not in usual.flagged


@pytest.mark.parametrize("federal_last", [True, False])
def test_state_totals_separate_knoxville_and_tva_even_on_one_prefix(
    sample, federal_last
):
    """Covers: ETL-107 — The two TN04701 owners in agency_codes.csv have different numeric states."""
    card = replace(
        sample.months[0],
        actual_card_type="5",
        included_in=None,
        actual=(100,) + (0,) * 27,
    )
    city = replace(
        sample,
        ori7="TN04701",
        agency_name="KNOXVILLE",
        numeric_state="41",
        covered_by=None,
        line_number=1 if federal_last else 2,
        months=(card,),
    )
    tva = replace(
        city,
        agency_name="Tennessee Valley Authori",
        numeric_state="98",
        line_number=2 if federal_last else 1,
        months=(replace(card, actual=(1,) + (0,) * 27),),
    )
    records = sorted([city, tva], key=lambda r: r.line_number)
    agencies = load._agencies(records)
    assert [a.ori for a in agencies] == ["TN0470100", "TN04701ZB"]
    rows = load._fact_rows(
        agencies,
        {a.ori: (None, "agency_only") for a in agencies},
        year=2023,
        release_key="2026-12-01",
        run_id=UUID(int=1),
        capture_id=UUID(int=2),
    )
    totals = load._state_totals(records, *rows, repeats=[])
    assert {
        state: (total.lines, total.agencies, total.reported_offenses)
        for (product, state), total in totals.items()
        if product == "return_a_violent_crime"
    } == {"TN": (1, {"TN0470100"}, 100), "FS": (1, {"TN04701ZB"}, 1)}
