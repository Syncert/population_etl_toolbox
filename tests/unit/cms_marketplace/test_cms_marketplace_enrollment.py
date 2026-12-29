"""Open enrollment files: layouts, withheld figures and the published totals.

Covers: ETL-144
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from data_ingestion_toolbox.cms_marketplace.measures import enrollment_measures_for
from data_ingestion_toolbox.cms_marketplace.registry import ENROLLMENT_COUNTY, get_file
from data_ingestion_toolbox.cms_marketplace.silver_cms_marketplace.enrollment import (
    ParsedEnrollment,
    parse_enrollment,
)
from tests.support.cms_marketplace import (
    DANE,
    ENROLLMENT_FIXTURES,
    MENOMINEE,
    NATION,
    WISCONSIN,
    enrollment_bytes,
    fixture_bytes,
)

pytestmark = pytest.mark.unit

COUNTY_2026 = get_file("2026:enrollment_county")
STATE_2026 = get_file("2026:enrollment_state")


def _row(state: str, place: str, people: str, **values: str) -> dict[str, object]:
    return {
        "State_Abrvtn": state,
        "Cnty_FIPS_Cd": place,
        "Pltfrm": place,
        "Cnsmr": people,
        "APTC_Cnsmr": "90",
        "Avg_Prm": "$1,200 ",
        "Avg_Prm_Aftr_APTC": "$300 ",
        "APTC_Cnsmr_Avg_APTC": "$1,000 ",
        "APTC_Cnsmr_Avg_Prm_Aftr_APTC": "$200 ",
    } | values


def _value(parsed: ParsedEnrollment, geo_id: str, metric_key: str):
    assert not parsed.rejected, parsed.quarantined
    return next(
        figure
        for figure in parsed.figures
        if figure.place.geo_id == geo_id and figure.metric_key == metric_key
    )


@pytest.mark.parametrize("key", ENROLLMENT_FIXTURES)
def test_every_layout_gives_every_measure_of_its_year(key: str) -> None:
    """Covers: ETL-144 — each place has one figure for each measure its year
    and level state, and no other."""
    item = get_file(key)
    parsed = parse_enrollment(item, fixture_bytes(key))
    assert not parsed.rejected, parsed.quarantined
    by_county = item.scope == ENROLLMENT_COUNTY
    expected = [
        measure.metric_key
        for measure in enrollment_measures_for(item.plan_year, by_county=by_county)
    ]
    assert [(figure.place.geo_id, figure.metric_key) for figure in parsed.figures] == [
        (place.geo_id, key) for place in parsed.places for key in expected
    ]
    if by_county:
        assert {place.geo_type for place in parsed.places} == {"county"}
    else:
        assert parsed.row_count == 51
        assert len(parsed.places) == 52


def test_figures_are_the_files_own_and_a_withheld_one_is_never_zero() -> None:
    """Covers: ETL-144"""
    county_2015 = parse_enrollment(
        get_file("2015:enrollment_county"), fixture_bytes("2015:enrollment_county")
    )
    assert _value(county_2015, DANE, "plan_selections").value == 14504
    withheld = _value(county_2015, MENOMINEE, "consumers_with_tax_credit")
    assert (withheld.value, withheld.missing_reason, withheld.value_source) == (
        None,
        "suppressed",
        "*",
    )
    state_2017 = parse_enrollment(
        get_file("2017:enrollment_state"), fixture_bytes("2017:enrollment_state")
    )
    premium = _value(state_2017, WISCONSIN, "average_premium")
    # Stored in the workbook as 514.16999999999996.
    assert (premium.value, premium.footnote) == (Decimal("514.17"), None)
    california = _value(state_2017, "state:06", "average_premium")
    assert (california.value, california.missing_reason) == (None, "not_reported")
    assert "state's own exchange" in (california.footnote or "")
    nation = _value(state_2017, NATION, "plan_selections")
    assert (nation.value, nation.footnote) == (Decimal(12216003), None)


def test_both_spellings_of_the_csv_county_column_are_read() -> None:
    """Covers: ETL-144 — 2020 writes Cnty_FIPS_Cd, later years County_FIPS_Cd."""
    parsed = parse_enrollment(
        COUNTY_2026,
        enrollment_bytes([_row("WI", "55025", "1,000"), _row("Total", "", "1,000")]),
    )
    assert _value(parsed, DANE, "average_premium").value == 1200


@pytest.mark.parametrize(
    ("rows", "code"),
    [
        ([_row("WI", "55025", "100"), _row("Total", "", "90")], "total_disagrees"),
        ([_row("WI", "55025", "100"), _row("Total", "", "110")], "total_disagrees"),
        ([_row("WI", "55025", "100")], "total_missing"),
        ([_row("WI", "17031", "100"), _row("Total", "", "100")], "rows_unreadable"),
        (
            [_row("WI", "55025", "50")] * 2 + [_row("Total", "", "100")],
            "rows_unreadable",
        ),
        (
            [_row("WI", "55025", "9", Avg_Prm="n/a"), _row("Total", "", "9")],
            "rows_unreadable",
        ),
        ([_row("Total", "", "0")], "no_rows"),
    ],
)
def test_a_file_that_does_not_add_up_or_read_is_refused(
    rows: list[dict[str, object]], code: str
) -> None:
    """Covers: ETL-144"""
    parsed = parse_enrollment(COUNTY_2026, enrollment_bytes(rows))
    assert parsed.rejected and not parsed.figures
    assert parsed.quarantined[0].error_code == code


def test_withheld_and_unplaced_counts_explain_a_larger_county_total() -> None:
    """Covers: ETL-144 — "XX" counts people whose county CMS does not know."""
    withheld = parse_enrollment(
        COUNTY_2026,
        enrollment_bytes(
            [
                _row("WI", "55025", "100"),
                _row("WI", "55078", "*"),
                _row("Total", "", "107"),
            ]
        ),
    )
    assert _value(withheld, MENOMINEE, "plan_selections").value is None
    unknown = parse_enrollment(
        COUNTY_2026,
        enrollment_bytes(
            [
                _row("WI", "55025", "100"),
                _row("XX", "", "5"),
                _row("Total", "", "105"),
            ]
        ),
    )
    assert [place.geo_id for place in unknown.places] == [DANE]


def test_a_national_row_that_is_not_the_sum_of_the_states_refuses_the_file() -> None:
    """Covers: ETL-144 — the HealthCare.gov subtotal is not the nation."""
    rows = [
        _row("WI", "HC.gov", "100"),
        _row("CA", "SBE", "50"),
        _row("Total", "HC.gov", "100"),
        _row("Total", "All", "150"),
    ]
    parsed = parse_enrollment(STATE_2026, enrollment_bytes(rows))
    assert _value(parsed, NATION, "plan_selections").value == 150
    rows[-1] = _row("Total", "All", "151")
    refused = parse_enrollment(STATE_2026, enrollment_bytes(rows))
    assert refused.quarantined[0].error_code == "total_disagrees"
