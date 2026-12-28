"""Months an agency reported far fewer crimes than usual (ETL-107, ADR-0012
amendment, 2026-12-28).

``low_report_months.csv`` holds the reported months (violent plus property
offenses) of nine agencies as the FBI's 2015-2025 Return A files give them:
Anne Arundel County PD and Harford County (Maryland, 2022), Paterson (New
Jersey, 2021), DeKalb County PD (Georgia, 2017), the NYPD (April 2020),
Lake Charles and Houma (Louisiana hurricanes), Fort Myers (Hurricane Ian)
and Maui (the 2023 fire). The rule is run on those months as they are.
"""

from __future__ import annotations

import csv
from collections.abc import Iterator
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from psycopg2.extensions import connection

pytestmark = [pytest.mark.integration, pytest.mark.database]

MONTHS = (
    Path(__file__).resolve().parents[2]
    / "fixtures"
    / "fbi_ucr"
    / "return_a"
    / "low_report_months.csv"
)
#: Every reported month of the agencies behind three county months whose
#: flag turns on how an agency with a usual month under 20 counts (PR 449
#: review): Lake County, Ohio, July 2017; Prince George's, Maryland,
#: September 2022; Benton County, Oregon, April 2022.
COUNTY_MONTHS = MONTHS.with_name("low_report_county_months.csv")
RELEASE = "test-low-report"
PRODUCT = "return_a_violent_crime"
ANNE_ARUNDEL = "MD0020200"
HARFORD = "MD0130000"
PATERSON = "NJ0160800"
DEKALB = "GA0440200"
#: An agency seen in one year only: nothing to judge it against.
NEW_AGENCY = "XX0000100"


def _judge(cursor, extra: tuple[tuple[str, int, int, int], ...] = ()) -> None:
    cursor.execute(
        "CREATE TEMP TABLE low_month_total (ori TEXT, period TEXT,"
        " period_start DATE, data_year INTEGER, offenses NUMERIC) ON COMMIT DROP"
    )
    rows = []
    for path in (MONTHS, COUNTY_MONTHS):
        with path.open(newline="") as handle:
            rows.extend(
                (
                    row["ori"],
                    int(row["year"]),
                    int(row["month"]),
                    int(float(row["offenses"])),
                )
                for row in csv.DictReader(handle)
            )
    for ori, year, month, offenses in (*rows, *extra):
        cursor.execute(
            "INSERT INTO low_month_total VALUES (%s, %s, %s, %s, %s)",
            (ori, f"{month:02d}-{year}", date(year, month, 1), year, offenses),
        )
    cursor.execute("SELECT gold_fbi.judge_return_a_low_months(%s)", (RELEASE,))


def _flagged(cursor, ori: str, year: int) -> list[int]:
    cursor.execute(
        "SELECT EXTRACT(MONTH FROM period_start)::INTEGER"
        " FROM gold_fbi.return_a_low_report_month"
        " WHERE release_key = %s AND ori = %s"
        " AND EXTRACT(YEAR FROM period_start) = %s ORDER BY 1",
        (RELEASE, ori, year),
    )
    return [month for (month,) in cursor.fetchall()]


@pytest.fixture
def judged(postgres_connection: connection) -> Iterator[connection]:
    with postgres_connection.cursor() as cursor:
        _judge(
            cursor,
            tuple(
                (NEW_AGENCY, 2024, month, 0 if month == 6 else 400)
                for month in range(1, 13)
            ),
        )
    yield postgres_connection


def test_the_near_empty_months_of_the_named_agencies_are_flagged(
    judged: connection,
) -> None:
    """Covers: ETL-107 — a reported month at a tenth or less of the agency's
    usual month is flagged; Anne Arundel's February (688) is not."""
    with judged.cursor() as cursor:
        assert _flagged(cursor, ANNE_ARUNDEL, 2022) == [1, 3, 4, 5, 6, 7, 8, 9, 10]
        assert _flagged(cursor, PATERSON, 2021) == [6, 7, 8, 9, 10, 11, 12]
        assert _flagged(cursor, DEKALB, 2017) == [5, 8, 9, 11, 12]


def test_harfords_misses_are_recorded_not_tuned_away(judged: connection) -> None:
    """Covers: ETL-107 — Harford County 2022 has three thin months just above
    a tenth of its usual (April 19, July 17, August 25 offenses, about 0.11
    to 0.17 of usual); the rule leaves them unflagged, and this test says so
    rather than moving the threshold. December (175) is a normal month."""
    with judged.cursor() as cursor:
        assert _flagged(cursor, HARFORD, 2022) == [1, 2, 3, 5, 6, 9, 10, 11]
        cursor.execute(
            "SELECT usual_offenses FROM gold_fbi.return_a_agency_usual"
            " WHERE release_key = %s AND ori = %s AND data_year = 2022",
            (RELEASE, HARFORD),
        )
        (usual,) = cursor.fetchone()
        cursor.execute(
            "SELECT period, offenses / %s FROM low_month_total"
            " WHERE ori = %s AND period IN ('04-2022', '07-2022', '08-2022', '12-2022')"
            " ORDER BY period_start",
            (usual, HARFORD),
        )
        share = dict(cursor.fetchall())
    missed = [share["04-2022"], share["07-2022"], share["08-2022"]]
    assert all(Decimal("0.1") < part < Decimal("0.2") for part in missed)
    assert share["12-2022"] > Decimal("0.9")


@pytest.mark.parametrize(
    ("ori", "year", "month"),
    [
        ("NY0303000", 2020, 4),  # NYPD, the first Covid month
        ("LA0100200", 2020, 9),  # Lake Charles, Hurricane Laura
        ("LA0550100", 2021, 9),  # Houma, Hurricane Ida
        ("FL0360100", 2022, 10),  # Fort Myers, Hurricane Ian
        ("HI0050000", 2023, 9),  # Maui after the Lahaina fire (0.70 of usual)
    ],
)
def test_a_real_fall_in_crime_is_not_flagged(
    judged: connection, ori: str, year: int, month: int
) -> None:
    """Covers: ETL-107 — falls that happened stay unflagged."""
    with judged.cursor() as cursor:
        assert month not in _flagged(cursor, ori, year)


def test_the_ends_of_the_loaded_years_are_judged_from_one_side(
    judged: connection,
) -> None:
    """Covers: ETL-107 — 2015 is judged against 2016-2018 and 2025 against
    2022-2024, so each needs six reported months on one side only."""
    with judged.cursor() as cursor:
        cursor.execute(
            "SELECT data_year, reference_months, judged"
            " FROM gold_fbi.return_a_agency_usual"
            " WHERE release_key = %s AND ori = %s AND data_year IN (2015, 2025)"
            " ORDER BY 1",
            (RELEASE, ANNE_ARUNDEL),
        )
        assert cursor.fetchall() == [(2015, 36, True), (2025, 36, True)]


def test_an_agency_with_too_few_months_is_not_judged(judged: connection) -> None:
    """Covers: ETL-107 — with fewer than six reported months in the years
    around, a month is never flagged, even a zero; its own year's median
    stands in for the county's usual total."""
    with judged.cursor() as cursor:
        assert _flagged(cursor, NEW_AGENCY, 2024) == []
        cursor.execute(
            "SELECT usual_offenses, reference_months, judged"
            " FROM gold_fbi.return_a_agency_usual"
            " WHERE release_key = %s AND ori = %s",
            (RELEASE, NEW_AGENCY),
        )
        assert cursor.fetchall() == [(Decimal("400"), 0, False)]


def _rate_row(
    cursor, geo_id: str, period: str, oris: list[str], product: str = PRODUCT
) -> None:
    month, year = (int(part) for part in period.split("-"))
    cursor.execute(
        """
        INSERT INTO gold_fbi.county_agency_rate_month (
            product_id, release_key, measure_id, geo_id, period, period_start,
            period_end, rate, offenses, contributing_oris,
            excluded_multi_county_oris, non_reporting_oris,
            unknown_population_oris, not_loaded_oris
        ) VALUES (%s, %s, 'V:offense:absolute_total', %s, %s, %s, %s, 1, 1, %s,
                  '{}', '{}', '{}', '{}')
        """,
        (
            product,
            RELEASE,
            geo_id,
            period,
            date(year, month, 1),
            date(year, month, 28),
            oris,
        ),
    )


def test_a_county_month_is_flagged_when_its_thin_agencies_weigh_a_tenth(
    judged: connection,
) -> None:
    """Covers: ETL-107 — Anne Arundel County's March 2022 rate leans on the
    county police (flagged); February is not; a county where a flagged
    agency is under a tenth of the usual offenses is not flagged. The rate
    itself is never changed."""
    anne_arundel = "state:24|county:003"
    diluted = "state:99|county:001"
    with judged.cursor() as cursor:
        # The NYPD's usual month is far larger than Anne Arundel's.
        _rate_row(cursor, anne_arundel, "02-2022", [ANNE_ARUNDEL])
        _rate_row(cursor, anne_arundel, "03-2022", [ANNE_ARUNDEL])
        _rate_row(cursor, diluted, "03-2022", [ANNE_ARUNDEL, "NY0303000"])
        cursor.execute("SELECT gold_fbi.refresh_county_low_reports(%s)", (PRODUCT,))
        cursor.execute(
            "SELECT served.geo_id, served.period, low.low_report_oris, served.rate"
            " FROM gold_fbi.county_agency_rate_month AS served"
            " LEFT JOIN gold_fbi.county_low_report_month AS low USING"
            " (product_id, release_key, geo_id, period)"
            " WHERE served.release_key = %s ORDER BY 1, 2",
            (RELEASE,),
        )
        assert cursor.fetchall() == [
            (anne_arundel, "02-2022", None, Decimal("1")),
            (anne_arundel, "03-2022", [ANNE_ARUNDEL], Decimal("1")),
            (diluted, "03-2022", None, Decimal("1")),
        ]
        # A second refresh with nothing changed rewrites nothing: the stamp
        # is set back first, since NOW() is the same all transaction long.
        cursor.execute(
            "UPDATE gold_fbi.county_low_report_month"
            " SET refreshed_at = TIMESTAMPTZ '2000-01-01'"
            " WHERE release_key = %s",
            (RELEASE,),
        )
        cursor.execute("SELECT gold_fbi.refresh_county_low_reports(%s)", (PRODUCT,))
        cursor.execute(
            "SELECT refreshed_at FROM gold_fbi.county_low_report_month"
            " WHERE release_key = %s",
            (RELEASE,),
        )
        assert cursor.fetchall() == [(datetime(2000, 1, 1, tzinfo=timezone.utc),)]


def test_a_corrected_month_takes_its_flag_away(judged: connection) -> None:
    """Covers: ETL-107 — when a reread corrects a month, the refresh removes
    the agency month's and the county month's flags; nothing is kept."""
    anne_arundel = "state:24|county:003"
    with judged.cursor() as cursor:
        _rate_row(cursor, anne_arundel, "03-2022", [ANNE_ARUNDEL])
        cursor.execute("SELECT gold_fbi.refresh_county_low_reports(%s)", (PRODUCT,))
        assert 3 in _flagged(cursor, ANNE_ARUNDEL, 2022)
        cursor.execute(
            "UPDATE low_month_total SET offenses = 900"
            " WHERE ori = %s AND period = '03-2022'",
            (ANNE_ARUNDEL,),
        )
        cursor.execute("SELECT gold_fbi.judge_return_a_low_months(%s)", (RELEASE,))
        cursor.execute("SELECT gold_fbi.refresh_county_low_reports(%s)", (PRODUCT,))
        assert 3 not in _flagged(cursor, ANNE_ARUNDEL, 2022)
        cursor.execute(
            "SELECT COUNT(*) FROM gold_fbi.county_low_report_month"
            " WHERE release_key = %s",
            (RELEASE,),
        )
        assert cursor.fetchone() == (0,)


def test_a_change_in_another_year_takes_both_flags_away(judged: connection) -> None:
    """Covers: ETL-107 — Anne Arundel's March 2022 is judged against the years
    around it; when a reread changes those years (here every other year's
    months fall to 5, a usual under 20), the refresh removes the agency
    month's flag and the county month's, though March 2022 itself is unchanged."""
    anne_arundel = "state:24|county:003"
    with judged.cursor() as cursor:
        _rate_row(cursor, anne_arundel, "03-2022", [ANNE_ARUNDEL])
        cursor.execute("SELECT gold_fbi.refresh_county_low_reports(%s)", (PRODUCT,))
        assert 3 in _flagged(cursor, ANNE_ARUNDEL, 2022)
        cursor.execute(
            "SELECT low_report_oris FROM gold_fbi.county_low_report_month"
            " WHERE release_key = %s AND geo_id = %s AND period = '03-2022'",
            (RELEASE, anne_arundel),
        )
        assert cursor.fetchall() == [([ANNE_ARUNDEL],)]
        cursor.execute(
            "SELECT offenses FROM low_month_total WHERE ori = %s AND period = '03-2022'",
            (ANNE_ARUNDEL,),
        )
        march = cursor.fetchone()
        cursor.execute(
            "UPDATE low_month_total SET offenses = 5"
            " WHERE ori = %s AND data_year <> 2022",
            (ANNE_ARUNDEL,),
        )
        cursor.execute("SELECT gold_fbi.judge_return_a_low_months(%s)", (RELEASE,))
        cursor.execute("SELECT gold_fbi.refresh_county_low_reports(%s)", (PRODUCT,))
        cursor.execute(
            "SELECT offenses FROM low_month_total WHERE ori = %s AND period = '03-2022'",
            (ANNE_ARUNDEL,),
        )
        assert cursor.fetchone() == march
        assert _flagged(cursor, ANNE_ARUNDEL, 2022) == []
        cursor.execute(
            "SELECT COUNT(*) FROM gold_fbi.county_low_report_month"
            " WHERE release_key = %s",
            (RELEASE,),
        )
        assert cursor.fetchone() == (0,)


@pytest.mark.parametrize(
    ("geo_id", "period", "oris", "expected"),
    [
        # An agency with six or more reference months counts its reference
        # median towards the county's usual total even when it is under 20.
        (
            "state:39|county:085",
            "07-2017",
            "OH0430000 OH0430100 OH0430600 OH0430700 OH0430800 OH0431000"
            " OH0431100 OH0431200 OH0431800 OH0432100 OH0432200",
            None,  # 25 of 252: clear (own-year medians would give 238.5, flagged)
        ),
        (
            "state:24|county:033",
            "09-2022",
            "MD0170400 MD0170800 MD0170900 MD0171000 MD0171100 MD0171400"
            " MD0171500 MD0171600 MD0171700 MD0171800 MD0172100 MD0172200"
            " MD0172300 MD0172600 MD0172700 MD0172800 MD0173100 MD0173900"
            " MD0174100 MDMSP0300",
            None,  # 172 of 1,729.5: clear (own-year: 1,717, flagged)
        ),
        (
            "state:41|county:003",
            "04-2022",
            "OR0020000 OR0020100 OR0020200 OR0020400 OR002SP00",
            (["OR002SP00"], Decimal("21"), Decimal("210")),  # exactly a tenth
        ),
    ],
)
def test_the_county_total_uses_every_judged_agencys_reference_median(
    judged: connection,
    geo_id: str,
    period: str,
    oris: str,
    expected: tuple[list[str], Decimal, Decimal] | None,
) -> None:
    """Covers: ETL-107 — the county's usual total is each agency's reference
    median whenever it has six reference months, the same "usual" the agency
    flag uses; its own year's median stands in only with fewer (PR 449)."""
    with judged.cursor() as cursor:
        _rate_row(cursor, geo_id, period, oris.split())
        cursor.execute("SELECT gold_fbi.refresh_county_low_reports(%s)", (PRODUCT,))
        cursor.execute(
            "SELECT low_report_oris, low_report_usual, county_usual"
            " FROM gold_fbi.county_low_report_month"
            " WHERE release_key = %s AND geo_id = %s AND period = %s",
            (RELEASE, geo_id, period),
        )
        row = cursor.fetchone()
    if expected is None:
        assert row is None
    else:
        assert row is not None
        assert (row[0], Decimal(row[1]), Decimal(row[2])) == expected


def test_a_summarized_product_is_never_flagged(judged: connection) -> None:
    """Covers: ETL-107 — only the Return A products are judged, even when a
    summarized product's release key and agencies match a flagged month."""
    with judged.cursor() as cursor:
        _rate_row(
            cursor,
            "state:24|county:003",
            "03-2022",
            [ANNE_ARUNDEL],
            product="summarized_violent_crime",
        )
        cursor.execute(
            "SELECT gold_fbi.refresh_county_low_reports('summarized_violent_crime')"
        )
        assert cursor.fetchone() == (0,)
