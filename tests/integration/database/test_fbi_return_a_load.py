"""Return A master files load every agency, resumably (ETL-107).

The fixture is 49 verbatim 2023 records from the FBI's ``reta-2023.txt``:
every agency in Wisconsin's Dane (FBI county 013) and Brown (005) counties,
Richland County's (052), three Travis County, Texas, agencies, Camden County
Police (New Jersey, the year's only negative entry), Wisconsin Dells (three
counties), DC Police (a population under county code 000) and Ridgetop,
Tennessee (a second population group with a blank code). The load runs through a stand-in download that serves the
fixture as the zip the CDE serves.
"""

from __future__ import annotations

import dataclasses
import io
import re
import zipfile
from collections.abc import Callable, Iterator
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from psycopg2 import errors
from psycopg2.extensions import connection

from data_ingestion_toolbox.fbi_ucr.return_a.fetch import FetchedFile, object_key
from data_ingestion_toolbox.fbi_ucr.return_a.layout import iter_records, violent_total
from data_ingestion_toolbox.fbi_ucr.return_a.load import load
from tests.support import fbi_release
from tests.support.capture_seed import delete_geography, seed_geography

pytestmark = [pytest.mark.integration, pytest.mark.database]

SAMPLE = (
    Path(__file__).resolve().parents[2]
    / "fixtures"
    / "fbi_ucr"
    / "return_a"
    / "reta-2023-sample.txt"
)
RELEASE = "2026-08-20"
DANE = "state:55|county:025"

#: Counties the sample names beyond the reviewed FBI geographies.
EXTRA_GEOGRAPHIES: tuple[dict[str, object], ...] = (
    {"geo_type": "state", "state_fips": "48", "name": "Texas"},
    {
        "geo_type": "county",
        "state_fips": "55",
        "county_fips": "103",
        "name": "Richland County",
    },
    {
        "geo_type": "county",
        "state_fips": "48",
        "county_fips": "453",
        "name": "Travis County",
    },
)


def _zip(text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        # A fixed timestamp: the same file must be the same bytes, as the
        # CDE's own unchanged file is.
        member = zipfile.ZipInfo("reta-2023.txt", date_time=(2026, 8, 20, 0, 0, 0))
        archive.writestr(member, text.encode("latin-1"))
    return buffer.getvalue()


def _fetch(year: int) -> FetchedFile:
    assert year == 2023
    return FetchedFile(
        data_year=2023,
        object_key=object_key(2023),
        payload=_zip(SAMPLE.read_text(encoding="latin-1")),
        last_modified=date.fromisoformat(RELEASE),
        http_status=200,
        response_headers={"Content-Type": "application/zip"},
    )


@pytest.fixture
def return_a_warehouse(
    postgres_connection_factory: Callable[[], connection],
) -> Iterator[Callable[[], connection]]:
    seeded: list[str] = []
    writer = postgres_connection_factory()
    try:
        with writer.cursor() as cursor:
            for entry in EXTRA_GEOGRAPHIES:
                cursor.execute(
                    "SELECT 1 FROM silver_ref.dim_geo_entity WHERE geo_type = %s"
                    " AND state_fips = %s AND county_fips IS NOT DISTINCT FROM %s",
                    (entry["geo_type"], entry["state_fips"], entry.get("county_fips")),
                )
                if cursor.fetchone() is None:
                    geo_sk = seed_geography(cursor, vintage=2023, **entry)  # type: ignore[arg-type]
                    cursor.execute(
                        "SELECT geo_id FROM silver_ref.dim_geo_entity WHERE geo_sk = %s",
                        (geo_sk,),
                    )
                    seeded.append(cursor.fetchone()[0])
        writer.commit()
    finally:
        writer.close()
    try:
        yield from fbi_release.reviewed_warehouse(postgres_connection_factory)
    finally:
        cleanup = postgres_connection_factory()
        try:
            with cleanup.cursor() as cursor:
                for geo_id in seeded:
                    cursor.execute("SAVEPOINT extra_geo")
                    try:
                        delete_geography(cursor, geo_id)
                    except errors.ForeignKeyViolation:
                        cursor.execute("ROLLBACK TO SAVEPOINT extra_geo")
            cleanup.commit()
        finally:
            cleanup.close()


def _rows(factory: Callable[[], connection], sql: str, *params: object) -> list[tuple]:
    reader = factory()
    try:
        with reader.cursor() as cursor:
            cursor.execute(sql, params)
            return cursor.fetchall()
    finally:
        reader.close()


def test_every_agency_loads_and_dane_county_is_read_with_madison(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-107 — every agency, every month, Madison in Dane's rate."""
    summary = load(return_a_warehouse, [2023], fetch=_fetch)
    assert summary["release_key"] == RELEASE
    assert [item["status"] for item in summary["years"]] == ["loaded"]
    assert summary["years"][0]["records"] == 49
    # DC Police's population names no county: it loads, with no county link.
    assert (
        _rows(
            return_a_warehouse,
            """
            SELECT geo_id FROM silver_fbi.agency_geography_relationship
            WHERE ori = 'DCMPD0000' AND relationship_type = 'county'
            """,
        )
        == []
    )

    # The Sheriff's January matches the CDE's own summarized row (6), as do
    # Fitchburg (13) and Madison (71).
    january = dict(
        _rows(
            return_a_warehouse,
            """
            SELECT subject_code, value FROM silver_fbi.fact_crime_observation
            WHERE product_id = 'return_a_violent_crime' AND period = '01-2023'
              AND measure_id = 'V:offense:absolute_total'
              AND subject_code = ANY(%s)
            """,
            ["WI0130000", "WI0137000", "WI0130100"],
        )
    )
    assert january == {
        "WI0130000": Decimal("6"),
        "WI0137000": Decimal("13"),
        "WI0130100": Decimal("71"),
    }
    # A month with no report is absent, never zero.
    assert _rows(
        return_a_warehouse,
        """
        SELECT value, value_status FROM silver_fbi.fact_crime_observation
        WHERE product_id = 'return_a_violent_crime' AND subject_code = 'WI0131000'
          AND period = '01-2023' AND measure_id = 'V:offense:absolute_total'
        """,
    ) == [(None, "not_reported")]

    # County codes resolve from the county agency's own name.
    crosswalk = dict(
        _rows(
            return_a_warehouse,
            """
            SELECT state_code || fbi_county_code, geo_id
            FROM silver_fbi.return_a_county_crosswalk
            WHERE status = 'resolved' AND method = 'county_agency_name'
            """,
        )
    )
    assert crosswalk["WI13"] == DANE
    assert crosswalk["WI5"] == "state:55|county:009"
    assert crosswalk["TX227"] == "state:48|county:453"
    # Camden County has no county agency in the sample and New Jersey none
    # resolved to order by: it stays unresolved rather than guessed.
    assert _rows(
        return_a_warehouse,
        """
        SELECT status, reason_code FROM silver_fbi.return_a_county_crosswalk
        WHERE state_code = 'NJ' AND fbi_county_code = 4
        """,
    ) == [("unresolved", "no_county_agency_in_state")]

    # Dane County's January: the rate now counts Madison, and coverage says
    # who did not report rather than reading 100 %.
    records = list(iter_records(SAMPLE.read_text(encoding="latin-1")))
    dane = [
        record
        for record in records
        if record.county_codes == (13,)
        and not record.covered_by
        and record.state_code == "WI"
    ]
    reporting = [record for record in dane if record.months[0].is_reported]
    offenses = sum(violent_total(record.months[0].actual) for record in reporting)
    covered = sum(record.population for record in reporting)
    linked = sum(record.population for record in dane)
    row = _rows(
        return_a_warehouse,
        """
        SELECT unavailable_reason, offenses, covered_population,
               linked_population, contributing_oris, not_loaded_oris,
               ROUND(rate, 4)
        FROM gold_fbi.latest_county_agency_rate
        WHERE product_id = 'return_a_violent_crime' AND geo_id = %s
          AND period = '01-2023'
        """,
        DANE,
    )
    assert len(row) == 1
    (
        reason,
        served_offenses,
        served_covered,
        served_linked,
        contributing,
        missing,
        rate,
    ) = row[0]
    assert reason is None
    assert missing == []
    assert "WI0130100" in contributing
    assert (served_offenses, served_covered, served_linked) == (
        offenses,
        covered,
        linked,
    )
    assert served_covered > 400_000 > 117_115
    assert rate == round(Decimal(offenses) / Decimal(covered) * 100_000, 4)


def test_a_rerun_and_a_resumed_run_change_nothing(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-107 — a year already loaded with the same file is skipped."""
    load(return_a_warehouse, [2023], fetch=_fetch)
    count = "SELECT COUNT(*) FROM silver_fbi.fact_crime_observation"
    before = _rows(return_a_warehouse, count)
    again = load(return_a_warehouse, [2023], fetch=_fetch)
    assert [item["status"] for item in again["years"]] == ["already_loaded"]
    assert _rows(return_a_warehouse, count) == before
    # A forced reload of the year (its ledger row gone) replaces, never adds.
    writer = return_a_warehouse()
    try:
        with writer.cursor() as cursor:
            cursor.execute("DELETE FROM control.fbi_return_a_year")
        writer.commit()
    finally:
        writer.close()
    reloaded = load(return_a_warehouse, [2023], fetch=_fetch)
    assert [item["status"] for item in reloaded["years"]] == ["loaded"]
    assert _rows(return_a_warehouse, count) == before


def test_a_year_that_fails_is_recorded_and_the_run_moves_on(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-107 — a failed download or bad file costs only its own year."""

    def flaky(year: int) -> FetchedFile:
        if year == 2024:
            raise RuntimeError("signed URL answered 503 six times")
        if year == 2022:
            # A file that holds another year's records is refused whole.
            return dataclasses.replace(
                _fetch(2023), data_year=2022, object_key=object_key(2022)
            )
        return _fetch(year)

    summary = load(return_a_warehouse, [2024, 2023, 2022], fetch=flaky)
    assert {item["data_year"]: item["status"] for item in summary["years"]} == {
        2024: "fetch_failed",
        2023: "loaded",
        2022: "load_failed",
    }
    assert summary["failed_years"] == [2024, 2022]
    # The release is never published with a requested year missing.
    assert summary["published"] is False
    assert _rows(
        return_a_warehouse,
        "SELECT DISTINCT status FROM silver_fbi.dim_ucr_dataset_release "
        "WHERE release_key = %s",
        RELEASE,
    ) == [("replaying",)]
    assert _rows(
        return_a_warehouse,
        "SELECT data_year FROM control.fbi_return_a_year ORDER BY data_year",
    ) == [(2023,)]
    assert _rows(
        return_a_warehouse,
        "SELECT status FROM control.ingestion_request WHERE run_id = %s "
        "AND endpoint = 'master_files/reta/reta-2024.zip'",
        summary["run_id"],
    ) == [("failed",)]
    assert _rows(
        return_a_warehouse,
        "SELECT status FROM control.ingestion_run WHERE run_id = %s",
        summary["run_id"],
    ) == [("failed",)]
    # A rerun of what remains skips the loaded year and publishes.
    rerun = load(return_a_warehouse, [2023], fetch=_fetch)
    assert [item["status"] for item in rerun["years"]] == ["already_loaded"]
    assert rerun["published"] is True


def test_return_a_totals_are_checked_against_the_cde(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-107, DQ-FBI-011, DQ-FBI-015 — summed totals equal the CDE's own."""
    from data_ingestion_toolbox.quality.sources import fbi_return_a_matches_cde

    captured = fbi_release.persist_fixture_release(return_a_warehouse)
    fbi_release.run_pipeline(return_a_warehouse, captured)
    load(return_a_warehouse, [2023], fetch=_fetch)
    # Both paths' facts name their source rows: the CDE's its revisions,
    # Return A's its master-file lines.
    for result, missing, _evidence in _source_row_outcomes(return_a_warehouse).values():
        assert (result, missing) == ("pass", 0)
    reader = return_a_warehouse()
    try:
        with reader.cursor() as cursor:
            outcomes = fbi_return_a_matches_cde(cursor, {})
    finally:
        reader.close()
    # The Sheriff's months agree exactly. The CDE fixture was captured on
    # 2026-08-27 and the FBI revised Fitchburg and UW-Green Bay since (the
    # live CDE now gives Fitchburg 13 in January, as this file does): the
    # rule names each revised month rather than letting it pass, and fails
    # where a gap is larger than a revision of three offenses or 5 percent.
    [outcome] = outcomes
    assert outcome.result == "fail"
    assert outcome.observed_count == 15
    assert not [line for line in outcome.evidence if "WI0130000" in line]
    assert "return_a_violent_crime WI0137000 01-2023 13 <> 7" in outcome.evidence
    # A one-offense gap is the FBI's revision after the master file was cut:
    # named as such, after the real mismatches, never hidden by them.
    assert (
        "revised since the master file: return_a_violent_crime WI0137000 "
        "06-2023 9 <> 10"
    ) in outcome.evidence
    assert outcome.evidence.index(
        "return_a_violent_crime WI0137000 05-2023 20 <> 8"
    ) < outcome.evidence.index(
        "revised since the master file: return_a_violent_crime WI0050700 02-2023 0 <> 1"
    )


def test_the_derived_route_serves_the_county_rate_from_the_warehouse(
    return_a_warehouse: Callable[[], connection],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: API-181 — the served page is the gold view's, coverage included."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from apps.api.services.derived_ratio_service import list_derived_observations
    from data_ingestion_toolbox.semantics.derived_ratios import SERVE_DRAFTS_ENV

    monkeypatch.setenv(SERVE_DRAFTS_ENV, "1")
    load(return_a_warehouse, [2023], fetch=_fetch)
    engine = create_engine("postgresql+psycopg2://", creator=return_a_warehouse)
    try:
        with Session(engine) as db:
            newest = list_derived_observations(
                db,
                ratio_id="violent_crime_county_agency_rate",
                scope="latest",
                release=None,
                filters={"geo_id": DANE},
                limit=1,
                offset=0,
                newest_per_geography=True,
            )
            months = list_derived_observations(
                db,
                ratio_id="violent_crime_county_agency_rate",
                scope="latest",
                release=None,
                filters={"state_fips": "55", "year_from": 2023, "year_to": 2023},
                limit=100,
                offset=0,
                period_start="2023-01-01",
            )
    finally:
        engine.dispose()

    assert newest.total == 1
    december = newest.items[0]
    # 105 offenses over 558,909 people covered, 98 % of the county's agencies.
    assert (december.geo_name, december.period_start, december.value) == (
        "Dane County",
        "2023-12-01",
        "18.79",
    )
    assert "WI0130100" in december.coverage.contributing_agencies
    assert december.coverage.not_loaded_agencies == []
    assert december.coverage.low_report_note is None
    by_county = {item.geo_name: item for item in months.items}
    assert {"Brown County", "Dane County", "Richland County"} <= set(by_county)
    dane = by_county["Dane County"]
    assert (dane.value, dane.numerator.value) == ("19.46", "108")
    assert (dane.coverage.covered_population, dane.coverage.linked_population) == (
        "555061",
        "569830",
    )
    assert dane.coverage.coverage_share == "0.9741"


def test_a_county_read_is_an_index_lookup_on_rows_computed_at_publication(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-106 — the served county rate is computed once, read by index.

    Computed on read, the rate summed every agency-month in the country
    before the county filter applied: a county card took over two minutes
    once every Return A agency was loaded. The publication now computes it
    (DQ-FBI-014 holds it to that), and a county read never aggregates.
    """
    from data_ingestion_toolbox.quality.sources import (
        fbi_county_agency_rate_is_current,
    )

    load(return_a_warehouse, [2023], fetch=_fetch)
    reader = return_a_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM gold_fbi.county_agency_rate_month "
                "WHERE product_id = 'return_a_violent_crime' AND geo_id = %s",
                (DANE,),
            )
            assert cursor.fetchone()[0] == 12
            outcomes = fbi_county_agency_rate_is_current(cursor, {})
            assert [(o.result, o.observed_count) for o in outcomes] == [
                ("pass", 0),
                ("pass", 0),
                ("pass", 0),
                ("pass", 0),
            ]
            # The county roll-up is stored at publication too (ETL-053).
            cursor.execute(
                "SELECT COUNT(*) FROM gold_fbi.county_rollup_month "
                "WHERE product_id = 'return_a_violent_crime' AND geo_id = %s",
                (DANE,),
            )
            assert cursor.fetchone()[0] > 0

            # On a table this small the planner may pick either scan through
            # the index; both read one county, so take the plain index scan.
            cursor.execute("SET LOCAL enable_seqscan = off")
            cursor.execute("SET LOCAL enable_bitmapscan = off")
            cursor.execute(
                "EXPLAIN (COSTS OFF) SELECT * FROM gold_fbi.latest_county_agency_rate "
                "WHERE product_id = 'return_a_violent_crime' "
                "AND measure_id = %s AND geo_id = %s "
                "ORDER BY period_start DESC LIMIT 1",
                ("V:offense:absolute_total", DANE),
            )
            plan = "\n".join(row[0] for row in cursor.fetchall())
            # Through the geography index or the key (release, measure,
            # county); either way one county's rows, never a national sum.
            assert re.search(r"Index Scan using \w+ on county_agency_rate_month", plan)
            assert "agency_geography_relationship" not in plan
            assert "fact_crime_observation" not in plan
            cursor.execute("RESET enable_seqscan")
            cursor.execute("RESET enable_bitmapscan")

            # A republication that changes no row passes: the refresh keeps
            # unchanged rows and their old stamps (the churn rule), so the
            # rule reads the refresh stamp, not the rows' (12-13: every
            # summarized product failed on row stamps older than its
            # newest publication).
            cursor.execute(
                "UPDATE gold_fbi.county_agency_rate_month "
                "SET refreshed_at = refreshed_at - INTERVAL '30 days'"
            )
            cursor.execute(
                "UPDATE gold_fbi.release_fact_count "
                "SET refreshed_at = refreshed_at - INTERVAL '30 days'"
            )
            cursor.execute(
                "UPDATE silver_fbi.dim_ucr_dataset_release "
                "SET published_at = clock_timestamp() - INTERVAL '1 hour' "
                "WHERE product_id = 'return_a_property_crime'"
            )
            cursor.execute(
                "UPDATE gold_fbi.product_refresh "
                "SET refreshed_at = clock_timestamp() - INTERVAL '1 hour' "
                "WHERE product_id = 'return_a_property_crime'"
            )
            cursor.execute(
                "SELECT gold_fbi.refresh_county_agency_rate('return_a_property_crime')"
            )
            cursor.execute(
                "SELECT bool_and(refreshed_at < NOW() - INTERVAL '29 days') "
                "FROM gold_fbi.county_agency_rate_month "
                "WHERE product_id = 'return_a_property_crime'"
            )
            assert cursor.fetchone()[0] is True
            outcomes = fbi_county_agency_rate_is_current(cursor, {})
            assert [(o.result, o.observed_count) for o in outcomes] == [
                ("pass", 0),
                ("pass", 0),
                ("pass", 0),
                ("pass", 0),
            ]

            # A publication that skipped the refresh is caught...
            cursor.execute(
                "UPDATE silver_fbi.dim_ucr_dataset_release "
                "SET published_at = NOW() + INTERVAL '1 hour' "
                "WHERE product_id = 'return_a_property_crime'"
            )
            outcomes = fbi_county_agency_rate_is_current(cursor, {})
            assert outcomes[0].result == "fail"
            assert outcomes[0].evidence == [
                "return_a_property_crime refreshed before its newest publication"
            ]
            # ...and so is one with no refresh stamp at all...
            cursor.execute(
                "DELETE FROM gold_fbi.product_refresh "
                "WHERE product_id = 'return_a_violent_crime'"
            )
            outcomes = fbi_county_agency_rate_is_current(cursor, {})
            assert outcomes[0].evidence == [
                "return_a_property_crime refreshed before its newest publication",
                "return_a_violent_crime never refreshed",
            ]
            # ...and a product whose rows were never computed.
            assert outcomes[1].result == "pass"
            cursor.execute(
                "DELETE FROM gold_fbi.county_agency_rate_month "
                "WHERE product_id = 'return_a_violent_crime'"
            )
            outcomes = fbi_county_agency_rate_is_current(cursor, {})
            assert outcomes[1].evidence == ["return_a_violent_crime never computed"]
            # The admin coverage counts must exist too.
            assert outcomes[2].result == "pass"
            cursor.execute(
                "DELETE FROM gold_fbi.release_fact_count "
                "WHERE product_id = 'return_a_violent_crime'"
            )
            outcomes = fbi_county_agency_rate_is_current(cursor, {})
            assert outcomes[2].evidence == ["return_a_violent_crime never counted"]
            # ...and a product whose county roll-up was never stored.
            assert outcomes[3].result == "pass"
            cursor.execute(
                "DELETE FROM gold_fbi.county_rollup_month "
                "WHERE product_id = 'return_a_violent_crime'"
            )
            outcomes = fbi_county_agency_rate_is_current(cursor, {})
            assert outcomes[3].evidence == ["return_a_violent_crime never rolled up"]
    finally:
        reader.rollback()
        reader.close()


def test_the_admin_coverage_read_counts_what_the_latest_view_serves(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: API-183 — FBI coverage summed from stored counts equals the view.

    The admin Source Map read FBI UCR through ``latest_release_observation``;
    with every Return A agency loaded even grouping the facts on read passed
    the 20 s ceiling. Each publication now counts its newest release's facts
    per subject type and month, and the sums must equal the view's rows per
    grain and year.
    """
    from dataclasses import replace

    from apps.api.services import warehouse_coverage as coverage

    load(return_a_warehouse, [2023], fetch=_fetch)
    plan = coverage._plan("FBI_UCR")
    assert plan is not None and plan.from_sql is not None
    reader = return_a_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(coverage._scan_sql(plan))
            fast = cursor.fetchall()
            cursor.execute(coverage._scan_sql(replace(plan, from_sql=None)))
            served = cursor.fetchall()
    finally:
        reader.rollback()
        reader.close()
    assert fast == served
    assert any(row[0] == "AGENCY" and row[4] > 0 for row in fast)


def _source_row_outcomes(factory: Callable[[], connection]) -> dict[str, tuple]:
    from data_ingestion_toolbox.quality.sources import fbi_fact_source_rows

    reader = factory()
    try:
        with reader.cursor() as cursor:
            outcomes = fbi_fact_source_rows(cursor, {})
    finally:
        reader.rollback()
        reader.close()
    return {
        outcome.object_name: (outcome.result, outcome.observed_count, outcome.evidence)
        for outcome in outcomes
    }


def test_every_return_a_fact_names_the_line_it_was_read_from(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-121, DQ-FBI-015 — each fact's line is a stored source row."""
    import hashlib

    summary = load(return_a_warehouse, [2023], fetch=_fetch)
    rows = _rows(
        return_a_warehouse,
        "SELECT source_row_index, ori7, line_checksum, data_year, release_key, "
        "run_id::text FROM silver_fbi.return_a_source_row ORDER BY 1",
    )
    # One row per agency line, never one per fact.
    assert len(rows) == 49
    lines = SAMPLE.read_text(encoding="latin-1").split("\n")
    for index, ori, checksum, year, release, run_id in rows:
        line = lines[index - 1].rstrip("\r")
        assert ori == line[3:10]
        assert checksum == hashlib.sha256(line.encode("latin-1")).hexdigest()
        assert (year, release, run_id) == (2023, RELEASE, summary["run_id"])
    for fact_table in (
        "silver_fbi.fact_crime_observation",
        "silver_fbi.fact_reporting_participation",
    ):
        assert _rows(
            return_a_warehouse,
            f"SELECT COUNT(*) FROM {fact_table} AS fact WHERE NOT EXISTS ("
            "SELECT 1 FROM silver_fbi.return_a_source_row AS source_row "
            "WHERE source_row.capture_id = fact.capture_id "
            "AND source_row.source_row_index = fact.source_row_index)",
        ) == [(0,)]
    outcomes = _source_row_outcomes(return_a_warehouse)
    assert outcomes["silver_fbi.fact_crime_observation"][:2] == ("pass", 0)
    assert outcomes["silver_fbi.fact_reporting_participation"][:2] == ("pass", 0)

    # A forced reload of the year replaces its source rows, never adds.
    writer = return_a_warehouse()
    try:
        with writer.cursor() as cursor:
            cursor.execute("DELETE FROM control.fbi_return_a_year")
        writer.commit()
    finally:
        writer.close()
    load(return_a_warehouse, [2023], fetch=_fetch)
    assert _rows(
        return_a_warehouse, "SELECT COUNT(*) FROM silver_fbi.return_a_source_row"
    ) == [(49,)]
    assert _source_row_outcomes(return_a_warehouse)[
        "silver_fbi.fact_crime_observation"
    ][:2] == ("pass", 0)


def test_the_scheduled_backfill_rebuilds_missing_source_rows_once(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-121, DQ-FBI-015 — years loaded without lineage get it back.

    2015-2025 were loaded on 2026-10-31 before the loader kept source rows:
    about 20 million facts named lines silver did not hold. The rule names
    the capture; the scheduled backfill re-reads its bytes from raw_capture,
    inserts each line once, touches no fact, and a second run writes nothing.
    """
    from data_ingestion_toolbox.fbi_ucr.return_a.lineage import backfill_source_rows

    load(return_a_warehouse, [2023], fetch=_fetch)
    [(capture_id,)] = _rows(
        return_a_warehouse, "SELECT capture_id::text FROM control.fbi_return_a_year"
    )
    expected = _rows(
        return_a_warehouse,
        "SELECT capture_id, source_row_index, run_id, release_key, data_year, ori7, "
        "line_checksum "
        "FROM silver_fbi.return_a_source_row ORDER BY 1, 2",
    )
    facts = "SELECT observation_sk, xmin::text FROM silver_fbi.fact_crime_observation"
    facts_before = sorted(_rows(return_a_warehouse, facts))
    writer = return_a_warehouse()
    try:
        with writer.cursor() as cursor:
            # The warehouse as the 2026-10-31 load left it.
            cursor.execute("DELETE FROM silver_fbi.return_a_source_row")
        writer.commit()
    finally:
        writer.close()

    outcomes = _source_row_outcomes(return_a_warehouse)
    crime = outcomes["silver_fbi.fact_crime_observation"]
    participation = outcomes["silver_fbi.fact_reporting_participation"]
    assert crime[0] == participation[0] == "fail"
    assert (
        crime[1]
        == _rows(
            return_a_warehouse, "SELECT COUNT(*) FROM silver_fbi.fact_crime_observation"
        )[0][0]
    )
    assert crime[2] == [
        f"capture {capture_id}: {crime[1]} facts with no return_a_source_row row"
    ]

    summary = backfill_source_rows(return_a_warehouse)
    assert summary["status"] == "done"
    assert summary["inserted"] == 49
    assert [item["data_year"] for item in summary["years"]] == [2023]
    assert (
        _rows(
            return_a_warehouse,
            "SELECT capture_id, source_row_index, run_id, release_key, data_year, "
            "ori7, line_checksum "
            "FROM silver_fbi.return_a_source_row ORDER BY 1, 2",
        )
        == expected
    )
    assert _source_row_outcomes(return_a_warehouse)[
        "silver_fbi.fact_crime_observation"
    ][:2] == ("pass", 0)
    # CHURN RULE: no fact rewritten, and a second run reads and writes nothing.
    assert sorted(_rows(return_a_warehouse, facts)) == facts_before
    stored = "SELECT source_row_index, xmin::text FROM silver_fbi.return_a_source_row"
    before = sorted(_rows(return_a_warehouse, stored))
    again = backfill_source_rows(return_a_warehouse)
    assert again == {"status": "done", "years": [], "inserted": 0}
    assert sorted(_rows(return_a_warehouse, stored)) == before


def test_the_backfill_waits_for_a_running_return_a_load(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-121 — a load holding the lock defers the backfill a run."""
    from data_ingestion_toolbox.fbi_ucr.return_a.lineage import backfill_source_rows
    from data_ingestion_toolbox.fbi_ucr.return_a.load import LOCK_KEY

    holder = return_a_warehouse()
    try:
        with holder.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_lock(%s)", (LOCK_KEY,))
        assert backfill_source_rows(return_a_warehouse)["status"] == "deferred"
    finally:
        holder.close()
    assert backfill_source_rows(return_a_warehouse)["status"] == "done"


# ---------------------------------------------------------------------------
# ETL-122: the scheduled load writes only what changed (CHURN RULE) and loads
# a registered year the warehouse never loaded (LOADER RULE).
# ---------------------------------------------------------------------------

REVISED = "2026-09-30"


def _file(text: str, year: int, last_modified: str) -> FetchedFile:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        member = zipfile.ZipInfo(f"reta-{year}.txt", date_time=(2026, 8, 20, 0, 0, 0))
        archive.writestr(member, text.encode("latin-1"))
    return FetchedFile(
        data_year=year,
        object_key=object_key(year),
        payload=buffer.getvalue(),
        last_modified=date.fromisoformat(last_modified),
        http_status=200,
        response_headers={"Content-Type": "application/zip"},
    )


def _revised_text() -> str:
    """The FBI's revision of the sample, as a changed file would arrive.

    Stoughton (line 16) is renamed, Ridgetop (line 49, the last) is gone and
    Manor and Washington (lines 47 and 48) trade places: their facts are the
    same, only their line numbers move.
    """
    lines = SAMPLE.read_text(encoding="latin-1").split("\n")
    assert lines[15][120:144].strip() == "STOUGHTON"
    lines[15] = lines[15][:120] + "STOUGHTON CITY".ljust(24) + lines[15][144:]
    assert lines[48][120:144].strip() == "RIDGETOP"
    del lines[48]
    lines[46], lines[47] = lines[47], lines[46]
    return "\n".join(lines)


_FACT_STATE = (
    "SELECT 'obs', source_record_id, xmin::text, capture_id::text, source_row_index"
    " FROM silver_fbi.fact_crime_observation WHERE product_id LIKE 'return_a_%%'"
    " UNION ALL SELECT 'part', product_id || subject_code || period, xmin::text,"
    " capture_id::text, source_row_index FROM silver_fbi.fact_reporting_participation"
    " WHERE product_id LIKE 'return_a_%%'"
)
_OTHER_STATE = (
    "SELECT 'link', ori || relationship_type || source_label || product_id,"
    " xmin::text FROM silver_fbi.agency_geography_relationship"
    " WHERE product_id LIKE 'return_a_%%'"
    " UNION ALL SELECT 'xwalk', state_code || fbi_county_code, xmin::text"
    " FROM silver_fbi.return_a_county_crosswalk"
    " UNION ALL SELECT 'agency', ori, xmin::text FROM silver_fbi.dim_agency"
    " UNION ALL SELECT 'line', capture_id::text || source_row_index, xmin::text"
    " FROM silver_fbi.return_a_source_row"
    " UNION ALL SELECT 'release', product_id, xmin::text"
    " FROM silver_fbi.dim_ucr_dataset_release WHERE product_id LIKE 'return_a_%%'"
)


def _ori_of_line(line_number: int, text: str) -> str:
    line = text.split("\n")[line_number - 1]
    return next(iter_records(line)).ori


def test_a_reread_of_unchanged_rows_rewrites_none_of_them(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-122 — the same rows read again are written to no table."""
    load(return_a_warehouse, [2023], fetch=_fetch)
    facts = sorted(_rows(return_a_warehouse, _FACT_STATE))
    others = sorted(_rows(return_a_warehouse, _OTHER_STATE))

    # Unchanged bytes are skipped unread.
    again = load(return_a_warehouse, [2023], fetch=_fetch)
    assert [item["status"] for item in again["years"]] == ["already_loaded"]
    assert again["published"] is False
    assert sorted(_rows(return_a_warehouse, _FACT_STATE)) == facts
    assert sorted(_rows(return_a_warehouse, _OTHER_STATE)) == others

    # Read again in full (its ledger row gone, as after a parser change), the
    # year diffs to nothing: no row of any table gets a new version.
    writer = return_a_warehouse()
    try:
        with writer.cursor() as cursor:
            cursor.execute("DELETE FROM control.fbi_return_a_year")
        writer.commit()
    finally:
        writer.close()
    reread = load(return_a_warehouse, [2023], fetch=_fetch)
    (year,) = reread["years"]
    assert (year["status"], year["inserted"], year["updated"], year["deleted"]) == (
        "loaded",
        0,
        0,
        0,
    )
    assert reread["published"] is False
    assert sorted(_rows(return_a_warehouse, _FACT_STATE)) == facts
    assert sorted(_rows(return_a_warehouse, _OTHER_STATE)) == others


def test_a_revised_file_writes_only_its_changed_rows_into_the_same_release(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-122, DQ-FBI-015 — a revision updates, deletes, keeps lineage."""
    import hashlib

    first = load(return_a_warehouse, [2023], fetch=_fetch)
    original = SAMPLE.read_text(encoding="latin-1")
    revised = _revised_text()
    stoughton = _ori_of_line(16, original)
    ridgetop = _ori_of_line(49, original)
    manor, washington = _ori_of_line(47, original), _ori_of_line(48, original)
    before = {row[:2]: row[2:] for row in _rows(return_a_warehouse, _FACT_STATE)}

    summary = load(
        return_a_warehouse, [2023], fetch=lambda year: _file(revised, year, REVISED)
    )

    # The standing release is revised in place, never keyed afresh.
    assert summary["release_key"] == RELEASE
    assert summary["published"] is True
    (year,) = summary["years"]
    # Stoughton: 24 participation + 48 offense rows renamed; Ridgetop's gone.
    assert (year["inserted"], year["updated"], year["deleted"]) == (0, 72, 72)
    assert _rows(
        return_a_warehouse,
        "SELECT DISTINCT release_key, refresh_date::text, status"
        " FROM silver_fbi.dim_ucr_dataset_release WHERE product_id LIKE 'return_a_%%'",
    ) == [(RELEASE, REVISED, "published")]

    after = {row[:2]: row[2:] for row in _rows(return_a_warehouse, _FACT_STATE)}
    revised_capture = _rows(
        return_a_warehouse,
        "SELECT capture_id::text FROM control.fbi_return_a_year WHERE data_year = 2023",
    )[0][0]
    labels = dict(
        _rows(
            return_a_warehouse,
            "SELECT source_record_id, subject_code"
            " FROM silver_fbi.fact_crime_observation"
            " WHERE product_id LIKE 'return_a_%%'"
            " UNION ALL SELECT product_id || subject_code || period, subject_code"
            " FROM silver_fbi.fact_reporting_participation"
            " WHERE product_id LIKE 'return_a_%%'",
        )
    )
    assert ridgetop not in labels.values()
    for key, (xmin, capture_id, line) in after.items():
        if labels[key[1]] == stoughton:
            # Rewritten, naming the revised file's line.
            assert (capture_id, line) == (revised_capture, 16)
            assert xmin != before[key][0]
        else:
            # Untouched, still naming the line it was first read from --
            # Manor and Washington keep their old line numbers.
            assert (xmin, capture_id, line) == before[key]
    assert {
        labels[key[1]]: line
        for key, (_, _, line) in after.items()
        if labels[key[1]] in {manor, washington}
    } == {manor: 47, washington: 48}

    # Lineage: the renamed line is recorded from the revised file, the lines
    # no fact names any more are gone, the rest stay as they were.
    source_rows = {
        (capture_id, index): (ori, checksum)
        for capture_id, index, ori, checksum in _rows(
            return_a_warehouse,
            "SELECT capture_id::text, source_row_index, ori7, line_checksum"
            " FROM silver_fbi.return_a_source_row",
        )
    }
    assert len(source_rows) == 48
    revised_line = revised.split("\n")[15]
    assert source_rows[(revised_capture, 16)] == (
        stoughton[:7],
        hashlib.sha256(revised_line.encode("latin-1")).hexdigest(),
    )
    assert ridgetop[:7] not in {ori for ori, _ in source_rows.values()}
    assert {capture for capture, _ in source_rows} == {
        revised_capture,
        _rows(
            return_a_warehouse,
            "SELECT DISTINCT capture_id::text FROM silver_fbi.return_a_source_row"
            " WHERE run_id = %s",
            first["run_id"],
        )[0][0],
    }
    # A revised ledger points elsewhere. One missing OLD physical row
    # must be recovered even though that capture still has other rows.
    from data_ingestion_toolbox.fbi_ucr.return_a.lineage import backfill_source_rows

    earlier = next(key for key in source_rows if key[0] != revised_capture)
    writer = return_a_warehouse()
    try:
        with writer.cursor() as cursor:
            cursor.execute(
                "DELETE FROM silver_fbi.return_a_source_row "
                "WHERE capture_id = %s AND source_row_index = %s",
                earlier,
            )
            assert cursor.rowcount == 1
        writer.commit()
    finally:
        writer.close()
    assert backfill_source_rows(return_a_warehouse)["inserted"] == 1
    assert _rows(
        return_a_warehouse,
        "SELECT ori7, line_checksum FROM silver_fbi.return_a_source_row "
        "WHERE capture_id = %s AND source_row_index = %s",
        *earlier,
    ) == [source_rows[earlier]]
    outcomes = _source_row_outcomes(return_a_warehouse)
    assert outcomes["silver_fbi.fact_crime_observation"][:2] == ("pass", 0)
    assert outcomes["silver_fbi.fact_reporting_participation"][:2] == ("pass", 0)

    # The same revision read again writes nothing.
    facts = sorted(_rows(return_a_warehouse, _FACT_STATE))
    others = sorted(_rows(return_a_warehouse, _OTHER_STATE))
    again = load(
        return_a_warehouse, [2023], fetch=lambda year: _file(revised, year, REVISED)
    )
    assert [item["status"] for item in again["years"]] == ["already_loaded"]
    assert sorted(_rows(return_a_warehouse, _FACT_STATE)) == facts
    assert sorted(_rows(return_a_warehouse, _OTHER_STATE)) == others


def test_the_newest_year_waits_for_its_file_then_loads_on_a_scheduled_run(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-122 — a never-loaded registered year loads when published."""
    from data_ingestion_toolbox.fbi_ucr.return_a.fetch import ReturnAFetchError

    year_2024 = "\n".join(
        line[:13] + "24" + line[15:] if line else line
        for line in SAMPLE.read_text(encoding="latin-1").split("\n")
    )

    def not_yet(year: int) -> FetchedFile:
        if year == 2024:
            raise ReturnAFetchError("HTTP 404", status_code=404)
        return _fetch(year)

    waiting = load(
        return_a_warehouse, [2024, 2023], fetch=not_yet, may_be_unpublished=2024
    )
    assert {item["data_year"]: item["status"] for item in waiting["years"]} == {
        2024: "not_published",
        2023: "loaded",
    }
    assert waiting["failed_years"] == []
    assert waiting["published"] is True
    assert _rows(
        return_a_warehouse,
        "SELECT status FROM control.ingestion_request WHERE run_id = %s "
        "AND endpoint = 'master_files/reta/reta-2024.zip'",
        waiting["run_id"],
    ) == [("empty",)]
    assert _rows(
        return_a_warehouse,
        "SELECT status FROM control.ingestion_run WHERE run_id = %s",
        waiting["run_id"],
    ) == [("success",)]

    # Only the newest registered year may be absent: an older one is a failure.
    def older_missing(year: int) -> FetchedFile:
        if year == 2022:
            raise ReturnAFetchError("HTTP 404", status_code=404)
        return _fetch(year)

    older = load(
        return_a_warehouse, [2023, 2022], fetch=older_missing, may_be_unpublished=2024
    )
    assert {item["data_year"]: item["status"] for item in older["years"]} == {
        2023: "already_loaded",
        2022: "fetch_failed",
    }
    assert older["failed_years"] == [2022]

    facts_2023 = sorted(_rows(return_a_warehouse, _FACT_STATE))

    def published(year: int) -> FetchedFile:
        if year == 2024:
            return _file(year_2024, 2024, REVISED)
        return _fetch(year)

    loaded = load(
        return_a_warehouse, [2024, 2023], fetch=published, may_be_unpublished=2024
    )
    statuses = {item["data_year"]: item["status"] for item in loaded["years"]}
    assert statuses == {2024: "loaded", 2023: "already_loaded"}
    assert loaded["release_key"] == RELEASE
    assert loaded["published"] is True
    assert _rows(
        return_a_warehouse,
        "SELECT data_year FROM control.fbi_return_a_year ORDER BY data_year",
    ) == [(2023,), (2024,)]
    # 2024 went in beside 2023, whose rows were not touched.
    assert set(facts_2023) <= set(_rows(return_a_warehouse, _FACT_STATE))
    assert _rows(
        return_a_warehouse,
        "SELECT EXTRACT(YEAR FROM period_start)::int, COUNT(*)"
        " FROM silver_fbi.fact_crime_observation"
        " WHERE product_id LIKE 'return_a_%%' GROUP BY 1 ORDER BY 1",
    ) == [(2023, 49 * 48), (2024, 49 * 48)]


def _shared_code_text() -> str:
    """The sample with UW-Green Bay's line (8) on Green Bay's code (line 3).

    As the FBI's files hold Las Vegas Metro and a small state agency on
    ``NV00201`` from 2017. The second line comes after the police
    department's, so a loader keeping the file's last line per code drops
    Green Bay.
    """
    lines = SAMPLE.read_text(encoding="latin-1").split("\n")
    assert lines[2][3:10] == "WI00502" and lines[7][3:10] == "WI00507"
    lines[7] = lines[7][:3] + "WI00502" + lines[7][10:]
    return "\n".join(lines)


def test_two_agencies_on_one_code_both_load_and_add_up_to_the_state(
    return_a_warehouse: Callable[[], connection],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-107, DQ-FBI-016 — no line dropped; the police keep the code."""
    from data_ingestion_toolbox.quality.sources import fbi_return_a_agencies_add_up

    from tests.support.return_a_identity import green_bay_owners

    green_bay_owners(monkeypatch)
    summary = load(
        return_a_warehouse,
        [2023],
        fetch=lambda year: _file(_shared_code_text(), year, RELEASE),
    )
    assert summary["failed_years"] == []
    agencies = _rows(
        return_a_warehouse,
        "SELECT DISTINCT subject_code, subject_label, population_denominator::int"
        " FROM silver_fbi.fact_crime_observation"
        " WHERE product_id = 'return_a_property_crime'"
        " AND subject_code LIKE 'WI00502%%' ORDER BY 1",
    )
    assert agencies[0] == ("WI0050200", "GREEN BAY", 105521)
    assert len(agencies) == 2
    assert re.fullmatch(r"WI00502Z[0-9A-Z]", agencies[1][0])
    assert agencies[1][1:] == ("UNIV OF WI: GREEN BAY", 0)
    assert _rows(
        return_a_warehouse,
        "SELECT agency_name FROM silver_fbi.dim_agency_version WHERE ori = %s",
        "WI0050200",
    ) == [("GREEN BAY",)]
    # 49 lines, 49 agencies: every line of the file is one.
    assert _rows(
        return_a_warehouse,
        "SELECT SUM(line_count), SUM(agency_count), SUM(repeated_lines)"
        " FROM control.fbi_return_a_state_total"
        " WHERE product_id = 'return_a_violent_crime'",
    ) == [(49, 49, 0)]

    reader = return_a_warehouse()
    try:
        with reader.cursor() as cursor:
            lines, sums, keeper = fbi_return_a_agencies_add_up(cursor, {})
    finally:
        reader.close()
    assert (lines.result, lines.observed_count) == ("pass", 0)
    # No CDE release is loaded here, so there is no state row to compare.
    assert sums.result == "not_applicable"
    # Green Bay kept its code in every month loaded.
    assert (keeper.result, keeper.observed_count) == ("pass", 0)

    # The rule fails a year whose lines and agencies differ, naming it.
    writer = return_a_warehouse()
    try:
        with writer.cursor() as cursor:
            cursor.execute(
                "UPDATE control.fbi_return_a_state_total SET agency_count = 1"
                " WHERE state_code = 'TX' AND product_id = 'return_a_violent_crime'"
            )
            # And a shared code whose keeper changes agency in some month
            # (as a year where the other line had more residents would).
            cursor.execute(
                "UPDATE silver_fbi.fact_crime_observation"
                " SET subject_label = 'UNIV OF WI: GREEN BAY'"
                " WHERE subject_code = 'WI0050200' AND period = '03-2023'"
            )
            lines, _, keeper = fbi_return_a_agencies_add_up(cursor, {})
        writer.rollback()
    finally:
        writer.close()
    assert lines.result == "fail"
    # The counter no longer matches the facts either (they still hold 49).
    assert lines.evidence == [
        "return_a_violent_crime TX 2023: 3 lines, 1 agencies, 0 repeated, 0 dropped",
        "return_a_violent_crime 2023: counted 47 agencies and 16218 offenses"
        " when loaded, the facts now hold 49 and 16218",
    ]
    assert keeper.result == "warn"
    assert keeper.evidence == ["WI0050200: GREEN BAY / UNIV OF WI: GREEN BAY"]


#: The fixture's July to December 2023 Wisconsin months are on file as not
#: reported; give each the value six months earlier.
_SECOND_HALF = """
    UPDATE silver_fbi.fact_crime_observation AS late
       SET value = early.value, value_status = early.value_status
      FROM silver_fbi.fact_crime_observation AS early
     WHERE late.product_id = 'summarized_violent_crime'
       AND late.measure_id = 'V:offense:absolute_total'
       AND late.subject_type = 'state' AND late.subject_code = 'WI'
       AND late.period_start BETWEEN DATE '2023-07-01' AND DATE '2023-12-31'
       AND early.product_id = late.product_id
       AND early.release_key = late.release_key
       AND early.measure_id = late.measure_id
       AND early.subject_type = late.subject_type
       AND early.subject_code = late.subject_code
       AND early.period_start = late.period_start - INTERVAL '6 months'
"""


def test_a_state_far_from_the_cde_row_is_named(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-107, DQ-FBI-016 — a state's agencies are held to the CDE's whole-year state row."""
    from data_ingestion_toolbox.quality.sources import fbi_return_a_agencies_add_up

    captured = fbi_release.persist_fixture_release(return_a_warehouse)
    fbi_release.run_pipeline(return_a_warehouse, captured)
    load(return_a_warehouse, [2023], fetch=_fetch)
    ours = _rows(
        return_a_warehouse,
        "SELECT reported_offenses FROM control.fbi_return_a_state_total"
        " WHERE product_id = 'return_a_violent_crime' AND state_code = 'WI'",
    )[0][0]
    cde_sql = (
        "SELECT COUNT(DISTINCT period_start), SUM(value)"
        " FROM silver_fbi.fact_crime_observation"
        " WHERE product_id = 'summarized_violent_crime'"
        " AND measure_id = 'V:offense:absolute_total'"
        " AND subject_type = 'state' AND subject_code = 'WI'"
        " AND value_status = 'reported'"
        " AND period_start BETWEEN DATE '2023-01-01' AND DATE '2023-12-31'"
    )
    session = return_a_warehouse()
    try:
        with session.cursor() as cursor:
            # The CDE fixture holds January to June 2023 only: a part year is
            # not a total, so Wisconsin is not compared.
            cursor.execute(cde_sql)
            assert cursor.fetchone()[0] == 6
            _, sums, _ = fbi_return_a_agencies_add_up(cursor, {})
            assert sums.result == "not_applicable"
            # The same six months again as July to December make a whole year
            # (in this transaction only).
            cursor.execute(_SECOND_HALF)
            assert cursor.rowcount == 6
            cursor.execute(cde_sql)
            months, cde = cursor.fetchone()
            _, sums, _ = fbi_return_a_agencies_add_up(cursor, {})
        session.rollback()
    finally:
        session.close()
    assert months == 12
    # The sample holds three Wisconsin counties, not the whole state, so its
    # agencies fall far short of the state row.
    assert ours < cde * Decimal("0.9")
    assert sums.result == "fail"
    # 2023 is the newest loaded year: its file and CDE dates lead (12-28).
    assert sums.evidence[0].startswith("newest year 2023: master file downloaded 2")
    assert ", CDE refreshed 2026-08-15; " in sums.evidence[0]
    assert sums.evidence[1:] == [
        f"return_a_violent_crime WI 2023: agencies sum to {ours}, the CDE state"
        f" row to {cde:.0f} ({ours - cde:+.0f}, {100 * (cde - ours) / cde:.1f}%)"
    ]


def _v1_agencies(records, owners):  # noqa: ANN001, ANN202
    """``_agencies`` as parser contract v1 had it: the file's last line per code."""
    return sorted(
        {record.ori: record for record in records.kept}.values(), key=lambda r: r.ori
    )


def test_a_v1_warehouse_is_repaired_by_rereading_the_stored_file_offline(
    return_a_warehouse: Callable[[], connection],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-107, ETL-122 — a real v1 load, then `--from-stored`: no download, the dropped agency back."""
    from data_ingestion_toolbox.fbi_ucr.return_a import load as load_module

    from tests.support.return_a_identity import green_bay_owners

    green_bay_owners(monkeypatch)
    contract = load_module.PARSER_VERSION
    with monkeypatch.context() as v1:
        v1.setattr(load_module, "PARSER_VERSION", "fbi-return-a-v1")
        v1.setattr(load_module.identity, "reserve", lambda cursor: [])
        v1.setattr(load_module, "_agencies", _v1_agencies)
        load(
            return_a_warehouse,
            [2023],
            fetch=lambda year: _file(_shared_code_text(), year, RELEASE),
        )
    # As v1 left it: Green Bay's code holds the campus police, Green Bay is gone.
    assert _rows(
        return_a_warehouse,
        "SELECT DISTINCT subject_code, subject_label"
        " FROM silver_fbi.fact_crime_observation"
        " WHERE product_id = 'return_a_property_crime'"
        " AND subject_code LIKE 'WI00502%%'",
    ) == [("WI0050200", "UNIV OF WI: GREEN BAY")]
    assert _rows(
        return_a_warehouse,
        "SELECT agency_name FROM silver_fbi.dim_agency_version WHERE ori = %s",
        "WI0050200",
    ) == [("UNIV OF WI: GREEN BAY",)]

    # Recreate the pre-upgrade columns, including the wrong assignment
    # on line 8, then run the real rerunnable schema twice.
    from data_ingestion_toolbox.fbi_ucr.schema import DDL_FILES

    writer = return_a_warehouse()
    try:
        with writer.cursor() as cursor:
            cursor.execute("""
                ALTER TABLE silver_fbi.return_a_source_row RENAME COLUMN ori7 TO ori;
                UPDATE silver_fbi.return_a_source_row SET ori = ori || '00';
                ALTER TABLE silver_fbi.return_a_source_row ADD COLUMN
                    parser_contract_version TEXT NOT NULL DEFAULT 'fbi-return-a-v1';
                ALTER TABLE control.fbi_return_a_year DROP COLUMN parser_contract;
            """)
            for _ in range(2):
                cursor.execute(DDL_FILES[0].read_text(encoding="utf-8"))
        writer.commit()
    finally:
        writer.close()
    evidence_sql = """
        SELECT capture_id, retrieved_at, payload_checksum, source_revision,
               payload_schema_version FROM raw_capture.response_capture
         ORDER BY capture_id
    """
    before = _rows(return_a_warehouse, evidence_sql)
    requests = "SELECT COUNT(*) FROM control.ingestion_request"
    request_count = _rows(return_a_warehouse, requests)
    [(original_id,)] = _rows(
        return_a_warehouse,
        "SELECT capture_id FROM control.fbi_return_a_year WHERE data_year = 2023",
    )
    assert _rows(
        return_a_warehouse,
        "SELECT source_row_index, ori7 FROM silver_fbi.return_a_source_row "
        "WHERE capture_id = %s AND ori7 = 'WI00502'",
        original_id,
    ) == [(8, "WI00502")]
    stored = load_module.stored_files(return_a_warehouse)
    reread = load(return_a_warehouse, [2023], fetch=stored)
    (year,) = reread["years"]
    # Green Bay's 72 rows (2 products x 12 months x 2 measures, plus 24
    # participation) replace the campus police's under its code; the campus
    # police's 72 arrive under a marked code. Nothing else is written.
    assert (year["status"], year["inserted"], year["updated"], year["deleted"]) == (
        "loaded",
        72,
        72,
        0,
    )
    assert reread["published"] is True
    agencies = _rows(
        return_a_warehouse,
        "SELECT DISTINCT subject_code, subject_label"
        " FROM silver_fbi.fact_crime_observation"
        " WHERE product_id = 'return_a_property_crime'"
        " AND subject_code LIKE 'WI00502%%' ORDER BY 1",
    )
    assert agencies[0] == ("WI0050200", "GREEN BAY")
    assert agencies[1][1] == "UNIV OF WI: GREEN BAY"
    assert _rows(
        return_a_warehouse,
        "SELECT agency_name FROM silver_fbi.dim_agency_version WHERE ori = %s",
        "WI0050200",
    ) == [("GREEN BAY",)]
    assert _rows(
        return_a_warehouse,
        "SELECT DISTINCT parser_contract_version"
        " FROM silver_fbi.dim_ucr_dataset_release"
        " WHERE product_id LIKE 'return_a_%%'",
    ) == [(contract,)]
    assert _rows(
        return_a_warehouse,
        "SELECT capture_id, loaded.parser_contract, capture.payload_schema_version, capture.source_revision"
        " FROM control.fbi_return_a_year AS loaded"
        " JOIN raw_capture.response_capture AS capture USING (capture_id)",
    ) == [(original_id, contract, "fbi-return-a-v1", RELEASE)]
    assert _rows(
        return_a_warehouse,
        "SELECT DISTINCT source.source_row_index, source.ori7, fact.subject_code "
        "FROM silver_fbi.return_a_source_row AS source "
        "JOIN silver_fbi.fact_crime_observation AS fact USING (capture_id, source_row_index) "
        "WHERE source.capture_id = %s AND source.ori7 = 'WI00502' ORDER BY 1",
        original_id,
    ) == [(3, "WI00502", "WI0050200"), (8, "WI00502", "WI00502ZL")]

    # An existing line and one first interpreted by the replay both
    # describe the same original capture run, even after a later backfill.
    assert _rows(
        return_a_warehouse,
        "SELECT COUNT(*) FROM silver_fbi.return_a_source_row AS source "
        "JOIN raw_capture.response_capture AS capture USING (capture_id) "
        "WHERE source.capture_id = %s AND source.run_id <> capture.run_id",
        original_id,
    ) == [(0,)]

    def no_payload(*args):
        pytest.fail("unchanged stored replay read bytes")

    monkeypatch.setattr(load_module, "load_captured_payload", no_payload)
    again = load(return_a_warehouse, [2023], fetch=stored)
    assert [item["status"] for item in again["years"]] == ["already_loaded"]
    assert again["published"] is False
    assert _rows(return_a_warehouse, evidence_sql) == before
    assert _rows(return_a_warehouse, requests) == request_count
    # A year with nothing stored fails like a refused download.
    with pytest.raises(load_module.YearsFailed, match="no stored Return A file"):
        load(return_a_warehouse, [2022], fetch=stored)


def test_a_year_loaded_after_the_release_was_published_is_published_on_retry(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-122 — a run stopped between loading and publishing is finished by the next."""
    load(return_a_warehouse, [2023], fetch=_fetch)
    # As if the year had been loaded and the run stopped before publishing.
    writer = return_a_warehouse()
    try:
        with writer.cursor() as cursor:
            cursor.execute(
                "UPDATE control.fbi_return_a_year"
                " SET loaded_at = NOW() + INTERVAL '1 hour'"
            )
        writer.commit()
    finally:
        writer.close()
    retry = load(return_a_warehouse, [2023], fetch=_fetch)
    assert [item["status"] for item in retry["years"]] == ["already_loaded"]
    assert retry["published"] is True


def test_a_year_with_one_agency_twice_and_different_figures_is_stopped(
    return_a_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-107 — two versions of one agency stop the year; its earlier rows stay."""
    load(return_a_warehouse, [2023], fetch=_fetch)
    facts = sorted(_rows(return_a_warehouse, _FACT_STATE))
    lines = SAMPLE.read_text(encoding="latin-1").split("\n")
    green_bay = lines[2]
    position = 305 + 17 + 2 * 28 * 5 + 3
    digit = green_bay[position]
    other = (
        green_bay[:position]
        + ("1" if digit != "1" else "2")
        + green_bay[position + 1 :]
    )
    revised = "\n".join([*lines[:3], other, *lines[3:]])
    stopped = load(
        return_a_warehouse,
        [2023],
        fetch=lambda year: _file(revised, year, "2026-09-01"),
    )
    (year,) = stopped["years"]
    assert (year["status"], stopped["failed_years"]) == ("load_failed", [2023])
    assert "appear twice with different figures" in year["error"]
    assert "WI00502 'GREEN BAY': line 3" in year["error"]
    assert sorted(_rows(return_a_warehouse, _FACT_STATE)) == facts


def test_american_canyon_reconciles_only_current_decisions(
    return_a_warehouse: Callable[[], connection],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-107, ETL-122, DQ-FBI-016 — replay, revision and missing evidence."""
    from data_ingestion_toolbox.fbi_ucr.return_a import load as loader
    from data_ingestion_toolbox.quality.sources import fbi_return_a_agencies_add_up

    pair = SAMPLE.with_name("reta-2023-american-canyon.txt").read_text(
        encoding="latin-1"
    )
    blank, report = pair.splitlines()
    placeholder, agency = iter_records(pair)
    # Exact repeats are counted separately even when it is the blank that repeats.
    first = "\n".join([blank, report, blank])
    load(return_a_warehouse, [2023], fetch=lambda year: _file(first, year, RELEASE))
    facts = sorted(_rows(return_a_warehouse, _FACT_STATE))
    assert len(facts) == 72
    assert {row[4] for row in facts} == {2}
    assert _rows(
        return_a_warehouse,
        "SELECT source_row_index, line_checksum FROM silver_fbi.return_a_source_row",
    ) == [(2, agency.line_sha256)]
    current = """
        SELECT d.source_row_index, d.line_checksum, d.covered_by,
               d.kept_row_index, d.kept_checksum, d.kept_covered_by,
               d.reason, d.xmin::text
          FROM control.fbi_return_a_dropped_line AS d
          JOIN control.fbi_return_a_year AS y
            USING (capture_id, data_year, parser_contract)
    """
    (evidence,) = _rows(return_a_warehouse, current)
    assert evidence[:-1] == (
        3,
        placeholder.line_sha256,
        "CA02809",
        2,
        agency.line_sha256,
        None,
        "reporting",
    )
    assert (
        _rows(
            return_a_warehouse,
            "SELECT line_count, repeated_lines, agency_count"
            " FROM control.fbi_return_a_state_total WHERE state_code = 'CA'",
        )
        == [(3, 1, 1)] * 2
    )

    # A forced replay preserves both decision and fact versions.
    with monkeypatch.context() as forced:
        forced.setattr(loader, "unchanged", lambda *args: False)
        result = load(
            return_a_warehouse, [2023], fetch=loader.stored_files(return_a_warehouse)
        )
    assert result["years"][0]["status"] == "loaded"
    assert _rows(return_a_warehouse, current) == [evidence]
    assert sorted(_rows(return_a_warehouse, _FACT_STATE)) == facts

    # Reorder the agency, then reinterpret that capture. All three decisions
    # remain inspectable. Only one can explain a drop in the current ledger.
    revised = "\n".join([report, blank])
    load(
        return_a_warehouse,
        [2023],
        fetch=lambda year: _file(revised, year, "2026-09-01"),
    )
    with monkeypatch.context() as revision:
        revision.setattr(loader, "PARSER_VERSION", "test-next-contract")
        load(return_a_warehouse, [2023], fetch=loader.stored_files(return_a_warehouse))
    (latest,) = _rows(return_a_warehouse, current)
    assert latest[:-1] == (
        2,
        placeholder.line_sha256,
        "CA02809",
        1,
        agency.line_sha256,
        None,
        "reporting",
    )
    assert sorted(_rows(return_a_warehouse, _FACT_STATE)) == facts
    writer = return_a_warehouse()
    try:
        with writer.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM control.fbi_return_a_dropped_line")
            assert cursor.fetchone() == (3,)
            assert fbi_return_a_agencies_add_up(cursor, {})[0].result == "pass"
            cursor.execute(
                "DELETE FROM control.fbi_return_a_dropped_line"
                " WHERE parser_contract = 'test-next-contract'"
            )
            counts = fbi_return_a_agencies_add_up(cursor, {})[0]
            assert (counts.result, counts.observed_count) == ("fail", 2)
            assert all(
                "CA 2023: 2 lines, 1 agencies, 0 repeated, 0 dropped" in line
                for line in counts.evidence
            )
    finally:
        writer.rollback()
        writer.close()


def test_an_existing_nebraska_version_gets_its_state_on_reread(
    return_a_warehouse: Callable[[], connection],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-107, ETL-122 — rows written with the NB letters are corrected, not left stale."""
    from data_ingestion_toolbox.fbi_ucr.return_a import load as load_module

    # The sample's Brown County sheriff as a Nebraska line: numeric 26, ORI NB.
    lines = SAMPLE.read_text(encoding="latin-1").split("\n")
    text = "\n".join(
        line[:1] + "26NB" + line[5:] if line[3:10] == "WI00500" else line
        for line in lines
    )
    fetch = lambda year: _file(text, year, RELEASE)  # noqa: E731
    version_sql = (
        "SELECT v.state_name, a.state_code FROM silver_fbi.dim_agency_version v"
        " JOIN silver_fbi.dim_agency a USING (ori) WHERE v.ori = 'NB0050000'"
    )
    # As the warehouse holds them today: looked up by the NB letters, which
    # the state contract does not know, under the earlier contract.
    with monkeypatch.context() as earlier:
        earlier.setattr(load_module, "PARSER_VERSION", "fbi-return-a-v4-owners-1")
        earlier.setattr(load_module, "contract_state", lambda record: record.state_code)
        load(return_a_warehouse, [2023], fetch=fetch)
    assert _rows(return_a_warehouse, version_sql) == [(None, "NB")]
    stale = _rows(
        return_a_warehouse,
        "SELECT xmin::text FROM silver_fbi.dim_agency_version WHERE ori <> 'NB0050000'",
    )

    load(return_a_warehouse, [2023], fetch=load_module.stored_files(return_a_warehouse))
    assert _rows(return_a_warehouse, version_sql) == [("Nebraska", "NE")]
    # Only the version whose state changed was rewritten (CHURN RULE).
    assert (
        _rows(
            return_a_warehouse,
            "SELECT xmin::text FROM silver_fbi.dim_agency_version"
            " WHERE ori <> 'NB0050000'",
        )
        == stale
    )
