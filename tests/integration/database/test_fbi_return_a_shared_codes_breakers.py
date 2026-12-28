"""Return A identity, publication and reconciliation across real warehouse joins.

Covers: ETL-107, ETL-122

"""

from __future__ import annotations

import json
from contextlib import closing
from decimal import Decimal

import pytest

from data_ingestion_toolbox.fbi_ucr.return_a import load
from data_ingestion_toolbox.fbi_ucr.return_a.layout import MONTH_LENGTH
from data_ingestion_toolbox.quality.sources import fbi_return_a_agencies_add_up
from tests.integration.database.test_fbi_return_a_load import (
    RELEASE,
    SAMPLE,
    _file,
    _rows,
)
from tests.support import fbi_release

pytestmark = [pytest.mark.integration, pytest.mark.database]
fbi_warehouse = fbi_release.fbi_warehouse_fixture()

BROWN = "state:55|county:009"
CITY = "WI0050200"
CAMPUS = "WI00502ZL"
CONTRIBUTORS = ["WI0050000", CITY, CAMPUS]


@pytest.fixture
def brown_lines(monkeypatch):
    """Brown County identifies county 005 for the crosswalk. The other two share."""
    from tests.support.return_a_identity import green_bay_owners

    green_bay_owners(monkeypatch)
    lines = {
        row[3:10]: row
        for row in SAMPLE.read_text(encoding="latin-1").splitlines()
        if row
    }
    campus = lines["WI00507"]
    return [lines["WI00500"], lines["WI00502"], campus[:3] + "WI00502" + campus[10:]]


def _load(factory, rows, year=2023):
    text = "\n".join(row[:13] + str(year)[-2:] + row[15:] for row in rows)
    result = load.load(factory, [year], fetch=lambda y: _file(text, y, RELEASE))
    assert result["failed_years"] == [], result["years"]
    assert result["release_key"] == RELEASE
    assert result["years"][0]["status"] == "loaded"


def test_q2_gold_rollup_and_rate_count_the_marked_sibling_once(
    fbi_warehouse, brown_lines
):
    """Covers: ETL-107 — February has 50 sheriff, 106 city and 2 campus offenses and zero campus residents."""
    _load(fbi_warehouse, brown_lines)
    assert _rows(
        fbi_warehouse,
        """
        SELECT r.value, r.contributing_oris, r.reporting_agency_count,
               a.offenses, a.covered_population, a.linked_population,
               a.contributing_oris, a.not_loaded_oris, ROUND(a.rate, 4)
          FROM gold_fbi.latest_county_rollup r
          JOIN gold_fbi.latest_county_agency_rate a
            USING (product_id, release_key, geo_id, period, measure_id)
         WHERE product_id = 'return_a_property_crime'
           AND measure_id = 'P:offense:absolute_total'
           AND geo_id = %s AND period = '02-2023'
        """,
        BROWN,
    ) == [
        (
            158,
            CONTRIBUTORS,
            3,
            158,
            205091,
            205091,
            CONTRIBUTORS,
            [],
            round(Decimal(158) * 100000 / 205091, 4),
        )
    ]


def test_q2_api_reports_the_marked_contributor(fbi_warehouse, brown_lines):
    """Covers: ETL-107 — The derived API must serve the same three distinct ORIs and numerator."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from apps.api.services.derived_ratio_service import list_derived_observations

    _load(fbi_warehouse, brown_lines)
    engine = create_engine("postgresql+psycopg2://", creator=fbi_warehouse)
    try:
        with Session(engine) as db:
            page = list_derived_observations(
                db,
                ratio_id="property_crime_county_agency_rate",
                scope="latest",
                release=None,
                filters={"geo_id": BROWN},
                period_start="2023-02-01",
                limit=10,
                offset=0,
            )
    finally:
        engine.dispose()
    (row,) = page.items
    assert row.coverage.contributing_agencies == CONTRIBUTORS
    assert row.coverage.covered_population == "205091"
    assert row.numerator.value == "158"


def test_q2_parquet_keeps_the_agency_join_key(fbi_warehouse, brown_lines, tmp_path):
    """Covers: ETL-107 — Join the exported agency observations to their participation by the full ORI."""
    import duckdb

    from data_ingestion_toolbox.analytics_export import build_catalog, export_datasets
    from data_ingestion_toolbox.analytics_export.reader import PostgresGoldReader
    from data_ingestion_toolbox.analytics_export.registry import dataset

    _load(fbi_warehouse, brown_lines)
    entries = [dataset("fbi.observations"), dataset("fbi.reporting_coverage")]
    result = export_datasets(PostgresGoldReader(fbi_warehouse), tmp_path, entries)
    assert not result.failures
    path = build_catalog(tmp_path, reader_root=tmp_path.as_posix())
    with closing(duckdb.connect(str(path), read_only=True)) as catalog:
        rows = catalog.execute(
            """
            SELECT subject_code, o.subject_label, o.value, c.population
              FROM fbi.observations o
              JOIN fbi.reporting_coverage c
                USING (product_id, release_key, subject_type, subject_code, period)
             WHERE product_id = 'return_a_property_crime'
               AND measure_id = 'P:offense:absolute_total'
               AND period = '02-2023' AND subject_code LIKE 'WI00502%'
             ORDER BY subject_code
            """
        ).fetchall()
    assert rows == [
        (CITY, "GREEN BAY", 106, 105521),
        (CAMPUS, "UNIV OF WI: GREEN BAY", 2, 0),
    ]


def test_q2_existing_directory_key_is_not_reused(fbi_warehouse, brown_lines):
    """Covers: ETL-107 — A key already in the directory must remain separate after the load."""
    with closing(fbi_warehouse()) as writer:
        with writer.cursor() as cursor:
            cursor.execute(
                "INSERT INTO silver_fbi.dim_agency"
                " (ori, state_code, first_seen_release, last_seen_release)"
                " VALUES (%s, 'WI', '2026-08-15', '2026-08-15')",
                (CAMPUS,),
            )
        writer.commit()
    _load(fbi_warehouse, brown_lines)
    (assigned,) = _rows(
        fbi_warehouse,
        "SELECT DISTINCT subject_code FROM silver_fbi.fact_crime_observation"
        " WHERE subject_label = 'UNIV OF WI: GREEN BAY'",
    )
    assert assigned[0] not in (CITY, CAMPUS)
    assert _rows(
        fbi_warehouse,
        "SELECT COUNT(*) FROM silver_fbi.dim_agency WHERE ori LIKE 'WI00502%%'",
    ) == [(3,)]


def _version(factory):
    (version,) = _rows(
        factory,
        """
        SELECT v.agency_name, v.agency_type, c.endpoint, v.evidence_capture_id,
               v.attribute_checksum, v.xmin::text
          FROM silver_fbi.dim_agency_version v
          JOIN raw_capture.response_capture c ON c.capture_id = v.evidence_capture_id
         WHERE v.ori = %s AND v.release_key = %s
        """,
        CITY,
        RELEASE,
    )
    return version


def test_q4_same_year_replay_repairs_last_line_wins(
    fbi_warehouse, brown_lines, monkeypatch
):
    """Covers: ETL-107 — Replay genuine last-line selection and verify the repaired name and evidence."""

    def last_per_ori(records, owners):
        by_ori = {r.ori: r for r in records.kept}
        return [by_ori[key] for key in sorted(by_ori)]

    with monkeypatch.context() as legacy:
        legacy.setattr(load, "PARSER_VERSION", "fbi-return-a-v1")
        legacy.setattr(load.identity, "reserve", lambda cursor: [])
        legacy.setattr(load, "_agencies", last_per_ori)
        legacy.setattr(load, "_record_state_totals", lambda *args: None)
        _load(fbi_warehouse, brown_lines)
    before = _version(fbi_warehouse)
    assert before[0] == "UNIV OF WI: GREEN BAY"
    assert (
        _rows(
            fbi_warehouse,
            "SELECT ori FROM silver_fbi.dim_agency WHERE ori = %s",
            CAMPUS,
        )
        == []
    )

    replay = load.load(fbi_warehouse, [2023], fetch=load.stored_files(fbi_warehouse))
    (year,) = replay["years"]
    assert (year["inserted"], year["updated"], year["deleted"]) == (72, 72, 0)
    after = _version(fbi_warehouse)
    assert after[:3] == ("GREEN BAY", "City", load.object_key(2023))
    assert after[3] == before[3] and after[4] != before[4]
    assert _rows(
        fbi_warehouse,
        "SELECT capture_id FROM control.fbi_return_a_year"
        " WHERE release_key = %s AND data_year = 2023",
        RELEASE,
    ) == [(after[3],)]


def test_q4_another_year_cannot_rename_the_version(fbi_warehouse, brown_lines):
    """Covers: ETL-107 — The first year's name and evidence survive a later load of an older year."""
    _load(fbi_warehouse, brown_lines)
    before = _version(fbi_warehouse)
    assert before[0] == "GREEN BAY"
    brown_lines[1] = brown_lines[1].replace("GREEN BAY", "OLD LABEL", 1)
    _load(fbi_warehouse, brown_lines, year=2022)
    assert _version(fbi_warehouse) == before
    assert _rows(
        fbi_warehouse,
        "SELECT DISTINCT subject_label FROM silver_fbi.fact_crime_observation"
        " WHERE subject_code = %s AND period = '02-2022'",
        CITY,
    ) == [("OLD LABEL",)]


def test_q4_same_year_type_correction_updates_evidence(fbi_warehouse, brown_lines):
    """Covers: ETL-107 — A change to population group alone must correct the version's agency type."""
    _load(fbi_warehouse, brown_lines)
    before = _version(fbi_warehouse)
    assert before[1] == "City"
    city = brown_lines[1]
    brown_lines[1] = city[:10] + "9B" + city[12:]
    _load(fbi_warehouse, brown_lines)
    after = _version(fbi_warehouse)
    assert after[:3] == ("GREEN BAY", "County", load.object_key(2023))
    assert after[3] != before[3]


def test_q6_sql_excludes_unmatched_months(fbi_warehouse, brown_lines):
    """Covers: ETL-107 — Run the real state aggregation with six identical months and six missing ones."""
    captured = fbi_release.persist_fixture_release(fbi_warehouse)
    fbi_release.run_pipeline(fbi_warehouse, captured)
    path = SAMPLE.parents[1] / "summarized_state_WI_V.json"
    document = json.loads(path.read_text(encoding="utf-8"))
    published = document["offenses"]["actuals"]["Wisconsin Offenses"]
    half = [published[f"{month:02d}-2023"] for month in range(1, 7)]
    city = brown_lines[1]
    for index, value in enumerate(half * 2):
        start = 462 + index * MONTH_LENGTH
        city = city[:start] + f"{value:05d}" + "0" * 135 + city[start + 140 :]
    _load(fbi_warehouse, [city])
    assert _rows(
        fbi_warehouse,
        "SELECT COUNT(DISTINCT period_start), SUM(value)"
        " FROM silver_fbi.fact_crime_observation"
        " WHERE product_id = 'summarized_violent_crime' AND subject_type = 'state'"
        " AND subject_code = 'WI' AND measure_id = 'V:offense:absolute_total'"
        " AND value_status = 'reported' AND EXTRACT(YEAR FROM period_start) = 2023",
    ) == [(6, 8742)]
    with closing(fbi_warehouse()) as reader, reader.cursor() as cursor:
        _, sums, _ = fbi_return_a_agencies_add_up(cursor, {})
    assert sums.result in ("not_applicable", "pass"), sums.evidence


def test_q6_missing_agency_facts_cannot_pass_reconciliation(fbi_warehouse, brown_lines):
    """Covers: ETL-107 — An intact state counter must not conceal the loss of a marked agency's facts."""
    _load(fbi_warehouse, brown_lines)
    with closing(fbi_warehouse()) as writer, writer.cursor() as cursor:
        cursor.execute(
            "DELETE FROM silver_fbi.fact_crime_observation"
            " WHERE product_id = 'return_a_property_crime' AND subject_code = %s",
            (CAMPUS,),
        )
        assert cursor.rowcount == 24
        counts, sums, _ = fbi_return_a_agencies_add_up(cursor, {})
        writer.rollback()
    assert "fail" in (counts.result, sums.result)


def test_marked_allocation_is_permanent_when_the_city_is_absent(
    fbi_warehouse, brown_lines
):
    """Covers: ETL-107 — a lone sibling keeps its allocation across revisions."""
    _load(fbi_warehouse, brown_lines)
    _load(fbi_warehouse, brown_lines[2:], year=2022)
    assert _rows(
        fbi_warehouse,
        """
        SELECT DISTINCT subject_code FROM silver_fbi.fact_crime_observation
        WHERE period = '02-2022' AND product_id = 'return_a_property_crime'
    """,
    ) == [(CAMPUS,)]
    assert _rows(
        fbi_warehouse,
        """
        SELECT ori FROM control.fbi_return_a_agency_code
        WHERE canonical_name = 'GREEN BAY'
    """,
    ) == [(CITY,)]
    with closing(fbi_warehouse()) as reader, reader.cursor() as cursor:
        _, _, owners = fbi_return_a_agencies_add_up(cursor, {})
    assert owners.result == "warn"
    assert f"{CITY}: owner absent in 2022" in owners.evidence
