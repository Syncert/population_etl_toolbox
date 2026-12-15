"""Real PostgreSQL FBI UCR capture-to-gold deployment contract."""

from __future__ import annotations

import json
from decimal import Decimal
from dataclasses import replace
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from psycopg2.extensions import connection
from sqlalchemy.dialects import postgresql

from data_ingestion_toolbox.fbi_ucr.gold_fbi.publisher import (
    FbiPublicationError,
    publish_release,
)
from data_ingestion_toolbox.fbi_ucr.silver_fbi.replay import (
    FbiReplayError,
    load_captured_slices,
    replay_captured_run,
    replay_slices,
)
from data_ingestion_toolbox.glossary.harvest import Publisher, harvest_publisher
from tests.support import fbi_release
from tests.support.capture_seed import delete_geography, seed_geography
from data_ingestion_toolbox.fbi_ucr.metadata import load_latest_accepted_release
from data_ingestion_toolbox.fbi_ucr.registry import ALL_PRODUCTS
from data_ingestion_toolbox.sql.fbi_queries import build_county_mapping_evidence_query
from data_ingestion_toolbox.fbi_ucr.registry import (
    SUMMARIZED_VIOLENT_CRIME as PRODUCT_V,
)
from tests.support.fbi_release import (
    OBSERVATIONS_PER_SUBJECT,
    PERIODS,
    PRODUCT,
    agency_directory_endpoint,
)

pytestmark = [pytest.mark.integration, pytest.mark.database]

FIXTURE_DIR = Path(__file__).resolve().parents[2] / "fixtures" / "fbi_ucr"

_slice_fixtures = fbi_release.slice_fixtures
_persist_fixture_release = fbi_release.persist_fixture_release
_run_pipeline = fbi_release.run_pipeline


@pytest.fixture
def fbi_warehouse(
    postgres_connection_factory: Callable[[], connection],
) -> Iterator[Callable[[], connection]]:
    """Seed the reviewed geographies and remove all FBI state afterwards."""
    yield from fbi_release.reviewed_warehouse(postgres_connection_factory)


def test_fbi_release_replays_reconciles_and_publishes_idempotently(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ARC-002, DB-003, DB-006 — a full release reaches gold twice."""
    captured = _persist_fixture_release(fbi_warehouse)

    first = _run_pipeline(fbi_warehouse, captured)
    second = _run_pipeline(fbi_warehouse, captured)

    subjects = len(PRODUCT.subjects)
    assert (
        first
        == second
        == (
            subjects * OBSERVATIONS_PER_SUBJECT,
            subjects * OBSERVATIONS_PER_SUBJECT,
        )
    )

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                SELECT subject_type, COUNT(*)
                FROM gold_fbi.crime_observation
                GROUP BY subject_type ORDER BY subject_type
                """
            )
            assert cursor.fetchall() == [
                ("agency", len(PRODUCT.agency_scope) * OBSERVATIONS_PER_SUBJECT),
                ("national", OBSERVATIONS_PER_SUBJECT),
                ("state", OBSERVATIONS_PER_SUBJECT),
            ]
            cursor.execute("SELECT COUNT(*) FROM gold_fbi.reporting_coverage")
            assert cursor.fetchone() == (subjects * PERIODS,)
            cursor.execute(
                "SELECT COUNT(*) FROM control.publisher_ready_event "
                "WHERE source_code = 'FBI_UCR'"
            )
            assert cursor.fetchone()[0] >= 1
    finally:
        reader.close()


def test_same_release_replays_original_scope_after_scope_expansion(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-006, ETL-053 — older captures reconcile their own identities."""
    narrow = replace(PRODUCT, period_start="01-2023", agency_scope=())
    older = _persist_fixture_release(fbi_warehouse, product=narrow)
    _run_pipeline(fbi_warehouse, older, narrow)
    wider = _persist_fixture_release(fbi_warehouse)
    full_count = len(PRODUCT.subjects) * OBSERVATIONS_PER_SUBJECT
    assert _run_pipeline(fbi_warehouse, wider) == (full_count, full_count)

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT to_jsonb(f) FROM silver_fbi.fact_crime_observation f "
                "ORDER BY observation_sk"
            )
            before = cursor.fetchall()
        reader.commit()
        scoped_count = len(narrow.subjects) * 4 * len(narrow.expected_periods)
        assert _run_pipeline(fbi_warehouse, older, narrow) == (
            scoped_count,
            full_count,
        )
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT to_jsonb(f) FROM silver_fbi.fact_crime_observation f "
                "ORDER BY observation_sk"
            )
            assert cursor.fetchall() == before
    finally:
        reader.close()


def test_a_widened_window_leaves_one_relationship_per_agency_area_and_period(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DQ-004, ETL-053 — widening the window never doubles the area filter.

    A reviewed place mapping effective from 2023 bridges the same months
    whatever the product window, so a release over 01-2023..06-2023 and one
    over 01-1990..06-2023 record the place relationship with the same window
    and different geography vintages (the vintage follows the window's first
    year). Only a *strictly* wider window used to supersede, so both rows
    stayed and every 2023 place observation appeared twice in
    `gold_fbi.agency_observation_area_filter`: the 96 duplicates the weekly
    check on the local warehouse reported. Replaying the narrow release after
    the wide one must not double it either.
    """
    from data_ingestion_toolbox.quality.sources import fbi_aggregation_boundary

    narrow = replace(PRODUCT, period_start="01-2023")
    older = _persist_fixture_release(fbi_warehouse, product=narrow)
    _run_pipeline(fbi_warehouse, older, narrow)
    wider = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, wider)

    def area_filter() -> tuple[str, int, int | None]:
        reader = fbi_warehouse()
        try:
            with reader.cursor() as cursor:
                outcome = next(
                    outcome
                    for outcome in fbi_aggregation_boundary(cursor, {})
                    if outcome.object_name == "gold_fbi.agency_observation_area_filter"
                )
                cursor.execute(
                    """
                    SELECT COUNT(*) FROM (
                        SELECT ori, relationship_type, geo_id
                          FROM silver_fbi.agency_geography_relationship AS a
                         WHERE resolution_status = 'resolved'
                           AND EXISTS (
                               SELECT 1
                                 FROM silver_fbi.agency_geography_relationship AS b
                                WHERE b.product_id = a.product_id
                                  AND b.ori = a.ori
                                  AND b.relationship_type = a.relationship_type
                                  AND b.geo_id = a.geo_id
                                  AND b.resolution_status = 'resolved'
                                  AND b.relationship_sk <> a.relationship_sk
                                  AND b.effective_start <= a.effective_end
                                  AND a.effective_start <= b.effective_end
                           )
                    ) AS overlapping
                    """
                )
                return outcome.result, cursor.fetchone()[0], outcome.observed_count
        finally:
            reader.close()

    result, overlapping, rows = area_filter()
    assert (result, overlapping) == ("pass", 0)
    assert rows and rows > 0

    _run_pipeline(fbi_warehouse, older, narrow)
    assert area_filter()[:2] == ("pass", 0)


MIGRATION_035 = "sql/migrations/035_fbi_relationship_equal_window.sql"


def test_migration_035_removes_an_equal_window_duplicate_and_is_safe_to_rerun(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DQ-004, ETL-053 — a warehouse already holding the duplicate is repaired.

    The transform supersedes per product only when a release is replayed, so a
    warehouse that took the duplicate before the fix keeps it until migration
    035 runs. The migration states the transform's statement for every
    product; the two are held to one text here.
    """
    import re

    from data_ingestion_toolbox.fbi_ucr.silver_fbi.transform import (
        SUPERSEDED_RELATIONSHIPS_DELETE,
    )

    sql = (Path(__file__).resolve().parents[3] / MIGRATION_035).read_text(
        encoding="utf-8"
    )
    statement = sql[sql.index("DELETE FROM") :].rstrip().rstrip(";")

    def normalised(text: str) -> str:
        return re.sub(r"\s+", " ", text).strip()

    assert normalised(statement) == normalised(SUPERSEDED_RELATIONSHIPS_DELETE)

    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)
    writer = fbi_warehouse()
    try:
        with writer.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO silver_fbi.agency_geography_relationship (
                    product_id, release_key, ori, relationship_type, geo_id,
                    geo_sk, source_label, resolution_method, resolution_status,
                    confidence_class, reason_code, effective_start,
                    effective_end, geography_vintage, evidence_source,
                    evidence_capture_id, updated_at
                )
                SELECT product_id, release_key, ori, relationship_type, geo_id,
                       geo_sk, source_label, resolution_method,
                       resolution_status, confidence_class, reason_code,
                       effective_start, effective_end, geography_vintage + 1,
                       evidence_source, evidence_capture_id,
                       updated_at - INTERVAL '1 day'
                  FROM silver_fbi.agency_geography_relationship
                 WHERE relationship_type = 'place'
                   AND resolution_status = 'resolved'
                RETURNING relationship_sk
                """
            )
            injected = [row[0] for row in cursor.fetchall()]
            assert injected
            cursor.execute(sql)
            assert cursor.rowcount == len(injected)
            cursor.execute(
                "SELECT COUNT(*) FROM silver_fbi.agency_geography_relationship "
                "WHERE relationship_sk = ANY(%s)",
                (injected,),
            )
            assert cursor.fetchone() == (0,)
            cursor.execute(sql)
            assert cursor.rowcount == 0
        writer.commit()
    finally:
        writer.close()


def test_provider_totals_and_agency_grain_stay_separable(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-012 — provider totals are never mixed with agency reports."""
    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                SELECT subject_type, geography_status, geography_basis,
                       COUNT(DISTINCT subject_code)
                FROM gold_fbi.crime_observation
                GROUP BY 1, 2, 3 ORDER BY 1, 2
                """
            )
            rows = cursor.fetchall()
            assert (
                "national",
                "provider_geo_exact",
                "provider-published national total",
                1,
            ) in rows
            assert (
                "state",
                "provider_geo_exact",
                "provider-published state total",
                1,
            ) in rows
            assert not [row for row in rows if row[0] == "agency" and row[1] != row[1]]
            cursor.execute(
                """
                SELECT DISTINCT geography_basis FROM gold_fbi.crime_observation
                WHERE subject_type = 'agency'
                """
            )
            assert cursor.fetchall() == [
                ("agency-reported for one law-enforcement agency",)
            ]
            cursor.execute(
                """
                SELECT measure_form, counted_entity_basis, unit, COUNT(*)
                FROM gold_fbi.crime_observation
                WHERE subject_type = 'national'
                GROUP BY 1, 2, 3 ORDER BY 1, 2
                """
            )
            assert cursor.fetchall() == [
                ("absolute_total", "clearance", "count", PERIODS),
                ("absolute_total", "offense", "count", PERIODS),
                ("rate", "clearance", "per_100000_population", PERIODS),
                ("rate", "offense", "per_100000_population", PERIODS),
            ]
    finally:
        reader.close()


def test_agency_geography_status_matches_its_reviewed_evidence(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-004 — bridges follow evidence, never an agency name."""
    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                SELECT DISTINCT subject_code, geography_status
                FROM gold_fbi.crime_observation
                WHERE subject_type = 'agency' ORDER BY subject_code
                """
            )
            assert cursor.fetchall() == [
                ("WI0050700", "agency_county_bridged"),
                ("WI0130000", "agency_county_bridged"),
                ("WI0137000", "agency_place_bridged"),
                ("WI0400100", "agency_only"),
                ("WI0540300", "agency_place_bridged"),
                ("WIWSP0000", "agency_only"),
            ]
            cursor.execute(
                """
                SELECT relationship_type, source_label, geo_id,
                       resolution_method, resolution_status, confidence_class
                FROM gold_fbi.agency_geography
                WHERE ori = 'WI0540300' ORDER BY relationship_type, source_label
                """
            )
            assert cursor.fetchall() == [
                # A county established from the provider's label: exact and
                # uniqueness-checked, backed by no review, and published as
                # `derived` so it is distinguishable from the place below,
                # which a reviewed crosswalk establishes (ETL-050).
                (
                    "county",
                    "DANE",
                    "state:55|county:025",
                    "county_label_match",
                    "resolved",
                    "derived",
                ),
                (
                    "county",
                    "ROCK",
                    "state:55|county:105",
                    "county_label_match",
                    "resolved",
                    "derived",
                ),
                (
                    "place",
                    "Edgerton city",
                    "state:55|place:22575",
                    "reviewed_place_crosswalk",
                    "resolved",
                    "reviewed",
                ),
                (
                    "state",
                    "WI",
                    "state:55",
                    "exact_state_code",
                    "resolved",
                    "exact",
                ),
            ]
            cursor.execute(
                """
                SELECT COUNT(*) FROM gold_fbi.agency_geography
                WHERE ori IN ('WI0400100', 'WIWSP0000')
                  AND relationship_type IN ('county', 'place')
                """
            )
            assert cursor.fetchone() == (0,)
            cursor.execute(
                """
                SELECT COUNT(*) FROM silver_ref.bridge_geo_relationship_version
                AS bridge
                JOIN silver_ref.dim_geo_entity AS agency
                  ON agency.geo_sk = bridge.parent_geo_sk
                WHERE agency.geo_type = 'agency'
                """
            )
            assert cursor.fetchone()[0] > 0
    finally:
        reader.close()


def test_county_filter_keeps_agency_grain_and_deduplicates(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-012 — a county filter is never a county total."""
    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                SELECT DISTINCT observation_grain, result_label
                FROM gold_fbi.agency_observation_area_filter
                WHERE filter_geography_type = 'county'
                """
            )
            assert cursor.fetchall() == [
                (
                    "agency",
                    "agency-reported for agencies associated with this county",
                )
            ]
            cursor.execute(
                """
                SELECT COUNT(*), COUNT(DISTINCT observation_sk)
                FROM gold_fbi.agency_observation_area_filter
                WHERE ori = 'WI0540300' AND filter_geography_type = 'county'
                """
            )
            rows, distinct_observations = cursor.fetchone()
            assert rows == 2 * OBSERVATIONS_PER_SUBJECT
            assert distinct_observations == OBSERVATIONS_PER_SUBJECT
            cursor.execute(
                """
                SELECT COUNT(DISTINCT observation_sk)
                FROM gold_fbi.agency_observation_area_filter
                WHERE filter_geo_id = 'state:55|county:025'
                  AND filter_geography_type = 'county'
                """
            )
            dane_observations = cursor.fetchone()[0]
            cursor.execute(
                """
                SELECT COUNT(*) FROM gold_fbi.crime_observation
                WHERE subject_code IN ('WI0130000', 'WI0137000', 'WI0540300')
                """
            )
            assert dane_observations == cursor.fetchone()[0]
    finally:
        reader.close()


def test_ambiguous_county_evidence_is_withheld_from_gold(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-011 — an ambiguous name match never becomes a relationship."""
    writer = fbi_warehouse()
    try:
        with writer.cursor() as cursor:
            seed_geography(
                cursor,
                geo_type="county",
                state_fips="55",
                county_fips="997",
                vintage=2023,
                name="Dane County",
            )
        writer.commit()
    finally:
        writer.close()

    try:
        captured = _persist_fixture_release(fbi_warehouse)
        _run_pipeline(fbi_warehouse, captured)

        reader = fbi_warehouse()
        try:
            with reader.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT resolution_status, geo_id, reason_code
                    FROM silver_fbi.agency_geography_relationship
                    WHERE ori = 'WI0130000' AND relationship_type = 'county'
                    """
                )
                assert cursor.fetchall() == [
                    ("ambiguous", None, "ambiguous_county_name")
                ]
                cursor.execute(
                    """
                    SELECT DISTINCT geography_status
                    FROM silver_fbi.fact_crime_observation
                    WHERE subject_code = 'WI0130000'
                    """
                )
                assert cursor.fetchall() == [("ambiguous",)]
                cursor.execute(
                    """
                    SELECT COUNT(*) FROM gold_fbi.crime_observation
                    WHERE subject_code = 'WI0130000'
                    """
                )
                assert cursor.fetchone() == (0,)
        finally:
            reader.close()
    finally:
        remover = fbi_warehouse()
        try:
            with remover.cursor() as cursor:
                cursor.execute("DELETE FROM silver_fbi.fact_crime_observation")
                cursor.execute("DELETE FROM silver_fbi.agency_geography_relationship")
                delete_geography(cursor, "state:55|county:997")
            remover.commit()
        finally:
            remover.close()


def test_an_unresolved_county_label_is_not_read_as_an_unlabelled_agency(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-050 — a label that resolves nothing says so, not nothing.

    `agency_only` is a fact about the provider: it published no county
    association at all, which is what `NOT SPECIFIED` means in the Agency
    resource. An agency whose county label *was* published and failed to
    resolve read as `agency_only` too, so the one state an operator can act on
    -- a label this normalisation does not reach, a county the reference does
    not hold -- was indistinguishable from the one they cannot.

    Brown County is removed from the reference here because WI0050700 is the
    one fixture agency labelled with it alone, so exactly one agency's
    resolution changes and the rest of the release stays as the other nodes
    assert it.
    """
    writer = fbi_warehouse()
    try:
        with writer.cursor() as cursor:
            delete_geography(cursor, "state:55|county:009")
        writer.commit()
    finally:
        writer.close()

    try:
        captured = _persist_fixture_release(fbi_warehouse)
        _run_pipeline(fbi_warehouse, captured)

        reader = fbi_warehouse()
        try:
            with reader.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT resolution_status, geo_id, confidence_class, reason_code
                    FROM silver_fbi.agency_geography_relationship
                    WHERE ori = 'WI0050700' AND relationship_type = 'county'
                    """
                )
                assert cursor.fetchall() == [
                    ("unresolved", None, "unresolved", "county_label_unmatched")
                ]
                cursor.execute(
                    """
                    SELECT DISTINCT subject_code, geography_status
                    FROM gold_fbi.crime_observation
                    WHERE subject_code IN ('WI0050700', 'WIWSP0000')
                    ORDER BY subject_code
                    """
                )
                assert cursor.fetchall() == [
                    # The provider named a county for this one and it did not
                    # resolve; the label is still there as evidence.
                    ("WI0050700", "agency_county_unresolved"),
                    # The provider named none. Two different facts, two
                    # different statuses.
                    ("WIWSP0000", "agency_only"),
                ]
        finally:
            reader.close()
    finally:
        remover = fbi_warehouse()
        try:
            with remover.cursor() as cursor:
                cursor.execute("DELETE FROM silver_fbi.fact_crime_observation")
                cursor.execute("DELETE FROM silver_fbi.agency_geography_relationship")
                seed_geography(
                    cursor,
                    geo_type="county",
                    state_fips="55",
                    county_fips="009",
                    vintage=2023,
                    name="Brown County",
                )
            remover.commit()
        finally:
            remover.close()


def test_missing_reports_stay_distinct_from_reported_zeros(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-005 — no report and a reported zero are different rows."""
    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                SELECT period, value_status, value, participation_status
                FROM gold_fbi.crime_observation
                WHERE subject_code = 'WI0400100'
                  AND measure_form = 'absolute_total'
                  AND counted_entity_basis = 'offense'
                  AND period IN ('01-2023', '03-2023')
                ORDER BY period
                """
            )
            assert cursor.fetchall() == [
                ("01-2023", "reported", 3, "full_participation"),
                ("03-2023", "not_reported", None, "no_participation"),
            ]
            cursor.execute(
                """
                SELECT COUNT(*) FROM gold_fbi.crime_observation
                WHERE subject_code = 'WI0050700' AND value = 0
                  AND value_status = 'reported'
                """
            )
            assert cursor.fetchone()[0] > 0
    finally:
        reader.close()


def test_every_published_observation_has_a_coverage_interpretation(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-004 — an observation cannot publish without its coverage."""
    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*) FROM silver_fbi.fact_crime_observation AS fact
                LEFT JOIN silver_fbi.fact_reporting_participation AS coverage
                  ON coverage.product_id = fact.product_id
                 AND coverage.release_key = fact.release_key
                 AND coverage.subject_type = fact.subject_type
                 AND coverage.subject_code = fact.subject_code
                 AND coverage.period = fact.period
                WHERE coverage.participation_sk IS NULL
                """
            )
            assert cursor.fetchone() == (0,)
            cursor.execute(
                """
                SELECT COUNT(*) FROM gold_fbi.crime_observation
                WHERE participation_status IS NULL OR coverage_basis IS NULL
                """
            )
            assert cursor.fetchone() == (0,)
    finally:
        reader.close()


def test_reference_dependency_failure_blocks_the_release(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-014 — a release without its reference slice cannot replay."""
    captured = _persist_fixture_release(
        fbi_warehouse, omit=(agency_directory_endpoint("WI"),)
    )

    with pytest.raises(FbiReplayError, match="missing required capture slices"):
        replay_captured_run(
            fbi_warehouse,
            run_id=captured.run_id,
            product=PRODUCT,
            release_key=captured.release_key,
        )

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT complete, status FROM control.fbi_ucr_release "
                "WHERE run_id = %s",
                (str(captured.run_id),),
            )
            assert cursor.fetchone() == (False, "quarantined")
            cursor.execute("SELECT COUNT(*) FROM gold_fbi.crime_observation")
            assert cursor.fetchone() == (0,)
    finally:
        reader.close()


def test_unreconciled_release_cannot_publish(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-014 — publication requires a reconciled silver release."""
    captured = _persist_fixture_release(fbi_warehouse)

    with pytest.raises(FbiPublicationError, match="not reconciled"):
        publish_release(
            fbi_warehouse,
            run_id=captured.run_id,
            product_id=PRODUCT.product_id,
            release_key=captured.release_key,
        )


def test_changed_revision_is_retained_and_latest_selection_projects_it(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-013, DB-022 — a revised release keeps both refresh dates."""
    first = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, first)
    revised = _persist_fixture_release(
        fbi_warehouse, national_fixture="summarized_national_V_revised"
    )
    _run_pipeline(fbi_warehouse, revised)

    assert revised.release_key != first.release_key

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                SELECT release_key, status FROM silver_fbi.dim_ucr_dataset_release
                ORDER BY release_key
                """
            )
            assert cursor.fetchall() == [
                (first.release_key, "published"),
                (revised.release_key, "published"),
            ]
            cursor.execute(
                """
                SELECT DISTINCT release_key FROM gold_fbi.latest_release_observation
                """
            )
            assert cursor.fetchall() == [(revised.release_key,)]
            cursor.execute(
                """
                SELECT release_key, value FROM gold_fbi.crime_observation
                WHERE subject_type = 'national' AND period = '01-2023'
                  AND measure_form = 'absolute_total'
                  AND counted_entity_basis = 'offense'
                ORDER BY release_key
                """
            )
            values = cursor.fetchall()
            assert [row[0] for row in values] == [
                first.release_key,
                revised.release_key,
            ]
            assert values[1][1] == values[0][1] + 25
    finally:
        reader.close()


def test_release_replays_from_stored_bytes_with_no_provider_access(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-040 — replay reads durable captures, never the provider."""
    captured = _persist_fixture_release(fbi_warehouse)

    slices = load_captured_slices(fbi_warehouse, run_id=captured.run_id)
    result = replay_slices(PRODUCT, slices, release_key=captured.release_key)

    assert set(slices) == set(_slice_fixtures())
    assert result.observations
    assert not result.quarantined


def test_publisher_keeps_one_row_per_measure_across_published_releases(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ARC-001 — a second published release adds no publisher row.

    The publisher view once grouped by release key, so a second published
    release doubled every measure. The glossary harvest upserts on
    (source_code, source_object_key) and failed outright -- and because
    ``harvest_all_publishers`` isolates each publisher, the FBI catalog stopped
    following the warehouse without failing the DAG.
    """
    first = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, first)
    revised = _persist_fixture_release(
        fbi_warehouse, national_fixture="summarized_national_V_revised"
    )
    _run_pipeline(fbi_warehouse, revised)

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*), COUNT(DISTINCT source_object_key),
                       COUNT(DISTINCT source_watermark)
                FROM gold_fbi.metric_publisher
                """
            )
            total, distinct_keys, watermarks = cursor.fetchone()
            assert total == distinct_keys
            assert watermarks == 1
            cursor.execute(
                "SELECT DISTINCT source_watermark FROM gold_fbi.metric_publisher"
            )
            assert cursor.fetchall() == [(revised.release_key,)]
    finally:
        reader.close()

    assert harvest_publisher(fbi_warehouse, Publisher("gold_fbi")) == 4


def test_publisher_contract_exposes_measure_identity(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ARC-001 — the publisher view owns no shared glossary objects."""
    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                SELECT source_code, source_object_key, units,
                       aggregation_characteristic, valid_time_grains,
                       physical_lineage
                FROM gold_fbi.metric_publisher
                ORDER BY source_object_key
                """
            )
            rows = cursor.fetchall()
            assert {row[0] for row in rows} == {"FBI_UCR"}
            assert {row[1] for row in rows} == {
                f"{PRODUCT.product_id}:{PRODUCT.measure_id(basis, form)}"
                for basis in ("offense", "clearance")
                for form in ("absolute_total", "rate")
            }
            characteristics = {row[1]: row[3] for row in rows}
            assert (
                characteristics[f"{PRODUCT.product_id}:V:offense:absolute_total"]
                == "additive_within_subject"
            )
            assert characteristics[f"{PRODUCT.product_id}:V:offense:rate"] == (
                "non_additive"
            )
            assert all(row[4] == ["MONTHLY"] for row in rows)
            assert all(
                json.loads(json.dumps(row[5]))["schema"] == "gold_fbi" for row in rows
            )
    finally:
        reader.close()


def _counts(connection_factory: Callable[[], connection]) -> dict[str, list[tuple]]:
    reader = connection_factory()
    try:
        with reader.cursor() as cursor:
            counts: dict[str, list[tuple]] = {}
            for name, sql in {
                "releases": """
                    SELECT product_id, COUNT(*) FROM silver_fbi.dim_ucr_dataset_release
                    GROUP BY product_id ORDER BY product_id
                """,
                "facts": """
                    SELECT product_id, COUNT(*) FROM silver_fbi.fact_crime_observation
                    GROUP BY product_id ORDER BY product_id
                """,
                "revisions": """
                    SELECT product_id, COUNT(*) FROM silver_fbi.observation_revision
                    GROUP BY product_id ORDER BY product_id
                """,
                "measures": """
                    SELECT product_id, offense_code, array_agg(DISTINCT measure_id
                           ORDER BY measure_id)
                    FROM gold_fbi.crime_observation
                    GROUP BY product_id, offense_code ORDER BY product_id
                """,
            }.items():
                cursor.execute(sql)
                counts[name] = cursor.fetchall()
            return counts
    finally:
        reader.close()


def test_fbi_fixture_reuses_existing_geographies_without_capture_residue(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-024 — reused reference identities create no orphan capture graphs."""
    query = """
        SELECT (SELECT COUNT(*) FROM raw_capture.response_capture),
               (SELECT COUNT(*) FROM control.ingestion_run),
               (SELECT COUNT(*) FROM control.ingestion_request),
               (SELECT COUNT(*) FROM silver_ref.dim_geo_entity_version)
    """
    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(query)
            before = cursor.fetchone()
        assert fbi_release.seed_reviewed_geographies(fbi_warehouse) == set(
            fbi_release.SEEDED_GEO_IDS
        )
        with reader.cursor() as cursor:
            cursor.execute(query)
            assert cursor.fetchone() == before
    finally:
        reader.close()


def test_county_rollup_retains_reported_zero_and_partial_coverage(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-053 — missing reports stay absent; a reported zero stays zero.

    The roll-up is stored at publication, so each silver edit below is
    followed by the refresh a publication runs.
    """
    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)
    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                UPDATE silver_fbi.fact_crime_observation
                SET value = NULL, value_status = 'not_reported'
                WHERE period = '01-2023' AND subject_type = 'agency'
                  AND measure_id = 'V:offense:absolute_total'
                """
            )
            query = """
                SELECT value, contributing_oris, reporting_agency_count,
                       mapped_agency_count, includes_multi_county_agency
                FROM gold_fbi.latest_county_rollup
                WHERE geo_id = 'state:55|county:025' AND period = '01-2023'
                  AND counted_entity_basis = 'offense'
            """
            _refresh_county_rates(cursor)
            cursor.execute(query)
            assert cursor.fetchall() == []
            cursor.execute(
                """
                UPDATE silver_fbi.fact_crime_observation
                SET value = 0, value_status = 'reported'
                WHERE subject_code = 'WI0130000' AND period = '01-2023'
                  AND measure_id = 'V:offense:absolute_total'
                """
            )
            _refresh_county_rates(cursor)
            cursor.execute(query)
            assert cursor.fetchall() == [(0, ["WI0130000"], 1, 3, False)]
            # Even a numeric report cannot contribute outside the mapping's
            # effective window; no current label guesses a historic county.
            cursor.execute(
                """
                UPDATE silver_fbi.agency_geography_relationship
                SET effective_end = '2022-12-31'
                WHERE ori = 'WI0130000' AND relationship_type = 'county'
                """
            )
            _refresh_county_rates(cursor)
            cursor.execute(query)
            assert cursor.fetchall() == []
    finally:
        reader.rollback()
        reader.close()


def _refresh_county_rates(cursor) -> None:
    """Recompute the served county rate, as a publication does, after an edit."""
    cursor.execute(
        "SELECT gold_fbi.refresh_county_agency_rate(product_id) "
        "FROM (SELECT DISTINCT product_id FROM silver_fbi.dim_ucr_dataset_release) AS p"
    )


# The single-statement roll-up as PR 418 shipped it, kept as the reference
# the staged function must reproduce. Its per-row scans of the link set made
# the first warehouse fill run over 7 h on one product (2026-12-13), so it is
# only ever run here, on the fixture.
_REFERENCE_ROLLUP_SQL = """
    WITH county_link AS (
        SELECT relationship.product_id, relationship.ori, relationship.geo_id,
               relationship.geo_sk, relationship.effective_start,
               relationship.effective_end
        FROM silver_fbi.agency_geography_relationship AS relationship
        WHERE relationship.product_id = %(product)s
          AND relationship.relationship_type = 'county'
          AND relationship.resolution_status = 'resolved'
    ), contribution AS (
        SELECT DISTINCT observation.product_id, observation.release_key,
               observation.measure_id, link.geo_id, link.geo_sk,
               observation.period, observation.period_start,
               observation.period_end, observation.subject_code AS ori,
               observation.value, observation.value_status,
               (SELECT COUNT(DISTINCT sibling.geo_id) > 1
                FROM county_link AS sibling
                WHERE sibling.product_id = observation.product_id
                  AND sibling.ori = observation.subject_code
                  AND observation.period_start >= sibling.effective_start
                  AND observation.period_end <= sibling.effective_end
               ) AS is_multi_county
        FROM gold_fbi.crime_observation AS observation
        JOIN county_link AS link
          ON link.product_id = observation.product_id
         AND link.ori = observation.subject_code
         AND observation.period_start >= link.effective_start
         AND observation.period_end <= link.effective_end
        WHERE observation.product_id = %(product)s
          AND observation.subject_type = 'agency'
          AND observation.measure_form = 'absolute_total'
          AND observation.counted_entity_basis IN ('offense', 'clearance')
    ), summed AS (
        SELECT contribution.product_id, contribution.release_key,
               contribution.measure_id, contribution.geo_id, contribution.geo_sk,
               contribution.period, contribution.period_start,
               contribution.period_end,
               SUM(contribution.value)
                   FILTER (WHERE contribution.value_status = 'reported') AS value,
               ARRAY_AGG(DISTINCT contribution.ori ORDER BY contribution.ori)
                   FILTER (WHERE contribution.value_status = 'reported')
                   AS contributing_oris,
               COUNT(DISTINCT contribution.ori)
                   FILTER (WHERE contribution.value_status = 'reported')
                   AS reporting_agency_count,
               BOOL_OR(contribution.is_multi_county)
                   FILTER (WHERE contribution.value_status = 'reported')
                   AS includes_multi_county_agency
        FROM contribution
        GROUP BY contribution.product_id, contribution.release_key,
                 contribution.measure_id, contribution.geo_id, contribution.geo_sk,
                 contribution.period, contribution.period_start,
                 contribution.period_end
        HAVING COUNT(*) FILTER (WHERE contribution.value_status = 'reported') > 0
    )
    SELECT summed.product_id, summed.release_key, summed.measure_id,
           summed.geo_id, summed.geo_sk, county.county_name, county.state_fips,
           county.county_fips, summed.period, summed.period_start,
           summed.period_end, summed.value, summed.contributing_oris,
           summed.reporting_agency_count, mapped.mapped_agency_count,
           summed.includes_multi_county_agency
    FROM summed
    JOIN silver_ref.dim_geo_current AS county
      ON county.geo_id = summed.geo_id
    JOIN LATERAL (
        SELECT COUNT(DISTINCT county_link.ori) AS mapped_agency_count
        FROM county_link
        WHERE county_link.product_id = summed.product_id
          AND county_link.geo_id = summed.geo_id
          AND summed.period_start >= county_link.effective_start
          AND summed.period_end <= county_link.effective_end
    ) AS mapped ON TRUE
"""


def _rollup_rows_match_reference(cursor) -> list[tuple]:
    cursor.execute(
        "SELECT DISTINCT product_id FROM silver_fbi.dim_ucr_dataset_release "
        "ORDER BY product_id"
    )
    every_row: list[tuple] = []
    for (product_id,) in cursor.fetchall():
        cursor.execute(
            f"SELECT * FROM ({_REFERENCE_ROLLUP_SQL}) AS reference ORDER BY 2, 3, 4, 9",
            {"product": product_id},
        )
        expected = cursor.fetchall()
        cursor.execute(
            "SELECT * FROM gold_fbi.county_rollup_rows(%s) ORDER BY 2, 3, 4, 9",
            (product_id,),
        )
        assert cursor.fetchall() == expected, product_id
        every_row.extend(expected)
    return every_row


def test_staged_county_rollup_reproduces_the_single_statement_rollup(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-053 — the staged roll-up returns the same rows, row for row.

    Edgerton (WI0540300) serves Dane and Rock, so it is multi-county; ending
    its Rock link before 2023 makes the flag differ by period, which the
    staged per-ORI-period flag and grouped mapped count must both follow.
    """
    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)
    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            rows = _rollup_rows_match_reference(cursor)
            assert rows
            assert any(row[15] for row in rows)
            cursor.execute(
                """
                UPDATE silver_fbi.agency_geography_relationship
                SET effective_end = '2022-12-31'
                WHERE ori = 'WI0540300' AND relationship_type = 'county'
                  AND geo_id <> 'state:55|county:025'
                """
            )
            assert cursor.rowcount > 0
            cursor.execute(
                """
                UPDATE silver_fbi.fact_crime_observation
                SET value = NULL, value_status = 'not_reported'
                WHERE subject_code = 'WI0130000' AND period = '01-2023'
                  AND measure_id = 'V:offense:absolute_total'
                """
            )
            rows = _rollup_rows_match_reference(cursor)
            assert rows
            # Called twice in one transaction, as a multi-product refresh does.
            _refresh_county_rates(cursor)
            _refresh_county_rates(cursor)
    finally:
        reader.rollback()
        reader.close()


def test_fill_procedure_commits_each_published_product(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-053 — the post-deploy fill commits one product at a time."""
    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)
    filler = fbi_warehouse()
    try:
        with filler.cursor() as cursor:
            cursor.execute("DELETE FROM gold_fbi.county_rollup_month")
        filler.commit()
        # A COMMIT inside a procedure needs a call outside a transaction block.
        filler.autocommit = True
        with filler.cursor() as cursor:
            cursor.execute("CALL gold_fbi.fill_county_rollups()")
            cursor.execute(
                """
                SELECT published.product_id, COUNT(served.product_id)
                FROM (SELECT DISTINCT product_id
                        FROM silver_fbi.dim_ucr_dataset_release
                       WHERE status = 'published') AS published
                LEFT JOIN gold_fbi.county_rollup_month AS served
                  ON served.product_id = published.product_id
                GROUP BY published.product_id
                """
            )
            counts = cursor.fetchall()
        assert counts and all(count > 0 for _, count in counts)
    finally:
        filler.close()


def test_county_agency_rate_divides_the_same_agencies_and_refuses_thin_coverage(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-106, DQ-FBI-010 — a county rate the FBI's way (ADR-0012).

    Dane County's single-county agencies are the Sheriff (85,648 people) and
    Fitchburg (30,000); Edgerton also serves Rock County, so it is left out of
    both sides in each. Rock County, served only by Edgerton, has no rate.
    """
    from data_ingestion_toolbox.quality.sources import (
        fbi_county_agency_rate_agreement,
    )

    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)
    reader = fbi_warehouse()
    query = """
        SELECT ROUND(rate, 4), unavailable_reason, offenses,
               covered_population, linked_population,
               ROUND(coverage_share, 4), contributing_oris,
               excluded_multi_county_oris, non_reporting_oris,
               unknown_population_oris
        FROM gold_fbi.latest_county_agency_rate
        WHERE product_id = 'summarized_violent_crime'
          AND geo_id = %s AND period = %s
    """
    try:
        with reader.cursor() as cursor:
            dane = ("state:55|county:025", "01-2023")
            cursor.execute(query, dane)
            # (6 + 7) offenses over 115,648 people covered, per 100,000.
            assert cursor.fetchall() == [
                (
                    Decimal("11.2410"),
                    None,
                    Decimal("13"),
                    Decimal("115648"),
                    Decimal("115648"),
                    Decimal("1.0000"),
                    ["WI0130000", "WI0137000"],
                    ["WI0540300"],
                    [],
                    [],
                )
            ]
            cursor.execute(query, ("state:55|county:105", "01-2023"))
            assert cursor.fetchall() == [
                (
                    None,
                    "only_multi_county_agencies",
                    None,
                    None,
                    None,
                    None,
                    [],
                    ["WI0540300"],
                    [],
                    [],
                )
            ]
            # Fitchburg does not report: the Sheriff alone covers 74 percent.
            cursor.execute(
                """
                UPDATE silver_fbi.fact_crime_observation
                SET value = NULL, value_status = 'not_reported'
                WHERE subject_code = 'WI0137000' AND period = '01-2023'
                  AND measure_id = 'V:offense:absolute_total'
                """
            )
            _refresh_county_rates(cursor)
            cursor.execute(query, dane)
            rate, reason, offenses, covered, linked, share, *lists = cursor.fetchone()
            assert (rate, reason, offenses, covered, linked, share) == (
                Decimal("7.0054"),
                None,
                Decimal("6"),
                Decimal("85648"),
                Decimal("115648"),
                Decimal("0.7406"),
            )
            assert lists == [["WI0130000"], ["WI0540300"], ["WI0137000"], []]
            # The Sheriff does not report either: only Edgerton, which also
            # serves Rock County, reported, and then nothing did.
            cursor.execute(
                """
                UPDATE silver_fbi.fact_crime_observation
                SET value = NULL, value_status = 'not_reported'
                WHERE subject_code = 'WI0130000' AND period = '01-2023'
                  AND measure_id = 'V:offense:absolute_total'
                """
            )
            _refresh_county_rates(cursor)
            cursor.execute(query, dane)
            assert cursor.fetchone()[:2] == (None, "only_multi_county_agencies")
            cursor.execute(
                """
                UPDATE silver_fbi.fact_crime_observation
                SET value = NULL, value_status = 'not_reported'
                WHERE subject_code = 'WI0540300' AND period = '01-2023'
                  AND measure_id = 'V:offense:absolute_total'
                """
            )
            _refresh_county_rates(cursor)
            cursor.execute(query, dane)
            assert cursor.fetchone()[:2] == (None, "no_reporting_agency")
            # Fitchburg alone reports: 30,000 of 115,648 is under the floor,
            # and the refused row still shows the coverage it was refused on.
            cursor.execute(
                """
                UPDATE silver_fbi.fact_crime_observation
                SET value = 7, value_status = 'reported'
                WHERE subject_code = 'WI0137000' AND period = '01-2023'
                  AND measure_id = 'V:offense:absolute_total'
                """
            )
            _refresh_county_rates(cursor)
            cursor.execute(query, dane)
            row = cursor.fetchone()
            assert row[:6] == (
                None,
                "coverage_below_floor",
                Decimal("7"),
                Decimal("30000"),
                Decimal("115648"),
                Decimal("0.2594"),
            )
            assert row[8] == ["WI0130000"]
            # An agency with no published population is left out of both
            # sides and named; the rate stands on the agencies that remain.
            cursor.execute(
                """
                UPDATE silver_fbi.fact_reporting_participation
                SET population = NULL
                WHERE subject_code = 'WI0137000' AND period = '02-2023'
                """
            )
            _refresh_county_rates(cursor)
            cursor.execute(query, ("state:55|county:025", "02-2023"))
            row = cursor.fetchone()
            assert row[1:5] == (None, Decimal("6"), Decimal("85648"), Decimal("85648"))
            assert row[6] == ["WI0130000"]
            assert row[9] == ["WI0137000"]

            _refresh_county_rates(cursor)
            outcomes = fbi_county_agency_rate_agreement(cursor, {})
            assert [(o.result, o.observed_count) for o in outcomes] == [("pass", 0)]
            # A served numerator that is not its agencies' sum is named.
            cursor.execute(
                """
                UPDATE gold_fbi.county_agency_rate_month
                SET offenses = offenses + 1
                WHERE product_id = 'summarized_violent_crime'
                  AND geo_id = 'state:55|county:025' AND period = '01-2023'
                """
            )
            [tampered] = fbi_county_agency_rate_agreement(cursor, {})
            assert tampered.result == "fail"
            assert (
                "summarized_violent_crime state:55|county:025 01-2023"
                in tampered.evidence
            )

            # The directory links Madison's police to Dane County alone, but
            # its reports were never loaded: its population is unknown, so the
            # month is refused and Madison named rather than coverage read as
            # complete on the agencies that were loaded.
            cursor.execute(
                """
                INSERT INTO silver_fbi.dim_agency
                    (ori, state_code, geo_sk, first_seen_release, last_seen_release)
                SELECT 'WI0130100', state_code, geo_sk, first_seen_release,
                       last_seen_release
                FROM silver_fbi.dim_agency WHERE ori = 'WI0137000';
                CREATE TEMP TABLE madison_link ON COMMIT DROP AS
                SELECT * FROM silver_fbi.agency_geography_relationship
                WHERE ori = 'WI0137000' AND relationship_type = 'county';
                UPDATE madison_link
                SET ori = 'WI0130100',
                    relationship_sk = nextval(pg_get_serial_sequence(
                        'silver_fbi.agency_geography_relationship',
                        'relationship_sk'));
                INSERT INTO silver_fbi.agency_geography_relationship
                SELECT * FROM madison_link;
                """
            )
            _refresh_county_rates(cursor)
            cursor.execute(
                """
                SELECT rate, unavailable_reason, coverage_share, not_loaded_oris
                FROM gold_fbi.latest_county_agency_rate
                WHERE product_id = 'summarized_violent_crime'
                  AND geo_id = 'state:55|county:025' AND period = '03-2023'
                """
            )
            assert cursor.fetchall() == [
                (None, "agencies_not_loaded", None, ["WI0130100"])
            ]
            # Rock County's links are untouched and keep their own reason.
            _refresh_county_rates(cursor)
            cursor.execute(query, ("state:55|county:105", "03-2023"))
            assert cursor.fetchone()[:2] == (None, "only_multi_county_agencies")
            _refresh_county_rates(cursor)
            outcomes = fbi_county_agency_rate_agreement(cursor, {})
            assert [(o.result, o.observed_count) for o in outcomes] == [("pass", 0)]
    finally:
        reader.rollback()
        reader.close()


def test_relationship_key_upgrade_preserves_evidence_and_is_rerunnable(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-052, ETL-053 — a populated legacy mapping upgrades losslessly."""
    captured = _persist_fixture_release(fbi_warehouse)
    _run_pipeline(fbi_warehouse, captured)
    migration = (
        Path(__file__).resolve().parents[3]
        / "sql/migrations/030_fbi_relationship_product_scope.sql"
    ).read_text(encoding="utf-8")
    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT * FROM silver_fbi.agency_geography_relationship "
                "ORDER BY relationship_sk"
            )
            before = cursor.fetchall()
            assert before
            cursor.execute(
                """
                ALTER TABLE silver_fbi.agency_geography_relationship
                    DROP CONSTRAINT fbi_agency_relationship_product_key;
                ALTER TABLE silver_fbi.agency_geography_relationship
                    ADD CONSTRAINT
                        agency_geography_relationship_ori_relationship_type_source__key
                    UNIQUE (ori, relationship_type, source_label,
                            geography_vintage, effective_start);
                """
            )
            for _ in range(2):
                cursor.execute(migration)
                cursor.execute(
                    "SELECT * FROM silver_fbi.agency_geography_relationship "
                    "ORDER BY relationship_sk"
                )
                assert cursor.fetchall() == before
            cursor.execute(
                """
                SELECT pg_get_constraintdef(oid) FROM pg_constraint
                WHERE conrelid = 'silver_fbi.agency_geography_relationship'::regclass
                  AND contype = 'u'
                """
            )
            assert cursor.fetchall() == [
                (
                    "UNIQUE (product_id, ori, relationship_type, source_label, "
                    "geography_vintage, effective_start)",
                )
            ]
    finally:
        reader.rollback()
        reader.close()


def test_county_relationships_and_rollups_survive_two_offense_products(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-053, ETL-052, API-163, DB-006 — product keys preserve mapping evidence."""
    products = [fbi_release.fixture_scoped(product) for product in ALL_PRODUCTS[:2]]
    for product in products:
        captured = _persist_fixture_release(fbi_warehouse, product=product)
        _run_pipeline(fbi_warehouse, captured, product)

    # Old cross-product conflicts also left later products' facts classified
    # as agency_only. Stored bytes must repair that classification on replay
    # without changing provider values or their capture lineage.
    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT source_record_id, value, capture_id "
                "FROM silver_fbi.fact_crime_observation WHERE product_id = %s "
                "ORDER BY source_record_id",
                (product.product_id,),
            )
            before = cursor.fetchall()
            for relation in ("fact_crime_observation", "fact_reporting_participation"):
                cursor.execute(
                    f"UPDATE silver_fbi.{relation} SET geography_status = 'agency_only' "
                    "WHERE product_id = %s AND subject_code = 'WI0130000'",
                    (product.product_id,),
                )
        reader.commit()
    finally:
        reader.close()
    _run_pipeline(fbi_warehouse, captured, product)

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT source_record_id, value, capture_id "
                "FROM silver_fbi.fact_crime_observation WHERE product_id = %s "
                "ORDER BY source_record_id",
                (product.product_id,),
            )
            assert cursor.fetchall() == before
            for relation in ("fact_crime_observation", "fact_reporting_participation"):
                cursor.execute(
                    f"SELECT DISTINCT geography_status FROM silver_fbi.{relation} "
                    "WHERE product_id = %s AND subject_code = 'WI0130000'",
                    (product.product_id,),
                )
                assert cursor.fetchall() == [("agency_county_bridged",)]
            cursor.execute(
                """
                SELECT product_id, value, reporting_agency_count, mapped_agency_count
                FROM gold_fbi.latest_county_rollup
                WHERE geo_id = 'state:55|county:025' AND period = '01-2023'
                  AND counted_entity_basis = 'offense'
                ORDER BY product_id
                """
            )
            rows = cursor.fetchall()
            assert [row[0] for row in rows] == sorted(p.product_id for p in products)
            assert all(row[2:] == (3, 3) for row in rows)
            for product_id, value, _, _ in rows:
                cursor.execute(
                    """
                    SELECT SUM(value) FROM gold_fbi.crime_observation
                    WHERE product_id = %s AND period = '01-2023'
                      AND subject_code IN ('WI0130000', 'WI0137000', 'WI0540300')
                      AND measure_form = 'absolute_total'
                      AND counted_entity_basis = 'offense'
                    """,
                    (product_id,),
                )
                assert value == cursor.fetchone()[0]
            # The refusal describes unique provider labels, not the number
            # of offense products that captured the same directory label.
            evidence_sql = str(
                build_county_mapping_evidence_query().compile(
                    dialect=postgresql.dialect()
                )
            )
            params = {"geo_id": "state:55|county:078", "state_geo_id": "state:55"}
            cursor.execute(evidence_sql, params)
            resolved, unresolved = cursor.fetchone()
            assert resolved == 0
            cursor.execute(
                """
                INSERT INTO silver_fbi.agency_geography_relationship (
                    ori, relationship_type, source_label,
                    resolution_status, confidence_class, reason_code,
                    effective_start, effective_end, geography_vintage,
                    evidence_source, evidence_capture_id, product_id, release_key
                )
                SELECT ori, 'county', 'UNMATCHED COUNTY',
                       'unresolved', 'unresolved', 'county_label_unmatched',
                       effective_start, effective_end, geography_vintage,
                       evidence_source, evidence_capture_id, product_id, release_key
                FROM silver_fbi.agency_geography_relationship
                WHERE ori = 'WI0130000' AND relationship_type = 'county'
                """
            )
            assert cursor.rowcount == 2
            cursor.execute(evidence_sql, params)
            assert cursor.fetchone() == (0, unresolved + 1)
    finally:
        reader.close()


def test_every_registered_offense_publishes_as_its_own_product(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: DB-003, DB-006, ETL-052, ETL-053 — all products retain county sums."""
    products = [fbi_release.fixture_scoped(product) for product in ALL_PRODUCTS]
    captured = {
        product.product_id: _persist_fixture_release(fbi_warehouse, product=product)
        for product in products
    }
    for product in products:
        transformed, published = _run_pipeline(
            fbi_warehouse, captured[product.product_id], product
        )
        assert transformed > 0
        assert published == transformed
    first = _counts(fbi_warehouse)

    # A second replay of every stored release writes no new row anywhere.
    for product in products:
        _run_pipeline(fbi_warehouse, captured[product.product_id], product)
    assert _counts(fbi_warehouse) == first

    product_ids = sorted(product.product_id for product in ALL_PRODUCTS)
    assert first["releases"] == [(product_id, 1) for product_id in product_ids]
    assert [row[0] for row in first["facts"]] == product_ids
    assert sorted(
        (row[0], row[1], list(row[2])) for row in first["measures"]
    ) == sorted(
        (
            product.product_id,
            product.offense_code,
            sorted(
                product.measure_id(basis, form)
                for basis in ("offense", "clearance")
                for form in ("absolute_total", "rate")
            ),
        )
        for product in ALL_PRODUCTS
    )

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            # The provider's -1 rate sentinel is quarantined, never published
            # as a negative value or rewritten to zero.
            cursor.execute(
                "SELECT COUNT(*) FROM gold_fbi.crime_observation WHERE value < 0"
            )
            assert cursor.fetchone() == (0,)
            cursor.execute(
                """
                SELECT DISTINCT error_code FROM silver_fbi.slice_quarantine
                """
            )
            assert set(cursor.fetchall()) <= {("negative_measure_value",)}
            cursor.execute(
                """
                SELECT COUNT(DISTINCT source_dataset), COUNT(*)
                FROM gold_fbi.measure_export
                """
            )
            assert cursor.fetchone() == (len(ALL_PRODUCTS), 4 * len(ALL_PRODUCTS))
            # Directory evidence is ingested per product. A relationship key
            # that omits product_id silently makes every later offense lose
            # its mapping, although provider observations still publish.
            cursor.execute(
                """
                SELECT DISTINCT product_id FROM gold_fbi.latest_county_rollup
                WHERE geo_id = 'state:55|county:025' ORDER BY product_id
                """
            )
            assert cursor.fetchall() == [(product_id,) for product_id in product_ids]
    finally:
        reader.close()

    assert harvest_publisher(fbi_warehouse, Publisher("gold_fbi")) == 4 * len(
        ALL_PRODUCTS
    )


def test_states_beyond_wisconsin_resolve_to_their_canonical_geography(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-052 — a state or territory resolves by its FIPS contract.

    Pennsylvania and the U.S. Virgin Islands carry no agency directory and no
    Wisconsin evidence; each resolves to its own canonical geography row, and
    the territory's months, none of which it reported, stay null.
    """
    product = fbi_release.fixture_scoped(PRODUCT_V, ("PA", "VI", "WI"))
    captured = _persist_fixture_release(fbi_warehouse, product=product)
    _run_pipeline(fbi_warehouse, captured, product)

    reader = fbi_warehouse()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                """
                SELECT subject_code, geo_id, geography_status,
                       COUNT(*) FILTER (WHERE value IS NOT NULL)
                FROM gold_fbi.crime_observation
                WHERE subject_type = 'state'
                GROUP BY 1, 2, 3 ORDER BY 1
                """
            )
            rows = cursor.fetchall()
    finally:
        reader.close()

    assert [row[:3] for row in rows] == [
        ("PA", "state:42", "provider_geo_exact"),
        ("VI", "state:78", "provider_geo_exact"),
        ("WI", "state:55", "provider_geo_exact"),
    ]
    reported = {row[0]: row[3] for row in rows}
    assert reported["PA"] > 0
    assert reported["VI"] == 0


def test_only_a_published_release_of_the_same_scope_is_the_previous_one(
    fbi_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-052 — a scope change or an unpublished capture re-ingests.

    The capture decides ``unchanged`` against the previous release. A release
    that was captured and never published is not one (its replay failed, and
    ``unchanged`` would leave it unpublished forever), and a release captured
    for a narrower subject scope is not one either (``unchanged`` would never
    capture the states the registry added).
    """
    narrow = fbi_release.fixture_scoped(PRODUCT_V, ("WI",))
    wide = fbi_release.fixture_scoped(PRODUCT_V, ("PA", "VI", "WI"))

    captured = _persist_fixture_release(fbi_warehouse, product=narrow)
    assert load_latest_accepted_release(fbi_warehouse, narrow) is None

    _run_pipeline(fbi_warehouse, captured, narrow)
    previous = load_latest_accepted_release(fbi_warehouse, narrow)
    assert previous is not None
    assert previous.release_key == captured.release_key
    assert load_latest_accepted_release(fbi_warehouse, wide) is None
