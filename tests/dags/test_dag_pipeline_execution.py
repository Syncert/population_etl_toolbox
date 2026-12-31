"""Execution of every production DAG against a disposable warehouse.

The rest of the DAG tier proves graph shape and the end-to-end tier proves the
pipeline functions. This module proves the wiring between them: that running the
real DAG in a real Airflow environment invokes those functions with the right
connection, arguments, and ordering, and that a bounded provider sample reaches
the warehouse without a task failing.

Only the provider HTTP boundary is replaced. Airflow, the operators, the
PostgresHook, the capture-control plane, and every warehouse write are real.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Iterator

import pytest

from tests.support import dag_pipeline
from tests.support.postgres import PostgresTestConfig

# Coverage is a cheap static assertion and runs in the ordinary DAG tier.
# Execution needs the disposable warehouse and is marked per test.
pytestmark = pytest.mark.dag


#: Every production DAG, in the order the warehouse requires.
#
# Geography and time dimensions come first because every source resolves
# against them; the publisher sources follow; glossary reconciliation runs last
# because it consumes the publisher-ready events the sources emit.
ORDERED_PIPELINE_DAGS: tuple[str, ...] = (
    "silver_ref",
    "acs_ingest",
    "bls_ingest",
    "fred_ingest",
    "cdc_ingest",
    "fbi_ucr_ingest",
    "usda_nass_crop_ingest",
    "usda_ers_ingest",
    "nces_ccd_ingest",
    "fhfa_hpi_ingest",
    "hud_fmr_il_ingest",
    "fema_nri_ingest",
    "elections_ingest",
    "fcc_bdc_ingest",
    "epa_aqs_ingest",
    "noaa_normals_ingest",
    "noaa_climdiv_ingest",
    "treasury_mts_ingest",
    "usaspending_ingest",
    "noaa_storm_events_ingest",
    "irs_migration_ingest",
    "irs_soi_ingest",
    "dol_childcare_ingest",
    "eia_retail_gasoline_ingest",
    "census_cbp_ingest",
    "census_lodes_ingest",
    "census_pep_ingest",
    # Run after publishers so the outlet task has real work to advertise.
    "glossary_harvest",
    "glossary_reconciliation",
    "warehouse_data_quality",
    # Last, and a read: the export copies the captures every DAG above just
    # wrote, so running it here proves the export against a warehouse that
    # has something in it rather than an empty one (ADR-0006, DB-046).
    "raw_capture_export",
    "bea_regional_ingest",
    "bls_qcew_ingest",
    "census_building_permits_ingest",
    "census_saipe_sahie_ingest",
    "census_decennial_ingest",
    "cms_ltc_ingest",
    "nces_ipeds_ingest",
    "hhs_hospital_capacity_ingest",
    "cdc_covid_cases_ingest",
    "cdc_ilinet_ingest",
    "vehicle_registrations_ingest",
    "religion_census_ingest",
    "ahrq_meps_ic_ingest",
    "bls_atus_ingest",
    "nyfed_hhdc_ingest",
    "cdc_injury_deaths_ingest",
    "cms_marketplace_ingest",
    "census_govfin_ingest",
    # After every source it derives from: the election lean groups (ADR-0014)
    # read the presidential vote and BEA, QCEW, SAIPE, LAUS, FRED and ERS.
    "elections_lean_groups",
    # Last of all, and a read: the Parquet export reads the gold every DAG
    # above published, so its first run exports real rows
    # through the gold-only login (ADR-0016, DAG-025).
    "analytics_export",
)

#: DAGs this suite deliberately does not execute, and why. An operator-
#: triggered DAG has no schedule and does work no orchestrated run should start
#: on its own; `serving_full_reserve` rewrites an entire serving relation and
#: refuses to run without a `source_code` in its conf. Membership here is a
#: claim that the DAG is covered elsewhere, not that it is exempt from testing:
#: `tests/unit/shared/test_forced_full_reserve.py` and
#: `tests/integration/database/test_forced_full_reserve.py` drive its plan
#: selection, resumability and idempotence against real PostgreSQL.
# The manual export is triggered explicitly below after inspecting the
# first after-load run and checking that it left no full-pass record.
OPERATOR_TRIGGERED_DAGS: tuple[str, ...] = (
    "serving_full_reserve",
    "analytics_export_full",
)


@pytest.fixture(scope="module")
def orchestrated_warehouse(
    bootstrapped_postgres: PostgresTestConfig,
    isolated_airflow_environment: Path,
) -> PostgresTestConfig:
    """Register the warehouse connection and provider pools Airflow resolves."""
    dag_pipeline.register_airflow_runtime(bootstrapped_postgres)
    return bootstrapped_postgres


@pytest.fixture(scope="module")
def capture_export_root(
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[Path]:
    """Somewhere for `raw_capture_export` to write.

    There is deliberately no default in the application: an export path that
    defaults to somewhere inside the container is an export a reset destroys.
    So the suite has to supply one, exactly as a deployment does.
    """
    root = tmp_path_factory.mktemp("capture-exports")
    previous = os.environ.get("CAPTURE_EXPORT_ROOT")
    os.environ["CAPTURE_EXPORT_ROOT"] = str(root)
    try:
        yield root
    finally:
        if previous is None:
            os.environ.pop("CAPTURE_EXPORT_ROOT", None)
        else:
            os.environ["CAPTURE_EXPORT_ROOT"] = previous


@pytest.fixture(scope="module")
def analytics_export_settings(
    orchestrated_warehouse: PostgresTestConfig,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[Path]:
    """A folder and the gold-only login for `analytics_export`, as a
    deployment's stack.env supplies them. Unset, the task would skip, and a
    skip proves nothing."""
    root = tmp_path_factory.mktemp("analytics-export")
    bootstrap = (
        Path(__file__).resolve().parents[2] / "sql/bootstrap/001_api_readonly.sql"
    )
    connection = orchestrated_warehouse.connect()
    connection.autocommit = True
    try:
        with connection.cursor() as cursor:
            cursor.execute(bootstrap.read_text(encoding="utf-8"))
            cursor.execute("ALTER ROLE api_reader LOGIN PASSWORD 'api_reader'")
    finally:
        connection.close()
    settings = {
        "ANALYTICS_EXPORT_ROOT": str(root),
        "ANALYTICS_EXPORT_DB_USER": "api_reader",
        "ANALYTICS_EXPORT_DB_PASSWORD": "api_reader",
        "ANALYTICS_DB_HOST": orchestrated_warehouse.host,
        "ANALYTICS_DB_PORT": str(orchestrated_warehouse.port),
        "ANALYTICS_DB_NAME": orchestrated_warehouse.database,
        # Three sources, not all: this warehouse carries the full national
        # geography, and exporting it did not fit the job's 30 minutes. BLS
        # proves the year cut, religion the held lock, FRED a second series.
        "ANALYTICS_EXPORT_SOURCES": "bls,religion_census,fred",
    }
    previous = {name: os.environ.get(name) for name in settings}
    os.environ.update(settings)
    try:
        yield root
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@pytest.fixture(scope="module")
def stubbed_providers(
    orchestrated_warehouse: PostgresTestConfig,
    dagbag: Any,
) -> Iterator[None]:
    """Replace every provider HTTP boundary with its reviewed fixture."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        dag_pipeline.stub_all_providers(monkeypatch, orchestrated_warehouse)
        dag_pipeline.disable_task_retries(monkeypatch, dagbag)
        yield


@pytest.fixture(scope="module")
def orchestrated_execution(
    dagbag: Any,
    orchestrated_warehouse: PostgresTestConfig,
    stubbed_providers: None,
    capture_export_root: Path,
    analytics_export_settings: Path,
) -> dict[str, dict[str, str]]:
    """Execute every production DAG exactly once, in warehouse order.

    The orchestrated run is the expensive part of this tier: silver_ref alone
    loads the full geography scale. Both assertions below read from this single
    run rather than re-running any DAG, so the suite stays inside the CI budget.
    """
    executed: dict[str, dict[str, str]] = {}
    for dag_id in ORDERED_PIPELINE_DAGS:
        dag_run = dag_pipeline.run_dag(dagbag, dag_id)
        executed[dag_id] = dag_pipeline.assert_dag_run_succeeded(dag_run, dag_id)
    return executed


def test_every_production_dag_is_covered_by_this_suite(dagbag: Any) -> None:
    """Covers: DAG-015 — no production DAG escapes orchestrated execution."""
    assert dagbag.import_errors == {}

    discovered = set(dagbag.dags)
    executed = set(ORDERED_PIPELINE_DAGS)
    operator_triggered = set(OPERATOR_TRIGGERED_DAGS)
    covered = executed | operator_triggered

    assert not (executed & operator_triggered), (
        "a DAG cannot be both orchestrated and operator-triggered: "
        f"{sorted(executed & operator_triggered)}"
    )
    assert discovered == covered, (
        "every production DAG must be executed by this suite, or listed in "
        "OPERATOR_TRIGGERED_DAGS with the coverage that replaces execution; "
        f"uncovered: {sorted(discovered - covered)}, "
        f"stale entries: {sorted(covered - discovered)}"
    )

    # The exemption is only available to DAGs that genuinely cannot be
    # scheduled. Without this, a scheduled DAG could be parked in
    # OPERATOR_TRIGGERED_DAGS to escape orchestrated execution entirely.
    for dag_id in sorted(operator_triggered):
        assert dagbag.dags[dag_id].schedule_interval is None, (
            f"DAG {dag_id} is listed as operator-triggered but carries "
            f"schedule {dagbag.dags[dag_id].schedule_interval!r}; a scheduled "
            "DAG must be executed by this suite"
        )


@pytest.mark.integration
@pytest.mark.database
@pytest.mark.slow
def test_all_pipelines_execute_end_to_end_through_airflow(
    orchestrated_execution: dict[str, dict[str, str]],
) -> None:
    """Covers: DAG-016 — a provider sample reaches gold through the real DAGs."""
    assert set(orchestrated_execution) == set(ORDERED_PIPELINE_DAGS)
    assert all(states for states in orchestrated_execution.values())


@pytest.mark.integration
@pytest.mark.database
@pytest.mark.slow
def test_orchestrated_run_populates_shared_dimensions(
    orchestrated_execution: dict[str, dict[str, str]],
    orchestrated_warehouse: PostgresTestConfig,
) -> None:
    """Covers: DAG-016 — orchestrated geography and time reach the warehouse."""
    assert orchestrated_execution["silver_ref"], (
        "the orchestrated run must have executed silver_ref before its "
        "dimensions can be asserted"
    )

    connection = orchestrated_warehouse.connect()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT geo_type, COUNT(*)
                FROM silver_ref.dim_geo_current
                WHERE is_active AND geo_type = ANY(%s)
                GROUP BY geo_type
                """,
                (list(dag_pipeline.GEOGRAPHY_SCALE),),
            )
            counts = dict(cursor.fetchall())
    finally:
        connection.close()

    for geo_type, minimum in dag_pipeline.GEOGRAPHY_SCALE.items():
        assert counts.get(geo_type, 0) >= minimum, (
            f"orchestrated geography load produced {counts.get(geo_type, 0)} "
            f"{geo_type} rows, below the production guard of {minimum}"
        )


@pytest.mark.integration
@pytest.mark.database
@pytest.mark.slow
def test_orchestrated_run_publishes_partial_county_place_overlaps(
    orchestrated_execution: dict[str, dict[str, str]],
    orchestrated_warehouse: PostgresTestConfig,
) -> None:
    """Covers: DAG-016 — county/place overlap weights are real fractions.

    When every geography shared one polygon, each place covered its counties
    exactly: `overlap_weight` was 1 on all 3.1M published rows and
    `overlap_area_m2` had a single distinct value. Nothing in that proved the
    ratio, its divide-by-zero guard, or the `LEAST()` clamp -- an inverted
    ratio or a wrong denominator published the same table.

    The boundary lattice makes each place straddle the counties it overlaps, so
    the weights are genuine fractions. An interior place covers four counties
    whose weights sum to exactly 1, which is the invariant that pins the
    arithmetic.
    """
    assert orchestrated_execution["silver_ref"], (
        "the orchestrated run must have executed silver_ref before its "
        "relationships can be asserted"
    )

    connection = orchestrated_warehouse.connect()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*), MIN(overlap_weight), MAX(overlap_weight),
                       COUNT(DISTINCT overlap_weight),
                       COUNT(DISTINCT overlap_area_m2)
                FROM silver_ref.bridge_geo_relationship_version
                WHERE relationship_type = 'intersects'
                  -- County/place overlaps only: a ZCTA's overlaps
                  -- (sub-county-geography) are a different relationship
                  -- with their own weights.
                  AND related_geo_sk IN (
                      SELECT geo_sk FROM silver_ref.dim_geo_entity WHERE geo_type = 'place'
                  )
                """
            )
            published, lowest, highest, weights, areas = cursor.fetchone()
            cursor.execute(
                """
                SELECT COUNT(*), MIN(total_weight), MAX(total_weight)
                FROM (
                    SELECT related_geo_sk, SUM(overlap_weight) AS total_weight
                    FROM silver_ref.bridge_geo_relationship_version
                    WHERE relationship_type = 'intersects'
                      AND parent_geo_sk IN (
                          SELECT geo_sk FROM silver_ref.dim_geo_entity WHERE geo_type = 'county'
                      )
                    GROUP BY related_geo_sk
                    HAVING COUNT(*) = 4
                ) AS interior
                """
            )
            interior, lowest_total, highest_total = cursor.fetchone()
    finally:
        connection.close()

    assert published, "the orchestrated run published no county/place overlaps"
    # Every overlap is partial: a place is never wholly inside one county, and
    # never outside the county it is bridged to.
    assert 0 < lowest < 1, f"lowest overlap weight {lowest} is not a fraction"
    assert 0 < highest < 1, f"highest overlap weight {highest} is not a fraction"
    assert weights > 1, (
        f"every published overlap weight is identical ({weights} distinct "
        "value); the boundaries are not distinct and the ratio is unproven"
    )
    assert areas > 1, (
        f"every published overlap area is identical ({areas} distinct value); "
        "the boundaries are not distinct"
    )

    # A place straddling four counties is wholly covered by them, so its
    # weights sum to one. Tolerance covers geodetic-vs-planar rounding only.
    assert interior, "no place straddled four counties; the lattice is wrong"
    assert abs(lowest_total - 1) < 1e-3, (
        f"a place's four overlap weights sum to {lowest_total}, not 1"
    )
    assert abs(highest_total - 1) < 1e-3, (
        f"a place's four overlap weights sum to {highest_total}, not 1"
    )


@pytest.mark.integration
@pytest.mark.database
@pytest.mark.slow
def test_orchestrated_run_serves_acs_at_metro_grain_and_the_catalog_says_so(
    orchestrated_execution: dict[str, dict[str, str]],
    orchestrated_warehouse: PostgresTestConfig,
) -> None:
    """Covers: DAG-016 — an ACS metro slice reaches the latest relation and the catalog.

    The tile coverage read and the map's "Draw by" list both found no ACS
    metro on the internal warehouse (2026-10-31). Both read the same thing:
    `gold_census.mv_acs_latest` rows at METRO, which the catalog's grains are
    derived from. This pins that a captured metro response, once loaded,
    is served at METRO and listed as a METRO grain, so an empty grain there
    is a load that has not run rather than a path that drops it.
    """
    assert orchestrated_execution["acs_ingest"], (
        "the orchestrated run must have executed acs_ingest before its "
        "serving can be asserted"
    )

    connection = orchestrated_warehouse.connect()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT DISTINCT geo_id
                FROM gold_census.mv_acs_latest
                WHERE geo_level = 'METRO'
                  AND metric_code = 'CENSUS_ACS:acs5:B01003_001'
                  AND value IS NOT NULL
                """
            )
            served = {row[0] for row in cursor.fetchall()}
            cursor.execute(
                """
                SELECT valid_geo_grains
                FROM gold_glossary.dim_metric_catalog
                WHERE metric_code = 'CENSUS_ACS:acs5:B01003_001'
                """
            )
            (grains,) = cursor.fetchone()
    finally:
        connection.close()

    assert served == {"cbsa:10180"}
    assert "METRO" in grains


@pytest.mark.integration
@pytest.mark.database
@pytest.mark.slow
def test_orchestrated_run_exports_gold_to_parquet(
    orchestrated_execution: dict[str, dict[str, str]],
    analytics_export_settings: Path,
    dagbag: Any,
) -> None:
    """Covers: DAG-025, DAG-026 — first publish incrementally, then explicitly check in full."""
    from data_ingestion_toolbox.analytics_export import read_current_manifest
    from data_ingestion_toolbox.analytics_export.scheduled import (
        FULL_RECORD,
        scheduled_datasets,
    )

    assert (analytics_export_settings / "published.json").is_file()
    assert orchestrated_execution["analytics_export"]
    manifest = read_current_manifest(analytics_export_settings)
    assert manifest is not None
    assert set(manifest.datasets) <= {
        entry.key for entry in scheduled_datasets("bls,religion_census,fred")
    }
    assert "bls.observations" in manifest.datasets
    assert not (analytics_export_settings / FULL_RECORD).exists()
    manual = dag_pipeline.run_dag(dagbag, "analytics_export_full")
    dag_pipeline.assert_dag_run_succeeded(manual, "analytics_export_full")
    assert (analytics_export_settings / FULL_RECORD).exists()
    assert (analytics_export_settings / "catalog" / "warehouse.duckdb").exists()


@pytest.mark.integration
@pytest.mark.database
@pytest.mark.slow
def test_reread_at_the_same_watermark_emits_a_second_export_event(
    orchestrated_warehouse,
    dagbag,
    monkeypatch,
    tmp_path,
):
    """Covers: ARC-004, DAG-025. Same facts and release, newer publication, real outlet."""
    import copy
    import json
    from datetime import datetime, timezone
    from uuid import uuid4

    from airflow.models.dataset import DatasetEvent
    from airflow.utils.session import create_session

    from data_ingestion_toolbox.glossary.harvest import emit_latest_publisher_ready
    from tests.integration.database import (
        test_glossary_harvest_identity_change as fixture,
    )

    factory = orchestrated_warehouse.connect
    code = "REREAD_" + uuid4().hex[:10].upper()
    schema = "gold_" + code.lower()
    monkeypatch.setenv("ANALYTICS_EXPORT_ROOT", str(tmp_path))
    # Registers the dataset so the outlet's events are recorded. Only the
    # two DAGs that share it, on a bag of their own: syncing the session's
    # bag writes any DAG's serialization failure into `import_errors`, which
    # every later test of that bag reads.
    registered = copy.copy(dagbag)
    registered.dags = {
        name: dagbag.dags[name] for name in ("glossary_harvest", "analytics_export")
    }
    registered.import_errors = {}
    registered.sync_to_db()
    assert registered.import_errors == {}

    def signal_count():
        with create_session() as session:
            return (
                session.query(DatasetEvent)
                .filter_by(
                    source_dag_id="glossary_harvest",
                    source_task_id="publish_export_states",
                )
                .count()
            )

    count = signal_count()
    try:
        for day in (1, 2):
            published = datetime(2099, 1, day, tzinfo=timezone.utc)
            monkeypatch.setattr(fixture, "FIXED_PUBLICATION", published.isoformat())
            fixture._define_publisher(
                factory,
                schema,
                code,
                [("same-key", "Same label")],
                create_schema=day == 1,
            )
            emit_latest_publisher_ready(factory, publisher_schema=schema)
            run = dag_pipeline.run_dag(
                dagbag,
                "glossary_harvest",
                logical_date=datetime(2025, 6, day, tzinfo=timezone.utc),
            )
            dag_pipeline.assert_dag_run_succeeded(run, "glossary_harvest")
            assert signal_count() == count + day
            doc = json.loads((tmp_path / "published.json").read_text(encoding="utf-8"))
            state = doc["publishers"]["fixture"]
            assert state["source_watermark"] == "watermark-1"
            assert datetime.fromisoformat(state["publication_time"]) == published
            db = factory()
            try:
                with db.cursor() as cursor:
                    cursor.execute(
                        "SELECT status, attempt_count, publication_time "
                        "FROM control.publisher_ready_event WHERE source_code = %s",
                        (code,),
                    )
                    assert cursor.fetchall() == [("processed", day, published)]
            finally:
                db.close()
    finally:
        fixture._drop(factory, schema, code)
