"""Runtime support for executing production DAGs against a disposable warehouse.

The DAG tier elsewhere proves graph shape, and the end-to-end tier proves the
pipeline functions. Neither proves the wiring between them: that executing the
real DAG actually invokes those functions with the right arguments, connection,
and ordering. That gap is what these helpers close.

Only the provider HTTP boundary is stubbed. Airflow, the operators, the
PostgresHook, the capture-control plane, and every warehouse write run for real
against the disposable PostGIS database, so a failure here is a genuine
orchestration defect rather than a mocking artifact.
"""

from __future__ import annotations

import csv
import io
import json
import os
import re
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any, Callable, Iterable

import httpx
import pytest

from tests.support.postgres import PostgresTestConfig

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_ROOT = REPOSITORY_ROOT / "tests/fixtures"

#: Airflow connection every production DAG resolves its warehouse through.
WAREHOUSE_CONN_ID = "public_data"

#: Pools the production DAGs throttle their provider calls with.
PROVIDER_POOLS: tuple[str, ...] = (
    "census_api",
    "bls_api",
    "fred_api",
    "cdc_api",
    "fbi_cde_api",
    "usda_nass_api",
    "usda_ers_files",
    "nces_ccd_files",
    "fhfa_hpi_files",
    "hud_fmr_il_files",
    "fema_files",
    "elections_files",
    "fcc_bdc_api",
    "epa_aqs_files",
    "noaa_normals_files",
    "noaa_climdiv_files",
    "treasury_mts_pages",
    "usaspending_api",
    "noaa_storm_events_files",
    "census_lodes_files",
    "census_cbp_files",
    "irs_soi_files",
    "dol_childcare_files",
    "ahrq_meps_ic_files",
    "nyfed_hhdc_files",
    "cdc_injury_deaths_files",
    "cms_marketplace_files",
    "census_bps_files",
    "bls_qcew_api",
    "bea_files",
    "eia_api",
)

#: One bounded geography vintage is enough to exercise every dependent DAG.
FIXTURE_GEOGRAPHY_VINTAGE = 2023

#: Production-scale geography counts.
#
# The PEP DAG refuses to ingest against a toy dimension: it requires 50 states,
# 3000 counties, and 18000 places before it will touch observations. That guard
# is correct production behaviour, so the harness satisfies it honestly with a
# synthetic dimension of the right shape rather than weakening the check.
GEOGRAPHY_SCALE: dict[str, int] = {"state": 50, "county": 3143, "place": 19000}

#: Real anchor geographies the reviewed provider fixtures resolve against.
ANCHOR_GEOGRAPHIES: tuple[tuple[str, str, str | None, str | None, str], ...] = (
    ("state", "01", None, None, "Alabama"),
    ("state", "11", None, None, "District of Columbia"),
    ("state", "48", None, None, "Texas"),
    ("county", "01", "001", None, "Autauga County"),
    ("county", "11", "001", None, "District of Columbia"),
    ("county", "48", "301", None, "Loving County"),
    ("place", "11", None, "50000", "Washington city"),
    # Wisconsin anchors back the reviewed FBI agency sample: the county names
    # are the authoritative Census names its provider county labels must match
    # exactly, and the two places are the reviewed agency-to-place crosswalk.
    ("state", "55", None, None, "Wisconsin"),
    ("county", "55", "009", None, "Brown County"),
    ("county", "55", "025", None, "Dane County"),
    ("county", "55", "105", None, "Rock County"),
    ("place", "55", None, "22575", "Edgerton city"),
    ("place", "55", None, "25950", "Fitchburg city"),
)


def build_geography_records(geo_type: str) -> list[dict[str, Any]]:
    """Generate one production-scale, deterministic geography level.

    Identity is synthetic but structurally faithful: canonical FIPS widths,
    stable ordering, and the real anchor geographies the reviewed provider
    fixtures reference, so resolution exercises the same code paths. Codes are
    enumerated rather than derived by modulo, so every level reaches its target
    count instead of exhausting a smaller cyclic key space.
    """
    records = [
        {
            "geo_type": kind,
            "state_fips": state,
            "county_fips": county,
            "place_fips": place,
            "name": name,
        }
        for kind, state, county, place, name in ANCHOR_GEOGRAPHIES
        if kind == geo_type
    ]
    seen = {
        (item["state_fips"], item["county_fips"], item["place_fips"])
        for item in records
    }
    target = GEOGRAPHY_SCALE[geo_type]

    def add(state: str, county: str | None, place: str | None, name: str) -> bool:
        key = (state, county, place)
        if key not in seen:
            seen.add(key)
            records.append(
                {
                    "geo_type": geo_type,
                    "state_fips": state,
                    "county_fips": county,
                    "place_fips": place,
                    "name": name,
                }
            )
        return len(records) >= target

    if geo_type == "state":
        for index in range(1, 100):
            if add(f"{index:02d}", None, None, f"Synthetic State {index:02d}"):
                return records
        raise AssertionError(f"could not reach {target} state records")

    for state in [entry["state_fips"] for entry in build_geography_records("state")]:
        for ordinal in range(1, 1000):
            if geo_type == "county":
                filled = add(
                    state, f"{ordinal:03d}", None, f"County {state}{ordinal:03d}"
                )
            else:
                filled = add(
                    state, None, f"{ordinal:05d}", f"Place {state}{ordinal:05d}"
                )
            if filled:
                return records
    raise AssertionError(f"could not reach {target} {geo_type} records")


def _padded_geoid(entry: dict[str, Any]) -> str:
    """Return the canonical zero-padded GEOID for one geography record."""
    if entry["geo_type"] == "state":
        return entry["state_fips"]
    if entry["geo_type"] == "county":
        return f"{entry['state_fips']}{entry['county_fips']}"
    return f"{entry['state_fips']}{entry['place_fips']}"


#: Deterministic synthetic boundary lattice.
#
# Every geography once shared a single polygon. That made every same-state
# county/place pair intersect, so `reconcile_relationships` published 3.1M
# bridge rows whose `overlap_weight` was always exactly 1 and whose
# `overlap_area_m2` had one distinct value across every row -- the ratio, its
# divide-by-zero guard, and the LEAST() clamp were never exercised at all, and
# the spatial join paid for a cross product with no production analogue.
#
# The lattice keeps the fixture synthetic and deterministic while giving each
# geography its own footprint: states tile a degree grid, counties tile their
# state, and places sit on the same cell grid shifted by a fraction of a cell
# so each one straddles up to four counties. Because the shift is a fraction
# rather than a whole cell, an interior place's overlap weights are unequal and
# sum to exactly 1 -- an invariant a wrong denominator or a missing clamp
# breaks.
BOUNDARY_ORIGIN_LON = -125.0
BOUNDARY_ORIGIN_LAT = 25.0

#: 10 x 5 one-degree cells hold the 50 states without leaving the CONUS window.
BOUNDARY_STATE_COLUMNS = 10

#: 34 x 34 = 1156 county cells per state, comfortably above the 999 a state
#: level reaches before `build_geography_records` moves to the next state.
BOUNDARY_COUNTY_GRID = 34

#: Fraction of a county cell by which a place is shifted. Asymmetric on purpose:
#: equal offsets would give four identical 0.25 weights and prove less.
BOUNDARY_PLACE_OFFSET_X = 0.3
BOUNDARY_PLACE_OFFSET_Y = 0.4


@lru_cache(maxsize=None)
def _state_lattice_index() -> dict[str, int]:
    """Map each state FIPS to its cell in the lattice, in generated order."""
    return {
        entry["state_fips"]: index
        for index, entry in enumerate(build_geography_records("state"))
    }


def _boundary_polygon(lon0: float, lat0: float, lon1: float, lat1: float) -> str:
    """Return one closed axis-aligned GeoJSON box."""
    return json.dumps(
        {
            "type": "Polygon",
            "coordinates": [
                [
                    [lon0, lat0],
                    [lon1, lat0],
                    [lon1, lat1],
                    [lon0, lat1],
                    [lon0, lat0],
                ]
            ],
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def geography_boundary(geo_type: str, entry: dict[str, Any], ordinal: int) -> str:
    """Return one geography's deterministic boundary within the lattice.

    ``ordinal`` is the geography's position among those of its own type inside
    its state, so a county and the place that straddles it share a cell index.
    """
    index = _state_lattice_index()[entry["state_fips"]]
    lon0 = BOUNDARY_ORIGIN_LON + (index % BOUNDARY_STATE_COLUMNS)
    lat0 = BOUNDARY_ORIGIN_LAT + (index // BOUNDARY_STATE_COLUMNS)
    if geo_type == "state":
        return _boundary_polygon(lon0, lat0, lon0 + 1.0, lat0 + 1.0)

    cell = 1.0 / BOUNDARY_COUNTY_GRID
    column = ordinal % BOUNDARY_COUNTY_GRID
    row = ordinal // BOUNDARY_COUNTY_GRID
    if geo_type == "county":
        return _boundary_polygon(
            lon0 + column * cell,
            lat0 + row * cell,
            lon0 + (column + 1) * cell,
            lat0 + (row + 1) * cell,
        )

    shifted_column = column + BOUNDARY_PLACE_OFFSET_X
    shifted_row = row + BOUNDARY_PLACE_OFFSET_Y
    return _boundary_polygon(
        lon0 + shifted_column * cell,
        lat0 + shifted_row * cell,
        lon0 + (shifted_column + 1) * cell,
        lat0 + (shifted_row + 1) * cell,
    )


def build_sub_county_geographies(geo_type: str) -> list[tuple[Any, str]]:
    """One tract per anchor county, cut from its county's cell, and one ZCTA per anchor state.

    The sub-county snapshot (sub-county-geography) only needs enough to
    exercise refusal, containment and overlap, not production scale: each
    tract sits inside its county's lattice cell, and each ZCTA covers its
    state's first county cell so it overlaps a county.
    """
    from data_ingestion_toolbox.silver_ref import geography_pipeline

    counties = [entry for entry in build_geography_records("county")]
    boundaries = dict(
        ((entry["state_fips"], entry["county_fips"]), boundary)
        for entry, boundary in build_geography_boundaries("county")
    )
    out: list[tuple[Any, str]] = []
    if geo_type == "tract":
        for state, county, _place, _name in [
            (s, c, p, n) for kind, s, c, p, n in ANCHOR_GEOGRAPHIES if kind == "county"
        ]:
            record = geography_pipeline.GeographyRecord(
                "tract",
                geography_pipeline.canonical_geo_id(
                    "tract", state_fips=state, county_fips=county, tract_code="000100"
                ),
                f"{state}{county}000100",
                state,
                county,
                None,
                "Census Tract 1",
                FIXTURE_GEOGRAPHY_VINTAGE,
                tract_code="000100",
            )
            out.append((record, boundaries[(state, county)]))
    else:
        firsts: dict[str, dict[str, Any]] = {}
        for entry in counties:
            firsts.setdefault(entry["state_fips"], entry)
        for ordinal, state in enumerate(
            sorted({s for kind, s, *_ in ANCHOR_GEOGRAPHIES if kind == "state"})
        ):
            zcta = f"{90000 + ordinal:05d}"
            first = firsts[state]
            record = geography_pipeline.GeographyRecord(
                "zcta",
                geography_pipeline.canonical_geo_id("zcta", zcta_code=zcta),
                zcta,
                None,
                None,
                None,
                f"ZCTA5 {zcta}",
                FIXTURE_GEOGRAPHY_VINTAGE,
                zcta_code=zcta,
            )
            out.append((record, boundaries[(state, first["county_fips"])]))
    return out


def build_geography_boundaries(geo_type: str) -> list[tuple[dict[str, Any], str]]:
    """Pair every generated geography of one level with its lattice boundary."""
    ordinals: dict[str, int] = {}
    paired = []
    for entry in build_geography_records(geo_type):
        state = entry["state_fips"]
        ordinal = ordinals.get(state, 0)
        ordinals[state] = ordinal + 1
        paired.append((entry, geography_boundary(geo_type, entry, ordinal)))
    return paired


def load_fixture(*parts: str) -> Any:
    """Load one reviewed provider fixture by path under ``tests/fixtures``."""
    path = FIXTURE_ROOT.joinpath(*parts)
    text = path.read_text(encoding="utf-8")
    return json.loads(text) if path.suffix == ".json" else text


def stub_response(payload: bytes, *, url: str = "https://fixture.invalid") -> Any:
    """Return a synthetic httpx response carrying fixture bytes."""
    return httpx.Response(
        200,
        request=httpx.Request("GET", url),
        headers={"content-type": "application/octet-stream"},
        content=payload,
    )


#: Credentials the source configurations require before they will build a
#: request. The HTTP boundary is stubbed, so these are fixture values: they
#: exercise the same configuration path without authenticating anything.
FIXTURE_CREDENTIALS: dict[str, str] = {
    "CENSUS_API_KEY": "fixture-census-key",
    "BLS_API_KEY": "fixture-bls-key",
    "FRED_API_KEY": "fixture-fred-key",
    "CDC_SOCRATA_APP_TOKEN": "fixture-cdc-token",
    "FBI_CDE_API_KEY": "fixture-fbi-cde-key",
    "USDA_NASS_API_KEY": "FIXTURE-USDA-NASS-KEY-0000-1111-2222",
    "EIA_API_KEY": "fixture-eia-key",
}


def apply_fixture_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    """Provide fixture provider credentials for the orchestrated run.

    A source DAG whose credential is absent fails at task runtime and then
    retries on its production backoff, which turns a missing fixture into a
    silent multi-minute hang rather than a visible failure.
    """
    for name, value in FIXTURE_CREDENTIALS.items():
        monkeypatch.setenv(name, value)


def disable_task_retries(monkeypatch: pytest.MonkeyPatch, dagbag: Any) -> None:
    """Run each task once so a real defect fails fast instead of backing off.

    Production retry behaviour is owned by the DAG structure tests. Here it only
    hides failures behind minutes of sleeping.
    """
    for dag in dagbag.dags.values():
        for task in dag.tasks:
            monkeypatch.setattr(task, "retries", 0, raising=False)
            monkeypatch.setattr(
                task, "retry_delay", timedelta(seconds=0), raising=False
            )


def register_airflow_runtime(config: PostgresTestConfig) -> None:
    """Point Airflow's warehouse connection and provider pools at the test database.

    The DAGs resolve their database through a real ``PostgresHook``, so the
    connection is registered rather than stubbed. That keeps hook construction,
    connection resolution, and pool assignment inside the tested surface.
    """
    from airflow import settings
    from airflow.models import Connection, Pool
    from airflow.utils.db import initdb

    # The quality assessment stamps its evidence with the commit under test;
    # the orchestrated tier pins a deterministic sha for reproducible runs.
    os.environ.setdefault("DATA_QUALITY_COMMIT_SHA", "0" * 39 + "1")

    initdb()
    session = settings.Session()
    try:
        existing = (
            session.query(Connection)
            .filter(Connection.conn_id == WAREHOUSE_CONN_ID)
            .one_or_none()
        )
        if existing is not None:
            session.delete(existing)
            session.commit()
        session.add(
            Connection(
                conn_id=WAREHOUSE_CONN_ID,
                conn_type="postgres",
                host=config.host,
                port=config.port,
                login=config.user,
                password=config.password,
                schema=config.database,
            )
        )
        for pool in (*PROVIDER_POOLS, "analytics_export_writer"):
            if session.query(Pool).filter(Pool.pool == pool).one_or_none() is None:
                session.add(
                    Pool(
                        pool=pool,
                        slots=1 if pool == "analytics_export_writer" else 4,
                        description="disposable DAG execution",
                        include_deferred=False,
                    )
                )
        session.commit()
    finally:
        session.close()


#: Trigger configuration for DAGs whose orchestrated run needs one. The
#: quality assessment runs its daily sweep here: the weekly/monthly full
#: reconciliation asserts the complete registered scope, which the bounded
#: orchestrated fixtures deliberately do not load.
DAG_RUN_CONF: dict[str, dict[str, Any]] = {
    "warehouse_data_quality": {"cadence": "daily"},
    # The LODES backfill of never-loaded years runs in this process (spawned
    # workers would not see the stubbed provider) and for one year, every
    # state: the whole 2002-2022 history adds a thousand state-years to a
    # tier with a time budget. The unit suite covers the full plan (ETL-110).
    "census_lodes_ingest": {"backfill_workers": 1, "backfill_years": [2022]},
}


def run_dag(dagbag: Any, dag_id: str, *, logical_date: datetime | None = None) -> Any:
    """Execute one production DAG as a real DagRun and return it.

    ``DAG.test`` runs every task in-process without a scheduler, executor, or
    webserver, which is exactly the simulated Airflow environment this tier
    needs. It records failures on the task instances rather than raising, so
    callers must assert on the resulting states.
    """
    dag = dagbag.dags.get(dag_id)
    if dag is None:
        raise AssertionError(
            f"DAG '{dag_id}' is missing from the DagBag; "
            f"import errors: {dagbag.import_errors}"
        )
    return dag.test(
        execution_date=logical_date or datetime(2026, 1, 1, tzinfo=timezone.utc),
        run_conf=DAG_RUN_CONF.get(dag_id),
    )


def assert_dag_run_succeeded(dag_run: Any, dag_id: str) -> dict[str, str]:
    """Fail with every unsuccessful task named, not just the first one.

    A mapped task has one instance per map index, all sharing its task id;
    keyed by task id alone, the last index hid every earlier one's state, so a
    failed expansion surfaced only as its downstream tasks' ``upstream_failed``.
    """
    states = {
        (
            f"{instance.task_id}[{instance.map_index}]"
            if instance.map_index >= 0
            else instance.task_id
        ): instance.state
        for instance in sorted(
            dag_run.get_task_instances(),
            key=lambda item: (item.task_id, item.map_index),
        )
    }
    unsuccessful = {
        task_id: state for task_id, state in states.items() if state != "success"
    }
    assert not unsuccessful, (
        f"DAG '{dag_id}' finished {dag_run.state} with unsuccessful task(s): "
        + ", ".join(f"{task}={state}" for task, state in sorted(unsuccessful.items()))
    )
    assert states, f"DAG '{dag_id}' produced no task instances."
    return states


AREA_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "silver_ref" / "area"


def stub_geography_downloads(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace the TIGER/Gazetteer downloads with one bounded fixture vintage.

    Capture control, the geography repository, and every warehouse write stay
    real; only the provider bytes and the vintage discovery probes are replaced,
    so the DAG still exercises capture lineage and dimension loading.
    """
    from data_ingestion_toolbox.silver_ref import geography_pipeline

    monkeypatch.setattr(
        geography_pipeline,
        "resolve_latest_complete_year",
        lambda **_kwargs: FIXTURE_GEOGRAPHY_VINTAGE,
    )
    monkeypatch.setattr(
        geography_pipeline,
        "resolve_complete_years",
        lambda **_kwargs: [FIXTURE_GEOGRAPHY_VINTAGE],
    )
    monkeypatch.setattr(
        geography_pipeline,
        "resolve_historical_county_years",
        lambda *_args, **_kwargs: [FIXTURE_GEOGRAPHY_VINTAGE],
    )

    def download(client: Any, url: str, **_kwargs: Any) -> Any:
        # The region and CBSA files are parsed for real, from the reviewed
        # excerpts (grocery-and-gasoline-prices); every other asset's parser
        # is replaced below.
        for name in ("NST-EST2024-ALLDATA", "cbsa-est2024-alldata"):
            if url.endswith(f"{name}.csv"):
                return stub_response(
                    (AREA_FIXTURES / f"{name}.excerpt.csv").read_bytes(), url=url
                )
        if url.startswith("https://apps.bea.gov/regional/zip/"):
            name = url.rsplit("/", 1)[-1]
            return stub_response(
                (AREA_FIXTURES.parents[1] / "bea" / name).read_bytes(), url=url
            )
        if url.endswith("/cu/cu.area"):
            return stub_response(
                (AREA_FIXTURES.parent / "provider_areas" / "bls_cu.area").read_bytes(),
                url=url,
            )
        return stub_response(url.encode(), url=url)

    monkeypatch.setattr(geography_pipeline, "_download_with_retry", download)

    def parse_attributes(
        _payload: bytes, *, geo_type: str, geography_vintage: int
    ) -> list[Any]:
        if geo_type in {"tract", "zcta"}:
            return [
                record for record, _boundary in build_sub_county_geographies(geo_type)
            ]
        return [
            geography_pipeline.GeographyRecord(
                geo_type,
                geography_pipeline.canonical_geo_id(
                    geo_type,
                    state_fips=entry["state_fips"],
                    county_fips=entry["county_fips"],
                    place_fips=entry["place_fips"],
                ),
                _padded_geoid(entry),
                entry["state_fips"],
                entry["county_fips"],
                entry["place_fips"],
                entry["name"],
                geography_vintage,
            )
            for entry in build_geography_records(geo_type)
        ]

    def parse_geometry(
        _payload: bytes, *, geo_type: str, boundary_vintage: int
    ) -> list[Any]:
        if geo_type in {"tract", "zcta"}:
            return [
                geography_pipeline.GeometryRecord(
                    record.geo_id, boundary_vintage, boundary
                )
                for record, boundary in build_sub_county_geographies(geo_type)
            ]
        return [
            geography_pipeline.GeometryRecord(
                geography_pipeline.canonical_geo_id(
                    geo_type,
                    state_fips=entry["state_fips"],
                    county_fips=entry["county_fips"],
                    place_fips=entry["place_fips"],
                ),
                boundary_vintage,
                boundary,
            )
            for entry, boundary in build_geography_boundaries(geo_type)
        ]

    monkeypatch.setattr(geography_pipeline, "parse_gazetteer_capture", parse_attributes)
    monkeypatch.setattr(
        geography_pipeline, "parse_legacy_county_gazetteer_capture", parse_attributes
    )
    # Census 2000 tracts and places come from a relationship file and a
    # fixed-width Gazetteer, and 1990's from the STF1A headers; the fixture
    # publishes the same bounded geographies for those vintages.
    monkeypatch.setattr(
        geography_pipeline,
        "parse_tract_relationship_2000_capture",
        lambda payload, *, geography_vintage: parse_attributes(
            payload, geo_type="tract", geography_vintage=geography_vintage
        ),
    )
    monkeypatch.setattr(
        geography_pipeline,
        "parse_place_gazetteer_2000_capture",
        lambda payload, *, geography_vintage: parse_attributes(
            payload, geo_type="place", geography_vintage=geography_vintage
        ),
    )
    monkeypatch.setattr(
        geography_pipeline,
        "parse_stf1990_header_capture",
        lambda payload, *, geo_type, geography_vintage: parse_attributes(
            payload, geo_type=geo_type, geography_vintage=geography_vintage
        ),
    )
    monkeypatch.setattr(geography_pipeline, "parse_boundary_capture", parse_geometry)

    # The CBSA cartographic boundary (tiles-places-and-metros): one box per
    # CBSA the reviewed delineation excerpt lists, north of the state lattice
    # so a metro polygon never overlaps a fixture county or place.
    from data_ingestion_toolbox.silver_ref import area_geography

    def parse_metro_geometry(
        payload: bytes, *, geo_type: str, boundary_vintage: int
    ) -> list[Any]:
        if geo_type != "metro":
            return parse_geometry(
                payload, geo_type=geo_type, boundary_vintage=boundary_vintage
            )
        excerpt = (AREA_FIXTURES / "cbsa-est2024-alldata.excerpt.csv").read_text(
            encoding="latin-1"
        )
        codes = sorted(
            {
                row["CBSA"]
                for row in csv.DictReader(io.StringIO(excerpt))
                if row.get("CBSA")
            }
        )
        return [
            geography_pipeline.GeometryRecord(
                geography_pipeline.canonical_geo_id("metro", area_code=code),
                boundary_vintage,
                _boundary_polygon(-100.0 + ordinal, 45.0, -100.0 + ordinal + 0.5, 45.5),
            )
            for ordinal, code in enumerate(codes)
        ]

    monkeypatch.setattr(area_geography, "parse_boundary_capture", parse_metro_geometry)
    # The fixture publishes one bounded set of tracts for every vintage, so the
    # decade relationship files have no parts to cross; their capture still
    # runs (tract-crosswalk), and the parse is tested against real excerpts.
    from data_ingestion_toolbox.silver_ref import tract_crosswalk

    for earlier in tract_crosswalk.PARSERS:
        monkeypatch.setitem(tract_crosswalk.PARSERS, earlier, lambda _payload: [])


def stub_cdc_socrata(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed CDC Socrata fixtures instead of the live provider."""
    from data_ingestion_toolbox.cdc import capture as cdc_capture
    from data_ingestion_toolbox.cdc.client import (
        SocrataMetadataResponse,
        SocrataPage,
        page_parameters,
    )

    payloads = {
        "cdi": (
            load_fixture("cdc", "cdi_metadata.json"),
            load_fixture("cdc", "cdi_observations.json"),
        ),
        "places_county": (
            load_fixture("cdc", "places_county_metadata.json"),
            load_fixture("cdc", "places_county_observations.json"),
        ),
        "places_tract": (
            load_fixture("cdc", "places_tract_metadata.json"),
            [
                row
                for offset in (0, 2000, 4000)
                for row in load_fixture(
                    "cdc", f"places_tract_dane_offset_{offset}.json"
                )
            ],
        ),
    }

    def resolve(asset: Any) -> tuple[Any, Any]:
        key = "cdi" if "cdi" in str(asset.asset_id).lower() else asset.asset_id
        for candidate, value in payloads.items():
            if candidate in str(getattr(asset, "product_code", "")).lower():
                return value
        return payloads.get(key, payloads["cdi"])

    def metadata(asset: Any, **_kwargs: Any) -> SocrataMetadataResponse:
        document, _ = resolve(asset)
        return SocrataMetadataResponse(
            json.dumps(document).encode("utf-8"),
            {"content-type": "application/json"},
            200,
        )

    def page(
        asset: Any, *, offset: int = 0, page_size: int | None = None, **kwargs: Any
    ):
        _, rows = resolve(asset)
        window = rows[offset : offset + (page_size or len(rows))]
        return SocrataPage(
            page_parameters(asset, page_size=page_size or len(rows), offset=offset),
            json.dumps(window).encode("utf-8"),
            {"content-type": "application/json"},
            200,
            len(window),
        )

    def count(asset: Any, **_kwargs: Any) -> SocrataPage:
        _, rows = resolve(asset)
        return SocrataPage(
            {"$select": "count(*)"},
            json.dumps([{"count": str(len(rows))}]).encode("utf-8"),
            {"content-type": "application/json"},
            200,
            1,
        )

    monkeypatch.setattr(cdc_capture, "fetch_socrata_metadata", metadata)
    monkeypatch.setattr(cdc_capture, "fetch_socrata_page", page)
    monkeypatch.setattr(cdc_capture, "fetch_socrata_count", count)


def stub_fbi_cde(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed FBI CDE fixtures instead of the live provider.

    The FBI DAG captures an agency reference slice per state before it captures
    any agency observation, and replay refuses to publish an agency slice whose
    reference slice does not identify it. Both boundaries therefore need
    fixtures, and each answers the actual request rather than one flat payload.

    Every product registers all documented states, but reviewed fixtures exist
    for a few only, so the registry the DAG resolves at task runtime is narrowed
    to Wisconsin exactly as the database tiers narrow it (``fixture_scoped``).
    Without it the first unfixtured state (``AL``) fails every capture.
    """
    from data_ingestion_toolbox.fbi_ucr import capture as fbi_capture
    from data_ingestion_toolbox.fbi_ucr import registry as fbi_registry
    from data_ingestion_toolbox.fbi_ucr.client import (
        CdeResponse,
        observation_parameters,
    )
    from tests.support.fbi_release import fixture_scoped

    monkeypatch.setattr(
        fbi_registry,
        "ALL_PRODUCTS",
        tuple(fixture_scoped(product) for product in fbi_registry.ALL_PRODUCTS),
    )

    def response(endpoint: str, parameters: dict, name: str) -> CdeResponse:
        payload = json.dumps(load_fixture("fbi_ucr", f"{name}.json")).encode("utf-8")
        return CdeResponse(
            endpoint, parameters, payload, {"content-type": "application/json"}, 200
        )

    def observations(product: Any, subject: Any, **_kwargs: Any) -> CdeResponse:
        names = {
            "national": f"summarized_national_{product.offense_code}",
            "state": (
                f"summarized_state_{subject.subject_code}_{product.offense_code}"
            ),
            "agency": (
                f"summarized_agency_{subject.subject_code}_{product.offense_code}"
            ),
        }
        name = names.get(subject.subject_type)
        if name is None:
            raise AssertionError(
                f"No FBI fixture registered for subject {subject.slice_key}"
            )
        return response(
            product.observation_endpoint(subject),
            observation_parameters(product),
            name,
        )

    def directory(state_code: str, **_kwargs: Any) -> CdeResponse:
        return response(
            f"/agency/byStateAbbr/{state_code}", {}, f"agency_directory_{state_code}"
        )

    monkeypatch.setattr(fbi_capture, "fetch_summarized_observations", observations)
    monkeypatch.setattr(fbi_capture, "fetch_agency_directory", directory)
    stub_fbi_return_a(monkeypatch)


def stub_fbi_return_a(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the Return A master files from the 2023 sample (ETL-122).

    The registry is narrowed to 2024 and 2023: 2024, the newest, answers "not
    found" as an unpublished file does, so the scheduled task's
    ``not_published`` path runs too; 2023 is the verbatim 49-record sample.
    """
    import io
    import zipfile
    from datetime import date

    from data_ingestion_toolbox.fbi_ucr.return_a import load as return_a_load
    from data_ingestion_toolbox.fbi_ucr.return_a import registry as return_a_registry
    from data_ingestion_toolbox.fbi_ucr.return_a.fetch import (
        FetchedFile,
        ReturnAFetchError,
        object_key,
    )

    sample = FIXTURE_ROOT / "fbi_ucr" / "return_a" / "reta-2023-sample.txt"

    def fetch_year(year: int) -> FetchedFile:
        if year != 2023:
            raise ReturnAFetchError("HTTP 404", status_code=404)
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            member = zipfile.ZipInfo("reta-2023.txt", date_time=(2026, 8, 20, 0, 0, 0))
            archive.writestr(member, sample.read_bytes())
        return FetchedFile(
            data_year=2023,
            object_key=object_key(2023),
            payload=buffer.getvalue(),
            last_modified=date(2026, 8, 20),
            http_status=200,
            response_headers={"Content-Type": "application/zip"},
        )

    monkeypatch.setattr(return_a_registry, "registered_years", lambda: [2024, 2023])
    monkeypatch.setattr(return_a_load, "fetch_year", fetch_year)


def stub_usda_nass_quick_stats(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed USDA NASS fixtures instead of the live Quick Stats API.

    The NASS pipeline preflights every registered slice through ``get_counts``
    and refuses to publish a release whose retrieval disagrees with its own
    preflight, so this stub answers the actual request: it resolves the product
    and aggregate level from the requested slice and reports a count that
    matches the rows it then serves. The reviewed sample covers one year per
    product, so the requested year is stamped onto the served rows rather than
    the sample being widened; every other field stays exactly as reviewed.
    """
    from data_ingestion_toolbox.usda_nass import capture as nass_capture
    from data_ingestion_toolbox.usda_nass.client import (
        NassCountResponse,
        NassDataResponse,
        count_parameters,
        data_parameters,
    )

    def rows_for(product: Any, item: Any) -> list[dict[str, Any]]:
        document = load_fixture("usda_nass", f"{product.product_id}.json")
        level = document["slices"].get(item.agg_level_desc)
        if level is None:
            raise AssertionError(
                f"No USDA NASS fixture registered for {product.product_id} "
                f"at {item.agg_level_desc}"
            )
        return [{**row, "year": str(item.year)} for row in level["data"]["data"]]

    def count(product: Any, item: Any, **_kwargs: Any) -> NassCountResponse:
        rows = rows_for(product, item)
        payload = json.dumps({"count": str(len(rows))}).encode("utf-8")
        return NassCountResponse(
            count_parameters(product, item),
            payload,
            {"content-type": "application/json"},
            200,
            len(rows),
        )

    def records(product: Any, item: Any, **_kwargs: Any) -> NassDataResponse:
        rows = rows_for(product, item)
        payload = json.dumps({"data": rows}).encode("utf-8")
        return NassDataResponse(
            data_parameters(product, item),
            payload,
            {"content-type": "application/json"},
            200,
            len(rows),
        )

    monkeypatch.setattr(nass_capture, "fetch_slice_count", count)
    monkeypatch.setattr(nass_capture, "fetch_slice_records", records)


def stub_eia(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed EIA answers: the gasoline window, the area facet,
    and each home energy route's answer (home-heating-fuel-prices)."""
    from data_ingestion_toolbox.eia import client as eia_client

    window = (FIXTURE_ROOT / "eia" / "weekly_2026-08-31_2026-09-07.json").read_bytes()
    facet = (FIXTURE_ROOT / "eia" / "duoarea_facet.json").read_bytes()
    energy = FIXTURE_ROOT / "eia" / "energy"
    by_route = {
        "electricity/retail-sales/data/": energy / "data_electricity.json",
        "natural-gas/pri/sum/data/": energy / "data_natgas.json",
        "petroleum/pri/wfr/data/": energy / "data_wfr_winter.json",
    }

    def get(self: Any, route: str, params: Any, **_kwargs: Any) -> Any:
        diesel = ("facets[product][]", "EPD2D") in list(params)
        if route.endswith("facet/duoarea/"):
            payload = facet
        elif diesel:
            payload = (energy / "data_diesel.json").read_bytes()
        elif route in by_route:
            payload = by_route[route].read_bytes()
        else:
            payload = window
        return eia_client.EiaResponse(
            route, payload, {"content-type": "application/json"}, 200
        )

    monkeypatch.setattr(eia_client.EiaClient, "get", get)


def stub_bea_regional(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed BEA zips: every registered table's zip has one."""
    from data_ingestion_toolbox.bea import capture as bea_capture
    from data_ingestion_toolbox.bea.client import BeaFile

    def fetch(table: Any, **_kwargs: Any) -> BeaFile:
        # A table published inside another table's zip reads that zip.
        path = FIXTURE_ROOT / "bea" / table.path.lstrip("/")
        if not path.is_file():
            raise AssertionError(f"no BEA fixture for {table.code}")
        return BeaFile(
            table.path,
            {"table": table.code},
            path.read_bytes(),
            {"content-type": "application/zip"},
            200,
        )

    monkeypatch.setattr(bea_capture, "fetch_table", fetch)


def stub_bls_qcew(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed QCEW slices; a period with no fixture answers 404.

    The fixtures are one quarter and one annual average. Every other period
    the DAG asks for is the interface's own "not published" answer, which is
    a recorded empty slice rather than a failure.
    """
    from data_ingestion_toolbox.bls_qcew import capture as qcew_capture
    from data_ingestion_toolbox.bls_qcew.client import QcewSlice

    def fetch(year: int, period: str, industry: Any, **_kwargs: Any) -> QcewSlice:
        parameters = {
            "year": str(year),
            "period": period,
            "industry_code": industry.code,
        }
        path = (
            FIXTURE_ROOT
            / "bls_qcew"
            / f"{year}_{period}_industry_{industry.slice_code}.csv"
        )
        endpoint = f"/{year}/{period}/industry/{industry.slice_code}.csv"
        if not path.is_file():
            return QcewSlice(endpoint, parameters, b"", {}, 404)
        return QcewSlice(
            endpoint, parameters, path.read_bytes(), {"content-type": "text/csv"}, 200
        )

    monkeypatch.setattr(qcew_capture, "fetch_slice", fetch)
    monkeypatch.setattr(qcew_capture, "pause", lambda _seconds: None)


def stub_census_building_permits(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed Building Permits files; any other file answers 404."""
    from data_ingestion_toolbox.census_bps import capture as bps_capture
    from data_ingestion_toolbox.census_bps.client import BpsFile

    fixtures = {
        "/County/co2403c.txt": "County_co2403c.txt",
        "/County/co2412y.txt": "County_co2412y.txt",
        "/State/st2403c.txt": "State_st2403c.txt",
        "/Place/South Region/so2024a.txt": "Place_South_so2024a.txt",
    }

    def fetch(item: Any, **_kwargs: Any) -> BpsFile:
        parameters = {
            "slice": item.slice_key,
            "frequency": item.frequency,
            "year": str(item.year),
            "month": str(item.month),
        }
        name = fixtures.get(item.path)
        if name is None:
            return BpsFile(item.path, parameters, b"", {}, 404)
        payload = (FIXTURE_ROOT / "census_bps" / name).read_bytes()
        return BpsFile(
            item.path, parameters, payload, {"content-type": "text/plain"}, 200
        )

    monkeypatch.setattr(bps_capture, "fetch_file", fetch)
    monkeypatch.setattr(bps_capture, "pause", lambda _seconds: None)


def stub_census_saipe_sahie(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the checked-in SAIPE/SAHIE responses; other years answer 204.

    The fixtures are one estimate year. A year the DAG asks for that has no
    fixture is the API's own "not published" answer, which is a recorded
    empty slice rather than a failure.
    """
    from data_ingestion_toolbox.census_saipe_sahie import capture as sae_capture
    from data_ingestion_toolbox.census_saipe_sahie.client import SaeSlice

    def fetch(dataset: Any, *, year: int, geo_level: str, **_kwargs: Any) -> SaeSlice:
        parameters = dataset.request_parameters(year=year, geo_level=geo_level)
        path = (
            FIXTURE_ROOT
            / "census_saipe_sahie"
            / f"{dataset.dataset_id}_{year}_{geo_level}.json"
        )
        if not path.is_file():
            return SaeSlice(dataset.api_path, parameters, b"", {}, 204)
        return SaeSlice(
            dataset.api_path,
            parameters,
            path.read_bytes(),
            {"content-type": "application/json;charset=utf-8"},
            200,
        )

    monkeypatch.setattr(sae_capture, "fetch_slice", fetch)


def stub_census_decennial(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the checked-in 2020 Census responses; other slices answer 204.

    The fixtures are the nation, every state, Wisconsin's counties and Dane
    County's tracts. Another state's tracts are the API's own "nothing here"
    answer, a recorded empty slice rather than a failure.
    """
    from data_ingestion_toolbox.census_decennial import capture as decennial_capture
    from data_ingestion_toolbox.census_decennial.client import DecennialResponse

    def fetch(dataset: Any, *, slice_: Any, **_kwargs: Any) -> DecennialResponse:
        parameters = dataset.request_parameters(slice_)
        scope = "all" if slice_.scope == "*" else slice_.scope
        path = (
            FIXTURE_ROOT
            / "census_decennial"
            / f"{dataset.dataset_id}_{slice_.geo_level}_{scope}.json"
        )
        if not path.is_file():
            return DecennialResponse(dataset.api_path, parameters, b"", {}, 204)
        return DecennialResponse(
            dataset.api_path,
            parameters,
            path.read_bytes(),
            {"content-type": "application/json;charset=utf-8"},
            200,
        )

    monkeypatch.setattr(decennial_capture, "fetch_slice", fetch)


def stub_cms_ltc(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the CMS catalog excerpt and the three Wisconsin CSV fixtures.

    The catalog is cut to the releases a fixture holds, so a run reads those
    three and nothing else.
    """
    from data_ingestion_toolbox.cms_ltc import capture as cms_capture
    from data_ingestion_toolbox.cms_ltc.client import CmsResponse, check_file
    from tests.support import cms_ltc as cms_support

    def catalog(**_kwargs: Any) -> CmsResponse:
        return CmsResponse(
            "/data.json",
            cms_support.fixture_catalog_bytes(),
            {"content-type": "application/json"},
            200,
        )

    def fetch(url: str, series: Any, **_kwargs: Any) -> CmsResponse:
        name = cms_support.fixture_url_map()[url]
        payload = cms_support.file_bytes(name)
        check_file(payload, series, name)
        return CmsResponse(name, payload, {"content-type": "text/csv"}, 200)

    monkeypatch.setattr(cms_capture, "fetch_catalog", catalog)
    monkeypatch.setattr(cms_capture, "fetch_file", fetch)


def stub_nces_ipeds(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the IPEDS fixture zips; every other file answers 404, unpaced."""
    from data_ingestion_toolbox.nces_ipeds import capture as ipeds_capture
    from data_ingestion_toolbox.nces_ipeds.client import (
        IpedsNotPublished,
        IpedsResponse,
        check_zip,
    )
    from data_ingestion_toolbox.nces_ipeds.config import DATA_BASE_URL
    from tests.support import nces_ipeds as ipeds_support

    def fetch(url: str, **_kwargs: Any) -> IpedsResponse:
        name = url.removeprefix(DATA_BASE_URL)
        if name not in ipeds_support.FIXTURE_FILES:
            raise IpedsNotPublished(name, code="not_published", status=404)
        payload = ipeds_support.fixture_bytes(ipeds_support.FIXTURE_FILES[name])
        check_zip(payload, name)
        return IpedsResponse(name, payload, {"content-type": "application/zip"}, 200)

    monkeypatch.setattr(ipeds_capture, "fetch_file", fetch)
    monkeypatch.setattr(ipeds_capture, "pause_between_files", lambda _config: None)


def stub_cdc_ilinet(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the FluView init and the three ILINet downloads."""
    from data_ingestion_toolbox.cdc_ilinet import capture as ilinet_capture
    from data_ingestion_toolbox.cdc_ilinet.client import fetch_download, fetch_init
    from tests.support.cdc_ilinet import FixtureClient

    def init(**kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient()
        return fetch_init(**kwargs)

    def download(body: Any, **kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient()
        return fetch_download(body, **kwargs)

    monkeypatch.setattr(ilinet_capture, "fetch_init", init)
    monkeypatch.setattr(ilinet_capture, "fetch_download", download)


def stub_vehicle_registrations(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve WisDOT's index pages, the 2025 Report 28 and MV-1 2023 and 2024.

    Every other MV-1 year answers 404, which the capture records as not
    posted, exactly as FHWA answers a year it has not published.
    """
    from data_ingestion_toolbox.vehicle_registrations import capture as vehicle_capture
    from data_ingestion_toolbox.vehicle_registrations.client import fetch_document
    from tests.support.vehicle_registrations import FixtureClient

    def document(*args: Any, **kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient()
        return fetch_document(*args, **kwargs)

    monkeypatch.setattr(vehicle_capture, "fetch_document", document)


def stub_religion_census(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the test studies: 1952-1990 cut files, a held stand-in and a
    made-up 2020 workbook pair (no 2000-2020 file is checked in)."""
    from data_ingestion_toolbox.religion_census import capture as religion_capture
    from data_ingestion_toolbox.religion_census.client import fetch_file
    from tests.support.religion_census import FixtureClient, use_test_studies

    use_test_studies(monkeypatch)

    def one_file(*args: Any, **kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient()
        return fetch_file(*args, **kwargs)

    monkeypatch.setattr(religion_capture, "fetch_file", one_file)


def stub_cdc_covid_cases(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the two fixture state-months, their index and the view document."""
    from data_ingestion_toolbox.cdc_covid_cases import capture as covid_capture
    from data_ingestion_toolbox.cdc_covid_cases.client import (
        fetch_index,
        fetch_metadata,
        fetch_slice,
    )
    from tests.support.cdc_covid_cases import FixtureClient

    def index(**kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient()
        return fetch_index(**kwargs)

    def one_slice(state: str | None, month: str | None, **kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient()
        return fetch_slice(state, month, **kwargs)

    def metadata(**kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient()
        return fetch_metadata(**kwargs)

    monkeypatch.setattr(covid_capture, "fetch_index", index)
    monkeypatch.setattr(covid_capture, "fetch_slice", one_slice)
    monkeypatch.setattr(covid_capture, "fetch_metadata", metadata)


def stub_hhs_hospital_capacity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the Dane County hospital weeks and the view document, unpaced."""
    from data_ingestion_toolbox.hhs_hospital_capacity import capture as hhs_capture
    from data_ingestion_toolbox.hhs_hospital_capacity.client import (
        fetch_metadata,
        fetch_page,
    )
    from tests.support.hhs_hospital_capacity import FixtureClient

    def page(offset: int, **kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient()
        return fetch_page(offset, **kwargs)

    def metadata(**kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient()
        return fetch_metadata(**kwargs)

    monkeypatch.setattr(hhs_capture, "fetch_page", page)
    monkeypatch.setattr(hhs_capture, "fetch_metadata", metadata)


def stub_census_govfin(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed government finance answers; other periods answer 204.

    The fixtures are the 2022 unit-file excerpts, the 2022 annual finance
    answers and the 2024 QTAX answers. A period without a fixture is the
    provider's own "nothing here", a recorded empty slice rather than a
    failure, so the first run's sweep of every registered period completes.
    """
    from data_ingestion_toolbox.census_govfin import capture as govfin_capture
    from data_ingestion_toolbox.census_govfin.client import GovFinResponse
    from tests.support import census_govfin

    archives = census_govfin.unit_archives()
    answers = census_govfin.api_responses()
    periods = {"asslgf": 2022, "qtax": 2024, "cog_units": census_govfin.UNIT_YEAR}

    def fetch(
        dataset_id: str, period: int, slice_key: str, **_kwargs: Any
    ) -> GovFinResponse:
        endpoint, parameters = govfin_capture._request_identity(
            dataset_id, period, slice_key
        )
        payload = (
            archives.get(endpoint)
            if dataset_id == "cog_units"
            else answers.get(f"{endpoint}|{slice_key}")
        )
        if periods[dataset_id] != period or payload is None:
            return GovFinResponse(
                endpoint, parameters, b"", {}, 204, "application/json"
            )
        media_type = (
            "application/zip" if dataset_id == "cog_units" else "application/json"
        )
        return GovFinResponse(
            endpoint, parameters, payload, {"content-type": media_type}, 200, media_type
        )

    monkeypatch.setattr(govfin_capture, "_fetch", fetch)


def stub_irs_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed Delaware SOI files.

    Three of the CSV files have fixtures; the other CSVs answer with their
    registered header and no rows. A zip (before 2011-2012) answers with
    the reviewed Delaware members of its layout. The run captures, replays
    and publishes every file without a network call.
    """
    from data_ingestion_toolbox.irs_migration import capture as irs_capture
    from data_ingestion_toolbox.irs_migration.client import (
        MigrationResponse,
        expected_header,
    )
    from tests.support.irs_migration_zips import zip_payload_for

    def fetch(item: Any, **_kwargs: Any) -> MigrationResponse:
        path = FIXTURE_ROOT / "irs_migration" / item.path.lstrip("/")
        stand_in = zip_payload_for(item.path)
        if stand_in is not None:
            payload = stand_in
        elif path.is_file():
            payload = path.read_bytes()
        else:
            payload = (",".join(expected_header(item)) + "\n").encode("ascii")
        return MigrationResponse(
            item.path,
            {"direction": item.direction, "year_pair": item.year_pair},
            payload,
            {"content-type": "text/csv"},
            200,
        )

    monkeypatch.setattr(irs_capture, "fetch_file", fetch)


def stub_irs_soi(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed Delaware SOI income files.

    Some registered files have fixtures of their own. The others answer with a
    reviewed file of the same layout -- the 1989 workbook zip for a workbook
    year, the 2023 files for a later CSV year -- so every registered file
    captures, replays and publishes without a network call.
    """
    from data_ingestion_toolbox.irs_soi import capture as soi_capture
    from data_ingestion_toolbox.irs_soi.client import SoiResponse
    from data_ingestion_toolbox.irs_soi.registry import CSV, ZIP_XLS, SoiFile

    def fetch(item: Any, **_kwargs: Any) -> SoiResponse:
        directory = FIXTURE_ROOT / "irs_soi"
        reviewed = directory / item.path.lstrip("/")
        if reviewed.is_file():
            path = reviewed
        elif item.container == ZIP_XLS:
            path = directory / "1989countyincome.zip"
        else:
            assert item.container == CSV, item.key
            # The 2023 file of the same kind (2012's names differ, so the
            # name is taken from the registry rather than rewritten).
            path = directory / SoiFile(item.kind, 2023).csv_name
        return SoiResponse(
            item.path,
            {"kind": item.kind, "tax_year": str(item.tax_year)},
            path.read_bytes(),
            {
                "content-type": "text/csv"
                if item.container == CSV
                else "application/zip"
            },
            200,
        )

    monkeypatch.setattr(soi_capture, "fetch_file", fetch)


def stub_bls_atus(monkeypatch: pytest.MonkeyPatch) -> None:
    """Answer every registered ATUS request from the kept BLS answers."""
    from data_ingestion_toolbox.bls_atus import capture as atus_capture
    from data_ingestion_toolbox.bls_atus.client import fetch_request
    from data_ingestion_toolbox.bls_atus.silver_bls_atus import load
    from tests.support.bls_atus import FixtureClient, fixture_config

    def one_request(item: Any, **_kwargs: Any):  # noqa: ANN202
        return fetch_request(item, config=fixture_config(), client=FixtureClient())

    monkeypatch.setattr(atus_capture, "fetch_request", one_request)
    monkeypatch.setattr(load, "_pause", lambda _seconds: None)


def stub_ahrq_meps_ic(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the kept MEPS tables; any other registered file answers with its
    layout's fixture under its own year and place, so every file publishes."""
    from data_ingestion_toolbox.ahrq_meps_ic import capture as meps_capture
    from data_ingestion_toolbox.ahrq_meps_ic.client import fetch_file
    from data_ingestion_toolbox.ahrq_meps_ic.config import AhrqMepsIcConfig
    from data_ingestion_toolbox.ahrq_meps_ic.silver_ahrq_meps_ic import load
    from tests.support.ahrq_meps_ic import FixtureClient

    def one_file(item: Any, **_kwargs: Any):  # noqa: ANN202
        return fetch_file(
            item,
            config=AhrqMepsIcConfig(min_spacing_seconds=0, max_attempts=1),
            client=FixtureClient(fill=True),
        )

    monkeypatch.setattr(meps_capture, "fetch_file", one_file)
    monkeypatch.setattr(load, "_pause", lambda _seconds: None)


def stub_nyfed_hhdc(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the kept household debt workbooks; a later quarter's report
    answers 404, as one not posted yet does."""
    from data_ingestion_toolbox.nyfed_hhdc import capture as hhdc_capture
    from data_ingestion_toolbox.nyfed_hhdc.client import fetch_file
    from data_ingestion_toolbox.nyfed_hhdc.config import NyfedHhdcConfig
    from tests.support.nyfed_hhdc import FixtureClient

    def one_file(item: Any, **_kwargs: Any):  # noqa: ANN202
        return fetch_file(
            item,
            config=NyfedHhdcConfig(min_spacing_seconds=0, max_attempts=1),
            client=FixtureClient(),
        )

    monkeypatch.setattr(hhdc_capture, "fetch_file", one_file)


def stub_cdc_injury_deaths(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the kept CDC rows and view documents for every dataset."""
    from data_ingestion_toolbox.cdc_injury_deaths import capture as injury_capture
    from data_ingestion_toolbox.cdc_injury_deaths.client import fetch_page, fetch_view
    from data_ingestion_toolbox.cdc_injury_deaths.silver_cdc_injury_deaths import load
    from tests.support.cdc_injury_deaths import FixtureClient

    client = FixtureClient()

    def view(dataset: Any, **kwargs: Any):  # noqa: ANN202
        return fetch_view(dataset, config=kwargs.get("config"), client=client)

    def page(dataset: Any, offset: int, **kwargs: Any):  # noqa: ANN202
        return fetch_page(dataset, offset, config=kwargs.get("config"), client=client)

    monkeypatch.setattr(injury_capture, "fetch_view", view)
    monkeypatch.setattr(injury_capture, "fetch_page", page)
    monkeypatch.setattr(load, "_pause", lambda _seconds: None)


def stub_cms_marketplace(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the cut landscape files; a year without one answers with its
    layout's nearest fixture, so every registered file captures and publishes."""
    from data_ingestion_toolbox.cms_marketplace import capture as marketplace_capture
    from data_ingestion_toolbox.cms_marketplace.client import fetch_file
    from data_ingestion_toolbox.cms_marketplace.config import CmsMarketplaceConfig
    from tests.support.cms_marketplace import FixtureClient

    def one_file(item: Any, **_kwargs: Any):  # noqa: ANN202
        return fetch_file(
            item,
            config=CmsMarketplaceConfig(min_spacing_seconds=0, max_attempts=1),
            client=FixtureClient(fill=True),
        )

    monkeypatch.setattr(marketplace_capture, "fetch_file", one_file)


def stub_dol_childcare(monkeypatch: pytest.MonkeyPatch) -> None:
    """Answer DOL's API from the reviewed NDCP fixture records, as the API pages them."""
    from data_ingestion_toolbox.dol_childcare import capture as ndcp_capture
    from data_ingestion_toolbox.dol_childcare.client import (
        NdcpResponse,
        fetch_release,
    )
    from data_ingestion_toolbox.dol_childcare.config import ChildcareConfig
    from tests.support.dol_childcare import FixtureClient

    def fetch(release: Any, **_kwargs: Any) -> NdcpResponse:
        return fetch_release(
            release,
            config=ChildcareConfig(
                min_spacing_seconds=0, max_attempts=1, api_key="fixture-dol-key"
            ),
            client=FixtureClient(),
            sleep=lambda _seconds: None,
        )

    monkeypatch.setattr(ndcp_capture, "fetch_release", fetch)


def stub_census_cbp(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed Delaware County Business Patterns zips.

    Four of the registered files have fixtures. The others answer with the
    2023 file of their level, so every registered file captures, replays
    and publishes without a network call.
    """
    from data_ingestion_toolbox.census_cbp import capture as cbp_capture
    from data_ingestion_toolbox.census_cbp.client import CbpResponse

    def fetch(item: Any, **_kwargs: Any) -> CbpResponse:
        reviewed = (
            FIXTURE_ROOT / "census_cbp" / f"cbp{item.year % 100:02d}{item.suffix}.zip"
        )
        path = (
            reviewed
            if reviewed.is_file()
            else FIXTURE_ROOT / "census_cbp" / f"cbp23{item.suffix}.zip"
        )
        payload = path.read_bytes()
        if not reviewed.is_file():
            import io
            import zipfile

            source = zipfile.ZipFile(io.BytesIO(payload))
            out = io.BytesIO()
            with zipfile.ZipFile(out, "w") as target:
                target.writestr(item.member, source.read(source.namelist()[0]))
            payload = out.getvalue()
        return CbpResponse(
            item.path,
            {"kind": item.kind, "year": str(item.year)},
            payload,
            {"content-type": "application/zip"},
            200,
        )

    monkeypatch.setattr(cbp_capture, "fetch_file", fetch)


def stub_census_lodes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed Delaware LODES files; every other state publishes none.

    Delaware answers with its trimmed files and their checksum files. Any
    other state answers with Delaware's version and a 404 for every checksum
    file, so its run records every file as not published rather than
    reaching the network.
    """
    from data_ingestion_toolbox.census_lodes import capture as lodes_capture
    from data_ingestion_toolbox.census_lodes.client import (
        LodesFetchError,
        LodesResponse,
    )

    root = FIXTURE_ROOT / "census_lodes"

    def fetch(path: str, **_kwargs: Any) -> LodesResponse:
        state, name = path.strip("/").split("/", 1)[0], path.rsplit("/", 1)[1]
        if name == "version.txt":
            payload = (root / "version.txt").read_bytes()
        elif name.endswith(".sha256sum"):
            if state != "de" or not (root / name).is_file():
                raise LodesFetchError(path, code="non_retryable_http", status=404)
            payload = (root / name).read_bytes()
        else:
            payload = (root / name).read_bytes()
        return LodesResponse(
            path, payload, {"content-type": "application/octet-stream"}, 200
        )

    monkeypatch.setattr(lodes_capture, "fetch", fetch)


def stub_epa_aqs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed 2024 monitor file; every other year is header-only."""
    import io
    import zipfile

    from data_ingestion_toolbox.epa_aqs import capture as aqs_capture
    from data_ingestion_toolbox.epa_aqs.client import AqsResponse

    reviewed = (
        FIXTURE_ROOT / "epa_aqs" / "annual_conc_by_monitor_2024.zip"
    ).read_bytes()
    header = (
        zipfile.ZipFile(io.BytesIO(reviewed))
        .read("annual_conc_by_monitor_2024.csv")
        .split(bytes([10]), 1)[0]
    )

    def fetch_file(item: Any, **_kwargs: Any) -> AqsResponse:
        if item.year == 2024:
            payload = reviewed
        else:
            buffer = io.BytesIO()
            with zipfile.ZipFile(buffer, "w") as archive:
                archive.writestr(item.member, header + bytes([10]))
            payload = buffer.getvalue()
        return AqsResponse(item.path, payload, {"content-type": "application/zip"}, 200)

    monkeypatch.setattr(aqs_capture, "fetch_file", fetch_file)


def stub_noaa_normals(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed annual (eleven-station) and monthly (two-station) archives."""
    from data_ingestion_toolbox.noaa_normals import capture as normals_capture
    from data_ingestion_toolbox.noaa_normals.client import NormalsResponse
    from data_ingestion_toolbox.noaa_normals.registry import ANNUAL, PRODUCTS

    reviewed = {
        "annualseasonal": (
            FIXTURE_ROOT / "noaa_normals" / "annualseasonal_by_station.tar.gz"
        ).read_bytes(),
        "monthly": (
            FIXTURE_ROOT / "noaa_normals" / "monthly_by_station.tar.gz"
        ).read_bytes(),
    }

    def fetch_archive(*, product: str = ANNUAL, **_kwargs: Any) -> NormalsResponse:
        return NormalsResponse(
            PRODUCTS[product].path,
            reviewed[product],
            {"content-type": "application/gzip"},
            200,
        )

    monkeypatch.setattr(normals_capture, "fetch_archive", fetch_archive)


def stub_noaa_climdiv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed ten-line county files of the 20261105 release."""
    from data_ingestion_toolbox.noaa_climdiv import capture as climdiv_capture
    from data_ingestion_toolbox.noaa_climdiv.client import (
        ClimdivFile,
        ClimdivResponse,
        check_county_file,
        listed_files,
    )
    from tests.support.noaa_climdiv import fixture_files, listing

    reviewed = fixture_files()

    def fetch_listing(**_kwargs: Any) -> list[ClimdivFile]:
        return listed_files(listing(sorted(reviewed)))

    def fetch_county_file(file: ClimdivFile, **_kwargs: Any) -> ClimdivResponse:
        check_county_file(reviewed[file.name], file)
        return ClimdivResponse(
            file.name, reviewed[file.name], {"content-type": "text/plain"}, 200
        )

    monkeypatch.setattr(climdiv_capture, "fetch_listing", fetch_listing)
    monkeypatch.setattr(climdiv_capture, "fetch_county_file", fetch_county_file)


def stub_treasury_mts(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed Table 9 page (the August and September 2026 statements)."""
    from data_ingestion_toolbox.treasury_mts import capture as mts_capture
    from data_ingestion_toolbox.treasury_mts.client import fetch_page
    from tests.support.treasury_mts import FixtureClient

    def fetch_reviewed_page(page_number: int, **kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient()
        return fetch_page(page_number, **kwargs)

    monkeypatch.setattr(mts_capture, "fetch_page", fetch_reviewed_page)


def stub_usaspending(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed fiscal 2024 answers for every fiscal year the run reads (three agencies)."""
    from data_ingestion_toolbox.usaspending import capture as usaspending_capture
    from data_ingestion_toolbox.usaspending.client import post_search
    from tests.support.usaspending import FixtureClient

    def post_reviewed(path: str, body: Any, **kwargs: Any):  # noqa: ANN202
        kwargs["client"] = FixtureClient(agency_limit=3, any_year=True)
        return post_search(path, body, **kwargs)

    monkeypatch.setattr(usaspending_capture, "post_search", post_reviewed)


def stub_noaa_storm_events(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed zone-county and 1950, 1995 and 2024 details files."""
    from data_ingestion_toolbox.noaa_storm_events import capture as storm_capture
    from data_ingestion_toolbox.noaa_storm_events.client import (
        SourceFile,
        StormEventsResponse,
        check_details_file,
        check_zone_file,
        listed_details_files,
        listed_zone_files,
    )
    from tests.support.noaa_storm_events import fixture_files, page

    reviewed = fixture_files()

    def fetch_listing(**_kwargs: Any) -> list[SourceFile]:
        zones = sorted(name for name in reviewed if name.endswith(".dbx"))
        details = sorted(name for name in reviewed if name.endswith(".csv.gz"))
        return listed_zone_files(page(zones)) + listed_details_files(page(details))

    def fetch_file(file: SourceFile, **_kwargs: Any) -> StormEventsResponse:
        if file.kind == "details":
            check_details_file(reviewed[file.name], file)
        else:
            check_zone_file(reviewed[file.name], file)
        return StormEventsResponse(file.name, reviewed[file.name], {}, 200)

    monkeypatch.setattr(storm_capture, "fetch_listing", fetch_listing)
    monkeypatch.setattr(storm_capture, "fetch_file", fetch_file)
    monkeypatch.setattr(storm_capture, "_pause", lambda _seconds: None)


def stub_fcc_bdc(monkeypatch: pytest.MonkeyPatch) -> None:
    """Answer the FCC broadband map API from the recorded fixtures, with stand-in credentials."""
    from data_ingestion_toolbox.fcc_bdc import capture as bdc_capture
    from tests.support.fcc_bdc import FixtureClient, fixture_config

    real_client = bdc_capture.BdcClient

    def client(config: Any, **_kwargs: Any) -> Any:
        return real_client(fixture_config(), client=FixtureClient())

    monkeypatch.setattr(bdc_capture, "BdcClient", client)


def stub_fema_nri(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed NRI and declaration pages in place of FEMA's services."""
    from data_ingestion_toolbox.fema_nri import capture as fema_capture
    from data_ingestion_toolbox.fema_nri.client import FemaPage, read_page

    root = FIXTURE_ROOT / "fema_nri"

    def fetch_page(stream: str, page_index: int, **_kwargs: Any) -> FemaPage:
        name = "nri_counties.json" if stream == "nri" else "declarations.json"
        payload = (root / name).read_bytes()
        records, _more = read_page(
            stream, payload, f"{stream}:page:{page_index}", page_size=10**6
        )
        return FemaPage(
            name, {"page": str(page_index)}, payload, records, False, {}, 200
        )

    monkeypatch.setattr(fema_capture, "fetch_page", fetch_page)


def stub_elections(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed elections files in place of GitHub, Wikidata and Dataverse."""
    from data_ingestion_toolbox.elections import capture as elections_capture
    from data_ingestion_toolbox.elections.client import fetch_file
    from tests.support.elections import FixtureClient

    client = FixtureClient()

    def fetch(request: Any, **kwargs: Any) -> Any:
        kwargs["client"] = client
        return fetch_file(request, **kwargs)

    monkeypatch.setattr(elections_capture, "fetch_file", fetch)


def stub_fhfa_hpi(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed county workbook in place of FHFA's download."""
    from data_ingestion_toolbox.fhfa_hpi import capture as hpi_capture
    from data_ingestion_toolbox.fhfa_hpi.client import HpiResponse

    payload = (FIXTURE_ROOT / "fhfa_hpi" / "hpi_at_county.xlsx").read_bytes()

    def fetch_file(item: Any, **_kwargs: Any) -> HpiResponse:
        return HpiResponse(
            item.path, payload, {"content-type": "application/octet-stream"}, 200
        )

    monkeypatch.setattr(hpi_capture, "fetch_file", fetch_file)


def stub_hud_fmr_il(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve HUD User API answers from the recorded fixtures, with a stand-in token."""
    from data_ingestion_toolbox.hud_fmr_il import api_capture as hud_api_capture
    from tests.support.hud_fmr_il import FIXTURE_TOKEN, ApiFixtureClient

    real_client = hud_api_capture.HudApiClient

    def client(config: Any, **_kwargs: Any) -> Any:
        return real_client(
            config.model_copy(
                update={
                    "hud_user_api_token": FIXTURE_TOKEN,
                    "api_min_spacing_seconds": 0,
                }
            ),
            client=ApiFixtureClient(),
        )

    monkeypatch.setattr(hud_api_capture, "HudApiClient", client)


def stub_nces_ccd(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed 2024-25 fixtures; every other file answers its header only."""
    from data_ingestion_toolbox.nces_ccd import capture as ccd_capture
    from tests.support.nces_ccd import fixture_response

    monkeypatch.setattr(
        ccd_capture, "fetch_file", lambda item, **_kwargs: fixture_response(item)
    )


def stub_usda_ers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve each registered ERS file's reviewed fixture in place of ERS's."""
    from data_ingestion_toolbox.usda_ers import capture as ers_capture
    from data_ingestion_toolbox.usda_ers.client import ErsResponse

    root = FIXTURE_ROOT / "usda_ers"

    def fetch_file(item: Any, **_kwargs: Any) -> ErsResponse:
        payload = (root / item.path.rsplit("/", 1)[1]).read_bytes()
        return ErsResponse(
            item.path, payload, {"content-type": "application/octet-stream"}, 200
        )

    monkeypatch.setattr(ers_capture, "fetch_file", fetch_file)


def build_pep_release_csv(url: str) -> bytes:
    """Generate a production-shaped PEP release for one registered URL.

    The reviewed fixtures are bounded samples, but the PEP replay applies its
    production completeness contract: each product needs its own principal
    summary level, at least 50 states, and its declared minimum of principal
    rows. Those guards are correct production behaviour, so the sample is
    generated at production shape from the same synthetic geography the
    shared dimension uses, rather than weakening the checks.

    The shape comes from the registry rather than from substrings of the URL:
    PEP publishes six decades across three layouts, and a generator that
    guessed the layout from a filename would silently serve the wrong decade's
    columns the moment another product was registered.
    """
    from data_ingestion_toolbox.census_pep.config import (
        COUNTY_LAYOUT_COLUMNS,
        CONFIG,
        NST_LAYOUT_COLUMNS,
        SUBCOUNTY_LAYOUT_COLUMNS,
    )

    release = next((item for item in CONFIG.releases if item.data_url == url), None)
    if release is None:
        raise AssertionError(f"No PEP release fixture registered for {url}")
    dataset = CONFIG.datasets[release.dataset_code]
    # Every product publishes its last observation year, so one column of it
    # exercises the release's declared range without inventing a year.
    year = release.observation_end_year

    def state_rows() -> list[dict[str, str]]:
        return [
            entry
            for entry in build_geography_records("state")
            if entry["state_fips"] != "00"
        ]

    states = {entry["state_fips"]: entry["name"] for entry in state_rows()}

    if dataset.parser_version == "census-pep-fixed-width-table-v1":
        # A printed table: the block header states the measure and the year,
        # and the nation, states and counties share one five-digit code
        # column.
        # A printed table separates the area name from its values by spacing
        # alone, so a name ending in digits would be read as one more value.
        # The Bureau's own names never do; the synthetic ones can.
        def area_name(name: str) -> str:
            cleaned = re.sub(r"[^A-Za-z ]", "", name).strip()
            return cleaned or "Area"

        lines = [
            "FIPS                    Estimate",
            f"Code  Area Name            {year}",
            "00000 United States   331000000",
        ]
        for state_fips, name in states.items():
            lines.append(f"{state_fips}000 {area_name(name):<18} 1000000")
        for entry in build_geography_records("county"):
            lines.append(
                f"{entry['state_fips']}{entry['county_fips']} "
                f"{area_name(entry['name']):<18} 10000"
            )
        return ("\n".join(lines) + "\n").encode(dataset.text_encoding)

    if dataset.parser_version == "census-pep-fixed-width-cells-v1":
        # One record per county and year, eight nine-character cells and no
        # published total.
        cells = "".join(
            f"{value:>9}" for value in (7000, 2000, 500, 300, 150, 40, 5, 5)
        )
        lines = [
            "(CO-99-10)  Population Estimates for Counties",
            "           |-----------Non-Hispanic----------- |---Hispanic---|",
        ]
        counties = build_geography_records("county")
        for entry in counties:
            lines.append(f"{year} {entry['state_fips']}{entry['county_fips']}{cells}")
        # This product publishes counties only, so its state coverage has to
        # come from the counties themselves. The shared synthetic geography
        # spans a handful of states, which is enough for a product that also
        # publishes state rows and not for one that does not, so every
        # remaining state contributes one county. Those rows resolve against
        # no canonical geography and are recorded as unmapped, which is what
        # the pipeline does with a county it cannot place.
        covered = {entry["state_fips"] for entry in counties}
        for state_fips in states:
            if state_fips not in covered:
                lines.append(f"{year} {state_fips}997{cells}")
        return ("\n".join(lines) + "\n").encode(dataset.text_encoding)

    metric = f"POPESTIMATE{year}"
    if dataset.required_columns == NST_LAYOUT_COLUMNS:
        lines = [f"SUMLEV,REGION,DIVISION,STATE,NAME,{metric}"]
        lines.append("010,0,0,00,United States,331000000")
        for state_fips, name in states.items():
            lines.append(f"040,1,1,{state_fips},{name},1000000")
    elif dataset.required_columns == COUNTY_LAYOUT_COLUMNS:
        lines = [f"SUMLEV,STATE,COUNTY,STNAME,CTYNAME,{metric}"]
        for state_fips, name in states.items():
            lines.append(f"040,{state_fips},000,{name},{name},1000000")
        for entry in build_geography_records("county"):
            state_name = states.get(entry["state_fips"], "Unknown State")
            lines.append(
                f"050,{entry['state_fips']},{entry['county_fips']},"
                f"{state_name},{entry['name']},10000"
            )
    elif dataset.required_columns == SUBCOUNTY_LAYOUT_COLUMNS:
        lines = [
            f"SUMLEV,STATE,COUNTY,PLACE,COUSUB,CONCIT,FUNCSTAT,NAME,STNAME,{metric}"
        ]
        for state_fips, name in states.items():
            lines.append(
                f"040,{state_fips},000,00000,00000,00000,A,{name},{name},1000000"
            )
        for entry in build_geography_records("place"):
            state_name = states.get(entry["state_fips"], "Unknown State")
            lines.append(
                f"162,{entry['state_fips']},000,{entry['place_fips']},00000,00000,A,"
                f"{entry['name']},{state_name},5000"
            )
    else:
        raise AssertionError(f"No PEP layout registered for {release.product_code}")
    return ("\n".join(lines) + "\n").encode("utf-8")


def stub_census_pep_downloads(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve generated production-shaped Census PEP bulk releases."""
    from data_ingestion_toolbox.census_pep import ingest as pep_ingest

    def fetch(url: str, **_kwargs: Any) -> Any:
        return pep_ingest.PEPHTTPResponse(
            payload=build_pep_release_csv(url),
            status_code=200,
            response_headers={"content-type": "text/csv"},
        )

    monkeypatch.setattr(pep_ingest, "_fetch_with_retry", fetch)


def stub_census_acs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed Census ACS fixtures instead of the live API.

    The ACS DAG discovers its datasets from the provider catalogue and reads the
    variable dictionary before fetching observations, so both catalogue
    boundaries need fixtures as well as the observation boundary.
    """
    from data_ingestion_toolbox.census_acs import ingest as acs_ingest
    from data_ingestion_toolbox.census_acs import metadata as acs_metadata
    from data_ingestion_toolbox.census_acs.config import ACS_METRO_GEOGRAPHY

    def observations(
        year: int,
        dataset: str,
        variables: list[str],
        geo_level: str,
        state_fips: str | None = None,
        county_fips: str | None = None,
    ) -> list[list[str]]:
        # A focus-county tract slice (ETL-137) names its county; the sample
        # answers it with the same seeded tract, as every tract request is.
        # The provider returns list-of-lists whose geography columns depend on
        # the requested level, and silver replay rejects a payload missing its
        # level's columns, so the sample is generated per request rather than
        # served from one flat fixture.
        geographies = {
            "us": (["us"], [["1"]]),
            "state": (["state"], [["11"]]),
            "county": (["state", "county"], [["11", "001"]]),
            "place": (["state", "place"], [["11", "50000"]]),
            # The tract `build_sub_county_geographies` gives county 11/001.
            "tract": (["state", "county", "tract"], [["11", "001", "000100"]]),
            # Abilene, TX: a CBSA the reviewed area excerpt publishes (W-7).
            "metro": ([ACS_METRO_GEOGRAPHY], [["10180"]]),
        }
        if geo_level not in geographies:
            raise AssertionError(
                f"No ACS fixture registered for geography level {geo_level!r}"
            )
        geo_columns, geo_rows = geographies[geo_level]
        header = [*variables, *geo_columns]
        rows = [
            [str(100 + index) for index in range(len(variables))] + geo_row
            for geo_row in geo_rows
        ]
        return [header, *rows]

    monkeypatch.setattr(acs_ingest, "fetch_acs_api", observations)

    datasets = [
        {
            "title": f"American Community Survey {label} Estimates: Detailed Tables",
            "year": FIXTURE_GEOGRAPHY_VINTAGE,
            "identifier": (
                "https://api.census.gov/data/id/"
                f"ACSDT{code}Y{FIXTURE_GEOGRAPHY_VINTAGE}"
            ),
        }
        for label, code in (("5-Year", "5"), ("1-Year", "1"))
    ]
    monkeypatch.setattr(
        acs_metadata, "fetch_acs_datasets_from_data_json", lambda: datasets
    )

    def variables(year: int, dataset: str) -> dict[str, Any]:
        return {
            "variables": {
                "B01003_001E": {
                    "label": "Estimate!!Total",
                    "concept": "TOTAL POPULATION",
                    "group": "B01003",
                    "predicateType": "int",
                }
            }
        }

    monkeypatch.setattr(acs_metadata, "fetch_variables_json", variables)


#: The LAUS area the reviewed BLS observation fixture reports against.
BLS_FIXTURE_AREA = {"area_code": "ST1100000000000", "area_text": "District of Columbia"}


PRICE_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "bls" / "price"


def stub_bls(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed BLS fixtures instead of the live provider.

    The BLS DAG synchronises its series, area, and area-type catalogues from
    published TSV downloads before it fetches any observation, so the catalogue
    boundary needs fixtures as well as the observation boundary.
    """
    import polars as pl

    from data_ingestion_toolbox.bls import ingest as bls_ingest
    from data_ingestion_toolbox.bls import metadata as bls_metadata

    def observations(
        series_ids: list[str] | None = None,
        start_year: int = 2023,
        end_year: int = 2023,
        api_version: str = "v2",
        **kwargs: Any,
    ) -> dict[str, Any]:
        # The DAG requests its curated series per program; a flat fixture that
        # ignores the request would report observations for a series the
        # catalogue never registered.
        requested = series_ids or kwargs.get("seriesid") or []
        return {
            "status": "REQUEST_SUCCEEDED",
            "responseTime": 1,
            "message": [],
            "Results": {
                "series": [
                    {
                        "seriesID": series_id,
                        "data": [
                            {
                                "year": str(start_year),
                                # The Consumer Expenditure Survey publishes
                                # whole years only (grocery-spending).
                                "period": "A01"
                                if series_id.startswith("CX")
                                else "M01",
                                "periodName": "Annual"
                                if series_id.startswith("CX")
                                else "January",
                                "value": "4.5",
                                "footnotes": [{}],
                                "latest": "true",
                            }
                        ],
                    }
                    for series_id in requested
                ]
            },
        }

    monkeypatch.setattr(bls_ingest, "fetch_bls_api", observations)

    series_id = f"LAU{BLS_FIXTURE_AREA['area_code']}03"
    catalogues = {
        ".series": pl.DataFrame(
            {
                "series_id": [series_id],
                "series_title": ["Unemployment Rate: District of Columbia"],
                "seasonal": ["U"],
                "measure_code": ["03"],
                "area_code": [BLS_FIXTURE_AREA["area_code"]],
                "area_text": [BLS_FIXTURE_AREA["area_text"]],
            }
        ),
        ".area_type": pl.DataFrame(
            {"area_type_code": ["A"], "areatype_text": ["Statewide"]}
        ),
        ".area": pl.DataFrame(
            {
                "area_type_code": ["A"],
                "area_code": [BLS_FIXTURE_AREA["area_code"]],
                "area_text": [BLS_FIXTURE_AREA["area_text"]],
            }
        ),
    }

    # The price and spending programs' series lists are BLS's own excerpts,
    # so the orchestrated run selects the regional and metro series from them
    # as production does (grocery-and-gasoline-prices, grocery-spending).
    price_lists = {
        "/cu/cu.series": "cu.series.excerpt",
        "/ap/ap.series": "ap.series.excerpt",
        "/cx/cx.series": "cx.series.excerpt",
    }

    def read_tsv(url: str) -> Any:
        for suffix, name in price_lists.items():
            if str(url).endswith(suffix):
                return pl.read_csv(
                    PRICE_FIXTURES / name, separator="	", infer_schema_length=0
                )
        for suffix, frame in catalogues.items():
            if str(url).endswith(suffix):
                return frame
        raise AssertionError(f"No BLS catalogue fixture registered for {url}")

    monkeypatch.setattr(bls_metadata, "read_bls_tsv", read_tsv)

    # The spending program's few series are read from the BLS API catalog,
    # shaped as BLS answers it (bls_api_catalog_probe, 2026-11-09), with the
    # titles of BLS's own series list excerpt.
    spending_list = pl.read_csv(
        PRICE_FIXTURES / "cx.series.excerpt", separator="	", infer_schema_length=0
    )
    spending_titles = {
        str(row["series_id"]).strip(): str(row["series_title"]).strip()
        for row in spending_list.rename(
            {column: column.strip() for column in spending_list.columns}
        ).to_dicts()
    }

    def api_catalog(series_ids: list[str]) -> dict[str, dict[str, str]]:
        return {
            series_id: {
                "series_title": spending_titles[series_id],
                "series_id": series_id,
                "seasonality": "Not Seasonally Adjusted",
                "survey_name": "Consumer Expenditure Surveys",
                "survey_abbreviation": "CX",
                "measure_data_type": "Expenditures",
                "type_of_cases": "Food",
                "item": "Food at home",
            }
            for series_id in series_ids
            if series_id in spending_titles
        }

    monkeypatch.setattr(bls_metadata, "fetch_bls_api_catalog", api_catalog)


def stub_fred(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the reviewed FRED fixtures instead of the live API.

    The FRED DAG synchronises series metadata from the ``/series`` endpoint for
    every configured series before ingesting observations, so that boundary
    needs a fixture too.
    """
    from data_ingestion_toolbox.fred import ingest as fred_ingest
    from data_ingestion_toolbox.fred import metadata as fred_metadata

    def observations(
        series_id: str,
        observation_start: str,
        observation_end: str,
        realtime_start: str | None = None,
        realtime_end: str | None = None,
    ) -> dict[str, Any]:
        # The reviewed fixture is dated far in the future so it cannot collide
        # with real data. The DAG requests a concrete window and discards
        # anything outside it, so the sample is emitted inside that window
        # instead, keeping every configured series covered.
        released = realtime_start or observation_end
        return {
            "observations": [
                {
                    "realtime_start": released,
                    "realtime_end": realtime_end or released,
                    "date": observation_start,
                    "value": "10",
                }
            ]
        }

    monkeypatch.setattr(fred_ingest, "fetch_fred_observations", observations)

    def series_metadata(series_id: str) -> dict[str, str]:
        return {
            "id": series_id,
            "title": f"Fixture series {series_id}",
            "units": "Percent",
            "frequency": "Monthly",
            "seasonal_adjustment": "Seasonally Adjusted",
            "notes": "Deterministic fixture metadata for orchestrated DAG execution.",
            "observation_start": "1970-01-01",
            "observation_end": "2026-01-01",
        }

    monkeypatch.setattr(fred_metadata, "fetch_fred_series_metadata", series_metadata)


def _target_database_modules() -> list[Any]:
    """Import every toolbox module pinning a production target database name.

    The list is discovered rather than hard-coded: metadata, geography, and
    ingest modules each carry their own ``_TARGET_DATABASE``, and a source added
    later would silently reconnect to the production database name if this had
    to be maintained by hand.
    """
    import importlib
    import pkgutil

    import data_ingestion_toolbox

    modules = []
    for info in pkgutil.walk_packages(
        data_ingestion_toolbox.__path__, f"{data_ingestion_toolbox.__name__}."
    ):
        try:
            module = importlib.import_module(info.name)
        except Exception:  # pragma: no cover - optional extras may be absent
            continue
        if hasattr(module, "_TARGET_DATABASE"):
            modules.append(module)
    return modules


def redirect_target_database(
    monkeypatch: pytest.MonkeyPatch, config: PostgresTestConfig
) -> None:
    """Point every pinned production database name at the disposable database.

    These sources take host, port, and credentials from the Airflow connection
    but override the database with a hard-coded production name. Only that name
    is redirected, so connection resolution, pooling, and hook construction stay
    real while the writes land in the disposable database.
    """
    redirected = 0
    for module in _target_database_modules():
        monkeypatch.setattr(module, "_TARGET_DATABASE", config.database)
        redirected += 1
        module_config = getattr(module, "CONFIG", None)
        if module_config is not None and hasattr(module_config, "target_database"):
            monkeypatch.setattr(module_config, "target_database", config.database)

    assert redirected, (
        "no module pinning _TARGET_DATABASE was found; the orchestrated run "
        "would write to the production database name"
    )


def block_live_providers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail fast on any provider call a stub does not cover.

    Without this, an unstubbed boundary reaches the real internet and the suite
    hangs on connect timeouts and retry backoff instead of failing. Loopback is
    left open because the warehouse and the Airflow metadata database are real.
    """

    def guard(_client: Any, request: Any, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError(
            "Orchestrated DAG execution attempted a live provider call to "
            f"{request.url}. Add a fixture stub for this boundary; a DAG test "
            "must never depend on the network."
        )

    monkeypatch.setattr(httpx.Client, "send", guard)


def stub_all_providers(
    monkeypatch: pytest.MonkeyPatch, config: PostgresTestConfig
) -> None:
    """Apply every provider stub, so no DAG reaches a live provider."""
    apply_fixture_credentials(monkeypatch)
    redirect_target_database(monkeypatch, config)
    for _name, apply in iter_provider_stubs():
        apply(monkeypatch)
    block_live_providers(monkeypatch)


def iter_provider_stubs() -> Iterable[tuple[str, Callable[[pytest.MonkeyPatch], None]]]:
    """Return every named provider stub, so no pipeline is silently uncovered."""
    return (
        ("geography", stub_geography_downloads),
        ("census_acs", stub_census_acs),
        ("bls", stub_bls),
        ("fred", stub_fred),
        ("irs_migration", stub_irs_migration),
        ("irs_soi", stub_irs_soi),
        ("dol_childcare", stub_dol_childcare),
        ("ahrq_meps_ic", stub_ahrq_meps_ic),
        ("bls_atus", stub_bls_atus),
        ("nyfed_hhdc", stub_nyfed_hhdc),
        ("cdc_injury_deaths", stub_cdc_injury_deaths),
        ("cms_marketplace", stub_cms_marketplace),
        ("census_saipe_sahie", stub_census_saipe_sahie),
        ("census_decennial", stub_census_decennial),
        ("cms_ltc", stub_cms_ltc),
        ("nces_ipeds", stub_nces_ipeds),
        ("hhs_hospital_capacity", stub_hhs_hospital_capacity),
        ("cdc_covid_cases", stub_cdc_covid_cases),
        ("cdc_ilinet", stub_cdc_ilinet),
        ("vehicle_registrations", stub_vehicle_registrations),
        ("religion_census", stub_religion_census),
        ("census_govfin", stub_census_govfin),
        ("census_bps", stub_census_building_permits),
        ("bls_qcew", stub_bls_qcew),
        ("cdc", stub_cdc_socrata),
        ("usda_nass", stub_usda_nass_quick_stats),
        ("bea", stub_bea_regional),
        ("eia", stub_eia),
        ("census_cbp", stub_census_cbp),
        ("census_lodes", stub_census_lodes),
        ("epa_aqs", stub_epa_aqs),
        ("noaa_normals", stub_noaa_normals),
        ("noaa_climdiv", stub_noaa_climdiv),
        ("treasury_mts", stub_treasury_mts),
        ("usaspending", stub_usaspending),
        ("noaa_storm_events", stub_noaa_storm_events),
        ("fcc_bdc", stub_fcc_bdc),
        ("fema_nri", stub_fema_nri),
        ("elections", stub_elections),
        ("fhfa_hpi", stub_fhfa_hpi),
        ("hud_fmr_il", stub_hud_fmr_il),
        ("nces_ccd", stub_nces_ccd),
        ("usda_ers", stub_usda_ers),
        ("census_pep", stub_census_pep_downloads),
        ("fbi_ucr", stub_fbi_cde),
    )
