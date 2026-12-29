"""Shared fixtures, seeding and cleanup for the CDC injury death tests.

The checked-in rows under ``tests/fixtures/cdc_injury_deaths`` are CDC's own
(``SOURCE_NOTES.md``), served page by page through the adapter's own capture
path by a scripted HTTP client.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.cdc_injury_deaths.config import (
    SOURCE_CODE,
    CdcInjuryDeathsConfig,
)
from data_ingestion_toolbox.cdc_injury_deaths.registry import DATASETS, get_dataset
from data_ingestion_toolbox.cdc_injury_deaths.silver_cdc_injury_deaths.load import (
    ingest_dataset,
)
from tests.support.capture_seed import delete_geography, seed_geography
from tests.support.warehouse_scope import (
    delete_capture_graph,
    delete_harvested_glossary_rows,
    glossary_registration_exists,
    source_run_ids,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_DIR = REPOSITORY_ROOT / "tests/fixtures/cdc_injury_deaths"

NATION = "us:1"
WISCONSIN = "state:55"
VERMONT = "state:50"
DANE = "state:55|county:025"
HOLMES = "state:28|county:051"
#: In the fixture rows and deliberately not seeded: an unplaced county.
SKAGWAY = "state:02|county:230"

#: Small pages, so a fixture read spans several of them.
CONFIG = CdcInjuryDeathsConfig(page_size=40, min_spacing_seconds=0, max_attempts=1)

STATES = {
    "55": "Wisconsin",
    "50": "Vermont",
    "11": "District of Columbia",
    "28": "Mississippi",
    "09": "Connecticut",
    "02": "Alaska",
}
COUNTIES = {
    ("55", "025"): "Dane County",
    ("55", "001"): "Adams County",
    ("28", "051"): "Holmes County",
    ("09", "001"): "Fairfield County",
}

SILVER_TABLES: tuple[str, ...] = (
    "silver_cdc_injury_deaths.fact_figure",
    "silver_cdc_injury_deaths.figure_place",
    "silver_cdc_injury_deaths.quarantine",
)
CONTROL_TABLES: tuple[str, ...] = (
    "control.cdc_injury_deaths_page",
    "control.cdc_injury_deaths_snapshot",
)


def fixture_rows(level: str) -> list[dict[str, Any]]:
    return json.loads((FIXTURE_DIR / f"{level}_rows.json").read_text(encoding="utf-8"))


def fixture_view(level: str) -> dict[str, Any]:
    return json.loads((FIXTURE_DIR / f"{level}_view.json").read_text(encoding="utf-8"))


class FixtureClient:
    """Answers the view document and the pages of each dataset from the fixtures.

    ``rows`` replaces a level's rows; ``updated_at`` its view's rowsUpdatedAt,
    and ``updated_after`` the rowsUpdatedAt of every view read after the first
    (a dataset CDC changes while it is read).
    """

    def __init__(
        self,
        rows: dict[str, list[dict[str, Any]]] | None = None,
        *,
        updated_at: dict[str, int] | None = None,
        updated_after: dict[str, int] | None = None,
    ) -> None:
        self.rows = dict(rows or {})
        self.updated_at = dict(updated_at or {})
        self.updated_after = dict(updated_after or {})
        self.requests: list[tuple[str, dict[str, Any]]] = []
        self._views_read: dict[str, int] = {}

    def get(
        self, url: str, *, params: dict[str, Any] | None = None, headers: dict[str, str]
    ) -> httpx.Response:
        path = urlsplit(url).path
        self.requests.append((path, dict(params or {})))
        dataset = next(
            (item for item in DATASETS if path in (item.view_path, item.resource_path)),
            None,
        )
        if dataset is None:
            return httpx.Response(404, content=b"{}", request=httpx.Request("GET", url))
        if path == dataset.view_path:
            view = fixture_view(dataset.level)
            seen = self._views_read.get(dataset.level, 0)
            self._views_read[dataset.level] = seen + 1
            if seen and dataset.level in self.updated_after:
                view["rowsUpdatedAt"] = self.updated_after[dataset.level]
            elif dataset.level in self.updated_at:
                view["rowsUpdatedAt"] = self.updated_at[dataset.level]
            body = json.dumps(view).encode()
        else:
            rows = self.rows.get(dataset.level) or fixture_rows(dataset.level)
            offset = int((params or {})["$offset"])
            limit = int((params or {})["$limit"])
            body = json.dumps(rows[offset : offset + limit]).encode()
        return httpx.Response(200, content=body, request=httpx.Request("GET", url))

    def close(self) -> None:
        return None


def run_dataset(
    connection_factory: Callable[[], connection],
    level: str,
    *,
    client: FixtureClient | None = None,
) -> dict[str, Any]:
    """Capture, replay and publish one dataset from the fixtures."""
    get_dataset(level)
    return ingest_dataset(
        connection_factory, level, config=CONFIG, client=client or FixtureClient()
    )


def reviewed_warehouse(
    connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    """Seed the nation, the fixture states and counties (not Skagway); clean up after."""
    tracked = [NATION]
    tracked += [f"state:{code}" for code in STATES]
    tracked += [f"state:{state}|county:{county}" for state, county in COUNTIES]
    reader = connection_factory()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT geo_id FROM silver_ref.dim_geo_entity WHERE geo_id = ANY(%s)",
                (tracked,),
            )
            preexisting = {row[0] for row in cursor.fetchall()}
            cursor.execute(
                "SELECT COUNT(*) FROM silver_ref.dim_geo_entity WHERE geo_id = %s",
                (SKAGWAY,),
            )
            assert cursor.fetchone()[0] == 0, (
                "Skagway must stay unplaced in these tests"
            )
    finally:
        reader.close()
    preexisting_glossary = glossary_registration_exists(connection_factory, SOURCE_CODE)
    baseline = source_run_ids(connection_factory, SOURCE_CODE)

    def cleanup() -> None:
        owned_runs = sorted(source_run_ids(connection_factory, SOURCE_CODE) - baseline)
        database_connection = connection_factory()
        try:
            with database_connection.cursor() as cursor:
                delete_harvested_glossary_rows(
                    cursor, SOURCE_CODE, preexisting=preexisting_glossary
                )
                cursor.execute(
                    "DELETE FROM control.publisher_ready_event WHERE source_code = %s",
                    (SOURCE_CODE,),
                )
                for table in SILVER_TABLES + CONTROL_TABLES:
                    cursor.execute(f"DELETE FROM {table}")
                delete_capture_graph(cursor, owned_runs)
                for geo_id in sorted(set(tracked) - preexisting, reverse=True):
                    delete_geography(cursor, geo_id)
            database_connection.commit()
        except BaseException:
            database_connection.rollback()
            raise
        finally:
            database_connection.close()

    request.addfinalizer(cleanup)
    writer = connection_factory()
    try:
        with writer.cursor() as cursor:
            if NATION not in preexisting:
                seed_geography(
                    cursor, geo_type="nation", vintage=2023, name="United States"
                )
            for code, name in STATES.items():
                if f"state:{code}" not in preexisting:
                    seed_geography(
                        cursor,
                        geo_type="state",
                        state_fips=code,
                        vintage=2023,
                        name=name,
                    )
            for (state, county), name in COUNTIES.items():
                if f"state:{state}|county:{county}" not in preexisting:
                    seed_geography(
                        cursor,
                        geo_type="county",
                        state_fips=state,
                        county_fips=county,
                        vintage=2023,
                        name=name,
                    )
        writer.commit()
    except BaseException:
        writer.rollback()
        raise
    finally:
        writer.close()
    return connection_factory
