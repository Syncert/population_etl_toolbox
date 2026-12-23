"""Shared fixtures, seeding and cleanup for the Marketplace premium tests.

The checked-in files under ``tests/fixtures/cms_marketplace`` hold CMS's own
rows for a few counties (``SOURCE_NOTES.md``). They are played through the
adapter's own capture path by a scripted HTTP client.
"""

from __future__ import annotations

import csv
import io
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.cms_marketplace.capture import capture_file
from data_ingestion_toolbox.cms_marketplace.config import (
    SOURCE_CODE,
    CmsMarketplaceConfig,
)
from data_ingestion_toolbox.cms_marketplace.registry import (
    ENROLLMENT_COUNTY,
    ENROLLMENT_FILES,
    LANDSCAPE_FILES,
    REGISTERED_FILES,
    EnrollmentFile,
    get_file,
)
from data_ingestion_toolbox.cms_marketplace.silver_cms_marketplace.load import (
    publish_run,
    replay_run,
)
from tests.support.capture_seed import delete_geography, seed_geography
from tests.support.dol_childcare import build_workbook
from tests.support.warehouse_scope import (
    delete_capture_graph,
    delete_harvested_glossary_rows,
    glossary_registration_exists,
    source_run_ids,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_DIR = REPOSITORY_ROOT / "tests/fixtures/cms_marketplace"

DANE = "state:55|county:025"
MENOMINEE = "state:55|county:078"
NATION = "us:1"
WISCONSIN = "state:55"
SHANNON = "state:46|county:113"
OGLALA_LAKOTA = "state:46|county:102"

#: Every registered landscape file with a fixture, by registry key.
FIXTURE_FILES: tuple[str, ...] = tuple(
    item.key for item in LANDSCAPE_FILES if (FIXTURE_DIR / item.path).is_file()
)

ENROLLMENT_FIXTURES: tuple[str, ...] = tuple(
    item.key for item in ENROLLMENT_FILES if (FIXTURE_DIR / item.path).is_file()
)

#: New Mexico's county is not seeded, so its 2014 file publishes with its one
#: county unplaced.
_SEED_ARGUMENTS: tuple[dict[str, Any], ...] = (
    {"geo_type": "nation", "vintage": 2023, "name": "United States"},
    {"geo_type": "state", "state_fips": "55", "vintage": 2023, "name": "Wisconsin"},
    {"geo_type": "state", "state_fips": "46", "vintage": 2023, "name": "South Dakota"},
    {
        "geo_type": "county",
        "state_fips": "55",
        "county_fips": "025",
        "vintage": 2023,
        "name": "Dane County",
    },
    {
        "geo_type": "county",
        "state_fips": "55",
        "county_fips": "078",
        "vintage": 2023,
        "name": "Menominee County",
    },
    {
        "geo_type": "county",
        "state_fips": "46",
        "county_fips": "113",
        "vintage": 2014,
        "name": "Shannon County",
    },
    {
        "geo_type": "county",
        "state_fips": "46",
        "county_fips": "102",
        "vintage": 2023,
        "name": "Oglala Lakota County",
    },
)

TRACKED_GEO_IDS: tuple[str, ...] = (
    NATION,
    WISCONSIN,
    "state:46",
    DANE,
    MENOMINEE,
    SHANNON,
    OGLALA_LAKOTA,
)

SILVER_TABLES: tuple[str, ...] = (
    "silver_cms_marketplace.fact_figure",
    "silver_cms_marketplace.county_listing",
    "silver_cms_marketplace.enrollment_place",
    "silver_cms_marketplace.quarantine",
)


def fixture_bytes(key: str) -> bytes:
    return (FIXTURE_DIR / get_file(key).path).read_bytes()


# --- made-up files ----------------------------------------------------------

_PLAN_COLUMNS: tuple[str, ...] = (
    "State Code",
    "FIPS County Code",
    "County Name",
    "Metal Level",
    "Issuer Name",
    "Plan ID (Standard Component)",
    "Plan Marketing Name",
    "Rating Area",
    "EHB Percent of Total Premium",
    *(f"Premium Adult Individual Age {age} " for age in (21, 27, 30, 40, 50, 60)),
    "Medical Deductible - Individual - Standard",
    "Drug Deductible - Individual - Standard",
    "Medical Maximum Out Of Pocket - Individual - Standard",
    "Drug Maximum Out Of Pocket - Individual - Standard",
)


def plan_row(plan_id: str, metal: str, premium: object, **values: object) -> dict:
    """One made-up plan of Dane County, the same premium at every age."""
    row: dict[str, object] = {
        "State Code": "WI",
        "FIPS County Code": "55025",
        "County Name": "Dane",
        "Metal Level": metal,
        "Issuer Name": "Example Health",
        "Plan ID (Standard Component)": plan_id,
        "Plan Marketing Name": f"Example {metal}",
        "Rating Area": "Rating Area 2",
        "EHB Percent of Total Premium": "100.00%",
        "Medical Deductible - Individual - Standard": "$5,000",
        "Drug Deductible - Individual - Standard": "Included in Medical",
        "Medical Maximum Out Of Pocket - Individual - Standard": "$9,000",
        "Drug Maximum Out Of Pocket - Individual - Standard": "Included in Medical",
    }
    for column in _PLAN_COLUMNS:
        if column.startswith("Premium"):
            row[column] = premium
    unknown = set(values) - set(row)
    assert not unknown, unknown
    return row | values


def landscape_bytes(
    rows: list[dict], *, banner: int | None = None, omit: tuple[str, ...] = ()
) -> bytes:
    """A made-up landscape file: a zipped workbook in the 2017-and-later layout."""
    columns = [column for column in _PLAN_COLUMNS if column not in omit]
    sheet: list[list[object]] = []
    if banner is not None:
        sheet.append([banner, "displayed records", None, "Use filters"])
    sheet.append(list(columns))
    sheet.extend([row[column] for column in columns] for row in rows)
    workbook = build_workbook(sheet, sheet="Individual_Market_Medical")
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("individual_market_medical.xlsx", workbook)
    return buffer.getvalue()


def enrollment_bytes(rows: list[dict[str, object]], *, name: str = "oep.csv") -> bytes:
    """A made-up open enrollment file in the 2020-and-later layout."""
    text = io.StringIO()
    writer = csv.DictWriter(text, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name, text.getvalue())
    return buffer.getvalue()


class FixtureClient:
    """Answers each file with an override or its fixture; 404 otherwise.

    With ``fill`` a registered file without a fixture answers with one of its
    own layout: made-up plans for a state file, the nearest year for another.
    """

    def __init__(
        self, overrides: dict[str, bytes] | None = None, *, fill: bool = False
    ) -> None:
        self.overrides = dict(overrides or {})
        self.fill = fill

    def _content(self, url: str) -> bytes | None:
        item = next(entry for entry in REGISTERED_FILES if entry.url == url)
        if item.key in self.overrides:
            return self.overrides[item.key]
        if (FIXTURE_DIR / item.path).is_file():
            return fixture_bytes(item.key)
        if not self.fill:
            return None
        if isinstance(item, EnrollmentFile):
            layout = (
                2026
                if item.plan_year >= 2020
                else 2017
                if item.scope != ENROLLMENT_COUNTY
                else 2019
                if item.plan_year == 2018
                else 2015
            )
            return fixture_bytes(f"{layout}:{item.scope}")
        if item.scope != "federal":
            return landscape_bytes(
                [
                    plan_row(
                        f"12345{item.scope}0010001",
                        "Silver",
                        300,
                        **{"State Code": item.scope, "County Name": "Unplaced"},
                    )
                ]
            )
        nearest = {2015: "2014:federal", 2018: "2017:federal"}
        return fixture_bytes(nearest.get(item.plan_year, "2026:federal"))

    def get(self, url: str, *, headers: dict[str, str]) -> httpx.Response:
        content = self._content(url)
        return httpx.Response(
            404 if content is None else 200,
            content=content or b"not found",
            headers={"content-type": "application/zip"},
            request=httpx.Request("GET", url),
        )

    def close(self) -> None:
        return None


def run_file(
    connection_factory: Callable[[], connection],
    key: str,
    *,
    client: FixtureClient | None = None,
) -> tuple[UUID, int, int]:
    """Capture, replay and publish one file; return (run, figures, published)."""
    run_id, _capture = capture_file(
        connection_factory,
        get_file(key),
        config=CmsMarketplaceConfig(min_spacing_seconds=0, max_attempts=1),
        client=client or FixtureClient(),
    )
    figures = replay_run(connection_factory, run_id=run_id)
    published = publish_run(connection_factory, run_id=run_id)
    return run_id, figures, published


def _canonical(arguments: dict[str, Any]) -> str:
    if arguments["geo_type"] == "nation":
        return NATION
    if arguments["geo_type"] == "state":
        return f"state:{arguments['state_fips']}"
    return f"state:{arguments['state_fips']}|county:{arguments['county_fips']}"


def reviewed_warehouse(
    connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    """Seed the fixture counties and remove all Marketplace premium state afterwards."""
    reader = connection_factory()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT geo_id FROM silver_ref.dim_geo_entity WHERE geo_id = ANY(%s)",
                (list(TRACKED_GEO_IDS),),
            )
            preexisting = {row[0] for row in cursor.fetchall()}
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
                for table in SILVER_TABLES:
                    cursor.execute(f"DELETE FROM {table}")
                cursor.execute("DELETE FROM control.cms_marketplace_file")
                delete_capture_graph(cursor, owned_runs)
                for geo_id in sorted(set(TRACKED_GEO_IDS) - preexisting):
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
            for arguments in _SEED_ARGUMENTS:
                if _canonical(arguments) not in preexisting:
                    seed_geography(cursor, **arguments)
        writer.commit()
    except BaseException:
        writer.rollback()
        raise
    finally:
        writer.close()
    return connection_factory


def rows(factory: Callable[[], connection], sql: str, parameters: tuple = ()) -> list:
    reader = factory()
    try:
        with reader.cursor() as cursor:
            cursor.execute(sql, parameters)
            return list(cursor.fetchall())
    finally:
        reader.close()
