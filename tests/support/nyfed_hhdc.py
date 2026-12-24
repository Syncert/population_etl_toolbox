"""Shared fixtures, seeding and cleanup for the household debt tests.

The checked-in files under ``tests/fixtures/nyfed_hhdc`` are the New York
Fed's own workbooks (``SOURCE_NOTES.md``), played through the adapter's own
capture path by a scripted HTTP client. ``rewrite_sheet`` changes one sheet of
a fixture so a test can show a file being refused.
"""

from __future__ import annotations

import io
import re
import zipfile
from collections.abc import Callable
from pathlib import Path
from uuid import UUID

import httpx
import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.nyfed_hhdc.capture import capture_file
from data_ingestion_toolbox.nyfed_hhdc.config import SOURCE_CODE, NyfedHhdcConfig
from data_ingestion_toolbox.nyfed_hhdc.registry import (
    NATION,
    STATE_WORKBOOK,
    STATES,
    HhdcFile,
    ReportWorkbook,
)
from data_ingestion_toolbox.nyfed_hhdc.silver_nyfed_hhdc.load import (
    publish_run,
    replay_run,
)
from tests.support.capture_seed import delete_geography, seed_geography
from tests.support.warehouse_scope import (
    delete_capture_graph,
    delete_harvested_glossary_rows,
    glossary_registration_exists,
    source_run_ids,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_DIR = REPOSITORY_ROOT / "tests/fixtures/nyfed_hhdc"

REPORT = ReportWorkbook(2026, 3)
FIXTURES: dict[str, str] = {
    REPORT.key: "hhd_c_report_2026q3.xlsx",
    STATE_WORKBOOK.key: "area_report_by_year.xlsx",
}
WISCONSIN = "state:55"
PUERTO_RICO = "state:72"

SILVER_TABLES: tuple[str, ...] = (
    "silver_nyfed_hhdc.fact_figure",
    "silver_nyfed_hhdc.figure_place",
    "silver_nyfed_hhdc.quarantine",
)


def fixture_bytes(key: str) -> bytes:
    return (FIXTURE_DIR / FIXTURES[key]).read_bytes()


def _sheet_part(archive: zipfile.ZipFile, sheet: str) -> str:
    workbook = archive.read("xl/workbook.xml").decode()
    rels = archive.read("xl/_rels/workbook.xml.rels").decode()
    match = re.search(
        r'<sheet [^>]*name="%s"[^>]*r:id="([^"]+)"' % re.escape(sheet), workbook
    )
    assert match is not None, sheet
    target = re.search(
        r'Id="%s"[^>]*Target="([^"]+)"' % match.group(1), rels
    ) or re.search(r'Target="([^"]+)"[^>]*Id="%s"' % match.group(1), rels)
    assert target is not None, sheet
    path = target.group(1).lstrip("/")
    return path if path.startswith("xl/") else f"xl/{path}"


def rewrite_sheet(key: str, sheet: str, edit: Callable[[str], str]) -> bytes:
    """The fixture of ``key`` with one sheet's XML passed through ``edit``."""
    source = zipfile.ZipFile(io.BytesIO(fixture_bytes(key)))
    part = _sheet_part(source, sheet)
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as target:
        for name in source.namelist():
            data = source.read(name)
            if name == part:
                edited = edit(data.decode())
                assert edited != data.decode(), "the edit changed nothing"
                data = edited.encode()
            target.writestr(name, data)
    return out.getvalue()


class FixtureClient:
    """Answers each file with an override or its fixture; 404 otherwise."""

    def __init__(self, overrides: dict[str, bytes] | None = None) -> None:
        self.overrides = dict(overrides or {})
        self.requested: list[str] = []

    def get(self, url: str, *, headers: dict[str, str]) -> httpx.Response:
        self.requested.append(url)
        key = next(
            (item.key for item in (STATE_WORKBOOK, *_REPORTS_NEAR) if item.url == url),
            None,
        )
        content = None
        if key in self.overrides:
            content = self.overrides[key]
        elif key in FIXTURES:
            content = fixture_bytes(key)
        return httpx.Response(
            404 if content is None else 200,
            content=content or b"not found",
            request=httpx.Request("GET", url),
        )

    def close(self) -> None:
        return None


_REPORTS_NEAR: tuple[ReportWorkbook, ...] = tuple(
    ReportWorkbook(year, quarter)
    for year in range(2026, 2029)
    for quarter in range(1, 5)
)


def run_file(
    connection_factory: Callable[[], connection],
    item: HhdcFile,
    *,
    client: FixtureClient | None = None,
) -> tuple[UUID, int, int] | None:
    """Capture, replay and publish one file; return (run, figures, published)."""
    captured = capture_file(
        connection_factory,
        item,
        config=NyfedHhdcConfig(min_spacing_seconds=0, max_attempts=1),
        client=client or FixtureClient(),
    )
    if captured is None:
        return None
    run_id, _capture = captured
    figures = replay_run(connection_factory, run_id=run_id)
    published = publish_run(connection_factory, run_id=run_id)
    return run_id, figures, published


def reviewed_warehouse(
    connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    """Seed the nation and every state; remove all household debt state afterwards."""
    tracked = [place.geo_id for place in (NATION, *STATES)]
    reader = connection_factory()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT geo_id FROM silver_ref.dim_geo_entity WHERE geo_id = ANY(%s)",
                (tracked,),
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
                cursor.execute("DELETE FROM control.nyfed_hhdc_file")
                delete_capture_graph(cursor, owned_runs)
                for geo_id in sorted(set(tracked) - preexisting):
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
            if NATION.geo_id not in preexisting:
                seed_geography(
                    cursor, geo_type="nation", vintage=2023, name="United States"
                )
            for place in STATES:
                if place.geo_id not in preexisting:
                    seed_geography(
                        cursor,
                        geo_type="state",
                        state_fips=place.geo_id[-2:],
                        vintage=2023,
                        name=place.code,
                    )
        writer.commit()
    except BaseException:
        writer.rollback()
        raise
    finally:
        writer.close()
    return connection_factory
