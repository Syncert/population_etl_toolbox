"""Shared fixtures, seeding and cleanup for the ATUS tests.

The checked-in answers under ``tests/fixtures/bls_atus`` are BLS's own
(``SOURCE_NOTES.md``), played through the adapter's own capture path by a
scripted HTTP client. ``FixtureClient`` answers a registered series the
fixtures do not hold with a made-up entry of the same shape.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.bls_atus.capture import capture_request
from data_ingestion_toolbox.bls_atus.config import SOURCE_CODE, BlsAtusConfig
from data_ingestion_toolbox.bls_atus.registry import SERIES_BY_ID, get_request
from data_ingestion_toolbox.bls_atus.silver_bls_atus.load import (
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
FIXTURE_DIR = REPOSITORY_ROOT / "tests/fixtures/bls_atus"

NATION = "us:1"
WORK_SERIES = "TUU10101AA01011987"
#: The newest year BLS had published when the fixtures were read.
NEWEST_YEAR = 2025
TEST_KEY = "test-bls-key-not-real"

SILVER_TABLES: tuple[str, ...] = (
    "silver_bls_atus.fact_figure",
    "silver_bls_atus.series_catalog",
    "silver_bls_atus.quarantine",
)

FOOTNOTE_M = {
    "code": "M",
    "text": 'See Footnote M on <a href="/tus/footnote.htm#m" target="new">'
    "www.bls.gov/tus/footnote.htm</a>.",
}


def fixture_answer(window_start: int) -> dict[str, Any]:
    return json.loads(
        (FIXTURE_DIR / f"{window_start}.json").read_text(encoding="utf-8")
    )


def made_up_entry(series_id: str, start: int, end: int) -> dict[str, Any]:
    """A series entry of BLS's shape: 1.00 a year, 2020 not published."""
    title = SERIES_BY_ID[series_id].title if series_id in SERIES_BY_ID else series_id
    data = []
    for year in range(min(end, NEWEST_YEAR), start - 1, -1):
        unpublished = year == 2020
        data.append(
            {
                "year": str(year),
                "period": "A01",
                "periodName": "Annual",
                "value": "-" if unpublished else "1.00",
                "footnotes": [FOOTNOTE_M] if unpublished else [{}],
            }
        )
    return {
        "seriesID": series_id,
        "catalog": {
            "series_title": title,
            "series_id": series_id,
            "survey_name": "American Time Use",
            "survey_abbreviation": "TU",
            "measure_data_type": "Average hours per day",
            "demographic_gender": "Both sexes",
            "day_of_week": "All days",
        },
        "data": data,
    }


def answer(series_ids: list[str], start: int, end: int) -> dict[str, Any]:
    """BLS's answer to a request, from the fixtures where they hold the series."""
    window = start if (FIXTURE_DIR / f"{start}.json").is_file() else None
    kept = (
        {
            entry["seriesID"]: entry
            for entry in fixture_answer(window)["Results"]["series"]
        }
        if window is not None
        else {}
    )
    return {
        "status": "REQUEST_SUCCEEDED",
        "responseTime": 10,
        "message": [],
        "Results": {
            "series": [
                kept.get(item) or made_up_entry(item, start, end) for item in series_ids
            ]
        },
    }


class FixtureClient:
    """Answers each POST like api.bls.gov, from the fixtures.

    ``overrides`` maps a request's ``window_start:batch`` key to the bytes to
    answer instead. ``posted`` keeps every body, so a test can see what was
    asked (the key included).
    """

    def __init__(self, overrides: Mapping[str, bytes] | None = None) -> None:
        self.overrides = dict(overrides or {})
        self.posted: list[dict[str, Any]] = []

    def post(
        self, url: str, *, json: dict[str, Any], headers: dict[str, str]
    ) -> httpx.Response:
        self.posted.append(json)
        start, end = int(json["startyear"]), int(json["endyear"])
        key = None
        for number in range(1, 100):
            try:
                item = get_request(start, number)
            except ValueError:
                break
            if list(item.series_ids) == list(json["seriesid"]):
                key = item.key
        content = (
            self.overrides[key]
            if key in self.overrides
            else _dumps(answer(list(json["seriesid"]), start, end))
        )
        return httpx.Response(200, content=content, request=httpx.Request("POST", url))

    def close(self) -> None:
        return None


def _dumps(document: dict[str, Any]) -> bytes:
    return json.dumps(document).encode()


def fixture_config() -> BlsAtusConfig:
    return BlsAtusConfig(min_spacing_seconds=0, max_attempts=1, api_key=TEST_KEY)


def run_request(
    connection_factory: Callable[[], connection],
    window_start: int,
    batch_no: int = 1,
    *,
    client: FixtureClient | None = None,
) -> tuple[UUID, int, int]:
    """Capture, replay and publish one request; return (run, figures, published)."""
    run_id, _capture = capture_request(
        connection_factory,
        get_request(window_start, batch_no),
        config=fixture_config(),
        client=client or FixtureClient(),
    )
    figures = replay_run(connection_factory, run_id=run_id)
    published = publish_run(connection_factory, run_id=run_id)
    return run_id, figures, published


def reviewed_warehouse(
    connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    """Seed the nation; remove all ATUS state afterwards."""
    reader = connection_factory()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT 1 FROM silver_ref.dim_geo_entity WHERE geo_id = %s", (NATION,)
            )
            preexisting = cursor.fetchone() is not None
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
                cursor.execute("DELETE FROM control.bls_atus_request")
                delete_capture_graph(cursor, owned_runs)
                if not preexisting:
                    delete_geography(cursor, NATION)
            database_connection.commit()
        except BaseException:
            database_connection.rollback()
            raise
        finally:
            database_connection.close()

    request.addfinalizer(cleanup)
    if not preexisting:
        writer = connection_factory()
        try:
            with writer.cursor() as cursor:
                seed_geography(
                    cursor, geo_type="nation", vintage=2023, name="United States"
                )
            writer.commit()
        except BaseException:
            writer.rollback()
            raise
        finally:
            writer.close()
    return connection_factory
