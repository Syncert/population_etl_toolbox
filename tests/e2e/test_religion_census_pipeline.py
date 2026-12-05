"""Deterministic religion census flow from captured files to the API.

Every ARDA byte for 1952-1990 is ARDA's own, cut to Wisconsin and two of
its counties; no 2000-2020 file is checked in, so a held stand-in study and
made-up 2020-layout workbooks take their place
(see ``tests/fixtures/religion_census/SOURCE_NOTES.md``). They are played
through the adapter's own capture path by a scripted client; nothing here
reaches the network. The node proves what a reader must be able to see:
Dane County's church membership across the served studies through the
neutral `/api/v1/observations` route with the study's own cell text, and
nothing from a study whose publisher has not given permission to repost it.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.glossary import emit_latest_publisher_ready
from data_ingestion_toolbox.glossary.harvest import Publisher, harvest_publisher
from tests.support import religion_census as religion
from tests.support.api import real_api_client

pytestmark = [pytest.mark.e2e, pytest.mark.database, pytest.mark.slow]

SOURCE_CODE = "RELIGION_CENSUS"
PUBLISHER_SCHEMA = "gold_religion_census"
MEMBERS_ALL = f"{SOURCE_CODE}:religion:members:all"
ADHERENTS_GROUP = f"{SOURCE_CODE}:religion:adherents:group"
DANE = "state:55|county:025"


@pytest.fixture
def religion_warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return religion.reviewed_warehouse(postgres_connection_factory, request)


def _rows(factory: Callable[[], connection], sql: str) -> list[tuple]:
    reader = factory()
    try:
        with reader.cursor() as cursor:
            cursor.execute(sql)
            return list(cursor.fetchall())
    finally:
        reader.close()


def test_dane_county_membership_reaches_the_neutral_api_and_unpermitted_studies_do_not(
    religion_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-139 — Dane County's members in 1952, 1971, 1980 and 1990
    through `/api/v1/observations` as ARDA published them, and no figure of
    a study awaiting permission anywhere the API reads.

    Covers: E2E-004 — reading the frozen files again adds no row and the
        views answer the same rows.
    """
    factory = religion_warehouse
    release_id, changed, published = religion.load_release(factory)
    assert release_id is not None and changed > 0 and published == 1

    summary = f"""
        SELECT study_year, value::BIGINT
        FROM gold_religion_census.observation_latest
        WHERE geo_id = '{DANE}' AND group_key = 'ALL' AND measure_id = 'members'
        ORDER BY study_year
    """
    rows = _rows(factory, summary)
    assert rows == [(1952, 99_758), (1971, 66_740), (1980, 70_575), (1990, 73_118)]

    emit_latest_publisher_ready(factory, publisher_schema=PUBLISHER_SCHEMA)
    assert harvest_publisher(factory, Publisher(PUBLISHER_SCHEMA)) >= 2

    with real_api_client() as client:
        catalog = client.get(
            "/api/v1/catalog/metrics", params={"source_code": SOURCE_CODE, "limit": 100}
        ).json()
        codes = {item["metric_code"] for item in catalog["items"]}
        assert {MEMBERS_ALL, ADHERENTS_GROUP} <= codes

        capabilities = client.get("/api/v1/catalog/capabilities").json()
        entry = next(
            item for item in capabilities["items"] if item["source_code"] == SOURCE_CODE
        )
        assert entry["served_by_neutral_routes"] is True

        params = {"metric_code": MEMBERS_ALL, "geo_id": DANE, "limit": 100}
        dane = client.get("/api/v1/observations", params=params)
        assert dane.status_code == 200, dane.text
        items = dane.json()["items"]
        assert [item["period_start"][:10] for item in items] == [
            "1952-01-01",
            "1971-01-01",
            "1980-01-01",
            "1990-01-01",
        ]
        assert [float(item["value"]) for item in items] == [
            99_758,
            66_740,
            70_575,
            73_118,
        ]
        assert items[-1]["geo_level"] == "COUNTY"
        assert items[-1]["dimensions"]["value_source"] == "73118"
        assert items[-1]["dimensions"]["study_key"] == "cms1990_county"

        groups = client.get(
            "/api/v1/observations",
            params={"metric_code": ADHERENTS_GROUP, "geo_id": DANE, "limit": 500},
        ).json()["items"]
        assert groups
        assert {item["period_start"][:4] for item in groups} <= {"1971", "1980", "1990"}
        served_studies = {item["dimensions"]["study_key"] for item in groups + items}
        assert religion.HELD_STUDY_KEY not in served_studies
        assert "usrc2020" not in served_studies

        assert religion.load_release(factory) == (None, 0, 0)
        assert _rows(factory, summary) == rows
        repeat = client.get("/api/v1/observations", params=params).json()
        assert repeat["items"] == items
