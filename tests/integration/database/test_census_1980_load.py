"""The 1980 STF 3A file captured into raw capture and replayed into the revision table.

Covers: ETL-098
"""

from __future__ import annotations

from collections.abc import Callable

import httpx
import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.census_acs import load_1980
from data_ingestion_toolbox.census_acs.stf1980 import state_zip_url
from tests.unit.census.test_stf1980 import _zip

pytestmark = [pytest.mark.integration, pytest.mark.database]

ENTITIES = (
    ("state:55", "state", "55", None),
    ("state:55|county:025", "county", "55", "025"),
)


def test_a_state_is_captured_byte_for_byte_and_replayed_as_1980(
    postgres_connection_factory: Callable[[], connection], monkeypatch
) -> None:
    """Covers: ETL-098 -- the zip in raw capture; only counties the reference names; a rerun skips."""
    payload = _zip("wi")
    requested: list[str] = []

    def get(self, url: str, **_kwargs) -> httpx.Response:
        requested.append(url)
        return httpx.Response(200, content=payload, request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx.Client, "get", get)
    monkeypatch.setattr(load_1980.time, "sleep", lambda _seconds: None)

    database = postgres_connection_factory()
    database.autocommit = True
    try:
        with database.cursor() as cursor:
            for geo_id, geo_type, state, county in ENTITIES:
                cursor.execute(
                    """
                    INSERT INTO silver_ref.dim_geo_entity (
                        geo_id, geo_type, state_fips, county_fips,
                        first_seen_version, last_seen_version
                    ) VALUES (%s, %s, %s, %s, 1, 1)
                    ON CONFLICT (geo_id) DO NOTHING
                    """,
                    (geo_id, geo_type, state, county),
                )
        results = load_1980.load(postgres_connection_factory, only_states=["wi"])
        again = load_1980.load(postgres_connection_factory, only_states=["wi"])
        with database.cursor() as cursor:
            cursor.execute(
                """
                SELECT blob.payload_size, capture.media_type
                FROM raw_capture.response_capture AS capture
                JOIN raw_capture.payload_blob AS blob USING (payload_checksum)
                WHERE capture.endpoint = %s
                """,
                (state_zip_url("wi"),),
            )
            captured = cursor.fetchall()
            cursor.execute(
                """
                SELECT geo_level, county_fips_source, variable_name, value
                FROM silver_census.observation_revision
                WHERE dataset = 'dec1980stf3' AND year = 1980
                ORDER BY geo_level, county_fips_source NULLS FIRST, variable_name
                """
            )
            revisions = cursor.fetchall()
    finally:
        with database.cursor() as cursor:
            cursor.execute(
                "DELETE FROM silver_census.observation_revision "
                "WHERE dataset = 'dec1980stf3' AND year = 1980"
            )
            cursor.execute(
                "DELETE FROM silver_ref.dim_geo_entity WHERE geo_id = ANY(%s)",
                ([geo_id for geo_id, *_ in ENTITIES],),
            )
        database.close()

    assert requested == [state_zip_url("wi")]  # the rerun asks for nothing
    # Byte for byte (a warehouse loaded before holds the same capture again).
    assert set(captured) == {(len(payload), "application/zip")}
    assert results["wi"]["not_in_reference"] == ["state:55|county:001"]
    assert again == {"wi": {"skipped": 1}}
    assert [(level, county, name) for level, county, name, _ in revisions] == [
        ("county", "025", "B08201_001E"),
        ("county", "025", "B08201_002E"),
        ("county", "025", "B08201_003E"),
        ("county", "025", "B08201_004E"),
        ("state", None, "B08201_001E"),
        ("state", None, "B08201_002E"),
        ("state", None, "B08201_003E"),
        ("state", None, "B08201_004E"),
    ]
    assert revisions[5][3] == 174298
