"""Deterministic ATUS estimates from a captured answer to the API.

The fixture answers are BLS's own, played through the adapter's own capture
path by a scripted client; nothing here reaches the network.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.bls_atus.registry import SERIES_BY_ID, requests_for_window
from data_ingestion_toolbox.glossary.harvest import Publisher, harvest_publisher
from tests.support import bls_atus as atus
from tests.support.api import real_api_client

pytestmark = [pytest.mark.e2e, pytest.mark.database, pytest.mark.slow]

SOURCE_CODE = "BLS_ATUS"


@pytest.fixture
def warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return atus.reviewed_warehouse(postgres_connection_factory, request)


def test_time_use_estimates_reach_the_neutral_api_with_2020_not_published(
    warehouse,
) -> None:
    """Covers: ETL-146 — hours a day at work run 2003 to 2025 across both
    windows, as BLS states them, and 2020 says BLS did not publish it."""
    for start in (2003, 2023):
        for item in requests_for_window(start):
            atus.run_request(warehouse, start, item.batch_no)
    assert harvest_publisher(warehouse, Publisher("gold_bls_atus")) == len(SERIES_BY_ID)

    with real_api_client() as client:
        capabilities = client.get("/api/v1/catalog/capabilities").json()
        assert next(
            item for item in capabilities["items"] if item["source_code"] == SOURCE_CODE
        )["served_by_neutral_routes"]

        response = client.get(
            "/api/v1/observations",
            params={
                "metric_code": f"{SOURCE_CODE}:{atus.WORK_SERIES}",
                "geo_id": atus.NATION,
            },
        )
        assert response.status_code == 200, response.text
        items = {item["period_start"][:4]: item for item in response.json()["items"]}
        assert sorted(items) == [str(year) for year in range(2003, 2026)]
        assert items["2003"]["value"] == "3.69"
        assert items["2025"]["value"] == "3.32"
        assert items["2025"]["geo_level"] == "NATIONAL"
        assert items["2025"]["dimensions"]["activity"].startswith("Working")
        covid = items["2020"]
        assert covid["value"] is None
        assert covid["dimensions"]["missing_reason"] == "not_published"
        assert covid["dimensions"]["footnote"].startswith("M:")
