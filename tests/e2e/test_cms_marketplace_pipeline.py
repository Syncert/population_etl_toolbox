"""Deterministic HealthCare.gov premiums from a captured file to the API.

The fixture rows are CMS's own, played through the adapter's own capture path
by a scripted client; nothing here reaches the network. The node proves what
a premium must not lose on the way to a consumer: its county, its plan year,
the age it is for, and the plan it is read from.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.glossary.harvest import Publisher, harvest_publisher
from tests.support import cms_marketplace as market
from tests.support.api import real_api_client

pytestmark = [pytest.mark.e2e, pytest.mark.database, pytest.mark.slow]

SOURCE_CODE = "CMS_MARKETPLACE"


@pytest.fixture
def warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return market.reviewed_warehouse(postgres_connection_factory, request)


def test_county_premiums_reach_the_neutral_api_with_the_plan_they_are_read_from(
    warehouse,
) -> None:
    """Covers: ETL-143 — Dane County's 2026 second-lowest silver premium at age
    40 reaches `/api/v1/observations` as listed, and its county series runs
    across the years the files name and code the county."""
    for key in ("2017:federal", "2019:federal", "2026:federal"):
        market.run_file(warehouse, key)
    assert harvest_publisher(warehouse, Publisher("gold_cms_marketplace")) > 0

    with real_api_client() as client:
        capabilities = client.get("/api/v1/catalog/capabilities").json()
        assert next(
            item for item in capabilities["items"] if item["source_code"] == SOURCE_CODE
        )["served_by_neutral_routes"]

        response = client.get(
            "/api/v1/observations",
            params={
                "metric_code": f"{SOURCE_CODE}:second_lowest_silver_premium:age_40",
                "geo_id": market.DANE,
            },
        )
        assert response.status_code == 200, response.text
        (dane,) = response.json()["items"]
        assert (dane["value"], dane["period_start"], dane["geo_level"]) == (
            "547.95",
            "2026-01-01",
            "COUNTY",
        )
        assert dane["dimensions"]["age"] == "40"
        assert dane["dimensions"]["plan_id"] == "94529WI0240058"
        assert dane["dimensions"]["metal_level"] == "Silver"

        series = client.get(
            "/api/v1/observations",
            params={
                "metric_code": f"{SOURCE_CODE}:lowest_silver_premium:age_40",
                "geo_id": market.MENOMINEE,
            },
        ).json()["items"]
        assert {item["period_start"][:4]: item["value"] for item in series} == {
            "2017": "389.53",
            "2019": "581.53",
            "2026": "563.70",
        }
