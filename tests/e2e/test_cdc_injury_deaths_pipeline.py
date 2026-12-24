"""Deterministic CDC injury deaths from captured pages to the API.

The fixture rows are CDC's own, served page by page through the adapter's own
capture path by a scripted client; nothing here reaches the network.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.glossary.harvest import Publisher, harvest_publisher
from tests.support import cdc_injury_deaths as injury
from tests.support.api import real_api_client

pytestmark = [pytest.mark.e2e, pytest.mark.database, pytest.mark.slow]

SOURCE_CODE = "CDC_INJURY_DEATHS"


@pytest.fixture
def warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return injury.reviewed_warehouse(postgres_connection_factory, request)


def test_injury_deaths_reach_the_neutral_api_with_withheld_counts(warehouse) -> None:
    """Covers: ETL-147 — a county's yearly suicides with CDC's figures, a withheld
    count that says so, and no modeled rate."""
    for level in ("county", "state", "nation"):
        injury.run_dataset(warehouse, level)
    assert harvest_publisher(warehouse, Publisher("gold_cdc_injury_deaths")) == 10

    with real_api_client() as client:
        capabilities = client.get("/api/v1/catalog/capabilities").json()
        assert next(
            item for item in capabilities["items"] if item["source_code"] == SOURCE_CODE
        )["served_by_neutral_routes"]

        def series(metric: str, geo_id: str) -> list[dict]:
            response = client.get(
                "/api/v1/observations",
                params={
                    "metric_code": f"{SOURCE_CODE}:{metric}",
                    "geo_id": geo_id,
                    "limit": 500,
                },
            )
            assert response.status_code == 200, response.text
            return response.json()["items"]

        yearly = {
            item["period_start"][:4]: (item["value"], item["geo_level"])
            for item in series("suicide_deaths", injury.DANE)
            if item["dimensions"]["period_type"] == "year"
        }
        assert yearly == {
            "2019": ("54", "COUNTY"),
            "2020": ("78", "COUNTY"),
            "2021": ("64", "COUNTY"),
            "2022": ("93", "COUNTY"),
            "2023": ("76", "COUNTY"),
            "2024": ("87", "COUNTY"),
        }
        withheld = next(
            item
            for item in series("firearm_homicide_deaths", injury.DANE)
            if item["period_start"].startswith("2022")
        )
        assert withheld["value"] is None
        assert withheld["dimensions"]["missing_reason"] == "suppressed"
        assert withheld["dimensions"]["value_source"] == "1-9"
        modeled = [
            item
            for item in series("firearm_homicide_death_rate", injury.DANE)
            if item["dimensions"]["missing_reason"] == "modeled"
        ]
        assert modeled and all(
            item["value"] is None and item["dimensions"]["value_source"] == "rate_m=1"
            for item in modeled
        )
        months = [
            item
            for item in series("homicide_deaths", injury.NATION)
            if item["dimensions"]["period_type"] == "month"
        ]
        assert len(months) == 91
