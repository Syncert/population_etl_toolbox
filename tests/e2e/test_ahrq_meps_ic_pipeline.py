"""Deterministic MEPS employer premiums from a captured file to the API.

The fixture rows are AHRQ's own, played through the adapter's own capture
path by a scripted client; nothing here reaches the network.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.glossary.harvest import Publisher, harvest_publisher
from tests.support import ahrq_meps_ic as meps
from tests.support.api import real_api_client

pytestmark = [pytest.mark.e2e, pytest.mark.database, pytest.mark.slow]

SOURCE_CODE = "AHRQ_MEPS_IC"


@pytest.fixture
def warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return meps.reviewed_warehouse(postgres_connection_factory, request)


def test_employer_premiums_reach_the_neutral_api_across_both_layouts(
    warehouse,
) -> None:
    """Covers: ETL-145 — the family premium of the nation runs from a page to a
    workbook year, with AHRQ's standard error, and a state AHRQ did not show
    says so."""
    for key in ("2002:tiif2", "2020:tiid1", "2025:US", "2025:WI"):
        meps.run_file(warehouse, key)
    assert harvest_publisher(warehouse, Publisher("gold_ahrq_meps_ic")) == 8

    with real_api_client() as client:
        capabilities = client.get("/api/v1/catalog/capabilities").json()
        assert next(
            item for item in capabilities["items"] if item["source_code"] == SOURCE_CODE
        )["served_by_neutral_routes"]

        def series(metric: str, geo_id: str) -> list[dict]:
            response = client.get(
                "/api/v1/observations",
                params={"metric_code": f"{SOURCE_CODE}:{metric}", "geo_id": geo_id},
            )
            assert response.status_code == 200, response.text
            return response.json()["items"]

        nation = series("family_premium", meps.NATION)
        assert {
            item["period_start"][:4]: (
                item["value"],
                item["geo_level"],
                item["dimensions"]["standard_error"],
            )
            for item in nation
        } == {
            "2020": ("20758", "NATIONAL", "123.51"),
            "2025": ("26281", "NATIONAL", "175.57"),
        }
        (unshown,) = series("individual_deductible", meps.VERMONT)
        assert unshown["value"] is None
        assert unshown["dimensions"]["missing_reason"] == "not_shown_separately"
