"""Deterministic household debt from a captured workbook to the API.

The fixture workbooks are the New York Fed's own, played through the
adapter's own capture path by a scripted client; nothing here reaches the
network.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.glossary.harvest import Publisher, harvest_publisher
from data_ingestion_toolbox.nyfed_hhdc.registry import STATE_WORKBOOK
from tests.support import nyfed_hhdc as hhdc
from tests.support.api import real_api_client

pytestmark = [pytest.mark.e2e, pytest.mark.database, pytest.mark.slow]

SOURCE_CODE = "NYFED_HHDC"


@pytest.fixture
def warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return hhdc.reviewed_warehouse(postgres_connection_factory, request)


def test_household_debt_reaches_the_neutral_api_with_its_attribution(warehouse) -> None:
    """Covers: ETL-146 — the nation's quarterly balance and a state's fourth
    quarter reach `/api/v1/observations`, each with the New York Fed's source
    line, and a cell the file leaves blank says so."""
    hhdc.run_file(warehouse, hhdc.REPORT)
    hhdc.run_file(warehouse, STATE_WORKBOOK)
    assert harvest_publisher(warehouse, Publisher("gold_nyfed_hhdc")) == 44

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

        nation = series("balance_credit_card", "us:1")
        assert len(nation) == 95
        newest = next(item for item in nation if item["period_start"] == "2026-07-01")
        assert (newest["value"], newest["geo_level"], newest["period_end"]) == (
            "1.285",
            "NATIONAL",
            "2026-09-30",
        )
        assert newest["dimensions"]["attribution"].startswith(
            "Source: New York Fed Consumer Credit Panel / Equifax."
        )
        wisconsin = series("state_pct_balance_90plus_credit_card", hhdc.WISCONSIN)
        assert {item["period_start"][:4] for item in wisconsin} == {
            str(year) for year in range(2003, 2026)
        }
        blank = series("pct_balance_new_90plus_student_loan", "us:1")
        first = next(item for item in blank if item["period_start"] == "2003-01-01")
        assert first["value"] is None
        assert first["dimensions"]["missing_reason"] == "not_published"
