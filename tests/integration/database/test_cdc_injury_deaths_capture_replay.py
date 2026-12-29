"""Real PostgreSQL CDC injury death capture-to-gold contract.

Covers: ETL-148
"""

from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.cdc_injury_deaths.registry import MEASURES
from data_ingestion_toolbox.glossary.harvest import Publisher, harvest_publisher
from data_ingestion_toolbox.quality.sources import (
    cdc_injury_deaths_parts_within_totals,
    cdc_injury_deaths_read_reconciliation,
    cdc_injury_deaths_unplaced,
)
from tests.support import cdc_injury_deaths as injury
from tests.support.dol_childcare import rows

pytestmark = [pytest.mark.integration, pytest.mark.database]


@pytest.fixture
def warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return injury.reviewed_warehouse(postgres_connection_factory, request)


def _outcome(factory: Callable[[], connection], executor):
    reader = factory()
    try:
        with reader.cursor() as cursor:
            return executor(cursor, {})[0]
    finally:
        reader.close()


def _latest(factory, metric_key: str, geo_id: str) -> dict[tuple, tuple]:
    return {
        (kind, str(start)): (value, source, reason)
        for kind, start, value, source, reason in rows(
            factory,
            """
            SELECT period_type, period_start, value, value_source, missing_reason
            FROM gold_cdc_injury_deaths.observation_latest
            WHERE metric_key = %s AND geo_id = %s
            """,
            (metric_key, geo_id),
        )
    }


def test_counts_stay_withheld_and_modeled_rates_are_not_served(warehouse) -> None:
    """Covers: ETL-148 — CDC's counts, its withheld counts and no model figures."""
    assert _outcome(warehouse, cdc_injury_deaths_read_reconciliation).result == (
        "not_applicable"
    )
    results = {
        level: injury.run_dataset(warehouse, level)
        for level in ("county", "state", "nation")
    }
    assert {level: item["status"] for level, item in results.items()} == dict.fromkeys(
        results, "published"
    )
    # 210 county rows, 35 of them drug overdose, two figures for each other row.
    assert (results["county"]["rows"], results["county"]["set_aside"]) == (210, 35)
    assert results["county"]["figures"] == 2 * 175

    suicide = _latest(warehouse, "suicide_deaths", injury.DANE)
    assert suicide[("year", "2022-01-01")] == (Decimal("93"), "93", None)
    assert suicide[("trailing_12_months", "2025-08-01")][0] == Decimal("67")
    rate = _latest(warehouse, "suicide_death_rate", injury.DANE)
    assert rate[("year", "2022-01-01")] == (Decimal("16.4"), "16.40000000000000", None)

    # Dane's firearm homicides of 2022: "1-9", and CDC's modeled 1.3 is not served.
    withheld = _latest(warehouse, "firearm_homicide_deaths", injury.DANE)
    assert withheld[("year", "2022-01-01")] == (None, "1-9", "suppressed")
    modeled = _latest(warehouse, "firearm_homicide_death_rate", injury.DANE)
    assert modeled[("year", "2022-01-01")] == (None, "rate_m=1", "modeled")
    assert rows(
        warehouse,
        """
        SELECT COUNT(*) FROM gold_cdc_injury_deaths.observation_latest
        WHERE missing_reason = 'modeled'
          AND (value IS NOT NULL OR value_source <> 'rate_m=1')
        """,
    ) == [(0,)]

    # Holmes County MS, 2022: a range for the count and a modeled rate.
    holmes = _latest(warehouse, "homicide_deaths", injury.HOLMES)
    assert holmes[("year", "2022-01-01")] == (None, "10-50", "range_only")

    # A state count under ten: withheld, and its rate unstable.
    vermont = _latest(warehouse, "firearm_homicide_deaths", injury.VERMONT)
    assert vermont[("year", "2019-01-01")] == (None, "1-9", "suppressed")
    assert (
        _latest(warehouse, "firearm_homicide_death_rate", injury.VERMONT)[
            ("year", "2019-01-01")
        ][2]
        == "unstable"
    )

    # The nation by month, year and trailing twelve months.
    nation = _latest(warehouse, "homicide_deaths", injury.NATION)
    assert nation[("month", "2019-01-01")][0] == Decimal("1574")
    assert nation[("year", "2019-01-01")][0] == Decimal("19141")
    assert nation[("trailing_12_months", "2025-08-01")][0] == Decimal("15641")

    # Skagway is not in the shared geography: counted, not served.
    assert rows(
        warehouse,
        "SELECT COUNT(*) FROM gold_cdc_injury_deaths.observation_latest WHERE geo_id = %s",
        (injury.SKAGWAY,),
    ) == [(0,)]
    unplaced = _outcome(warehouse, cdc_injury_deaths_unplaced)
    assert (unplaced.result, unplaced.observed_count) == ("warn", 1)
    assert _outcome(warehouse, cdc_injury_deaths_read_reconciliation).result == "pass"
    assert _outcome(warehouse, cdc_injury_deaths_parts_within_totals).result == "pass"
    assert {
        tuple(row)
        for row in rows(
            warehouse,
            "SELECT metric_key, measure_label, unit FROM gold_cdc_injury_deaths.measure_definition",
        )
    } == {(m.metric_key, m.label, m.unit) for m in MEASURES}
    assert harvest_publisher(warehouse, Publisher("gold_cdc_injury_deaths")) == 10


def test_an_unchanged_dataset_is_not_read_and_a_change_stores_only_what_changed(
    warehouse,
) -> None:
    """Covers: ETL-148 — rowsUpdatedAt gates the read; CHURN RULE on a full re-read."""
    first = injury.run_dataset(warehouse, "state")
    stored = first["stored"]
    assert stored == first["figures"]

    client = injury.FixtureClient()
    again = injury.run_dataset(warehouse, "state", client=client)
    assert (again["status"], again["stored"]) == ("unchanged", 0)
    assert [path for path, _ in client.requests] == ["/api/views/fpsi-y8tj.json"]

    changed = injury.fixture_rows("state")
    target = next(
        row
        for row in changed
        if row["geoid"] == "55"
        and row["intent"] == "All_Suicide"
        and row["period"] == "2024"
    )
    target["count_sup"] = "999"
    newer = injury.run_dataset(
        warehouse,
        "state",
        client=injury.FixtureClient(
            {"state": changed}, updated_at={"state": 1900000000}
        ),
    )
    assert (newer["status"], newer["stored"]) == ("published", 1)
    assert _latest(warehouse, "suicide_deaths", injury.WISCONSIN)[
        ("year", "2024-01-01")
    ][0] == (Decimal("999"))
    assert rows(
        warehouse,
        """
        SELECT COUNT(*) FROM gold_cdc_injury_deaths.observation_revision
        WHERE metric_key = 'suicide_deaths' AND geo_id = %s AND period_type = 'year'
          AND period_start = '2024-01-01'
        """,
        (injury.WISCONSIN,),
    ) == [(2,)]
    assert _outcome(warehouse, cdc_injury_deaths_read_reconciliation).result == "pass"


def test_a_dataset_changed_mid_read_or_unreadable_is_refused_and_serves_nothing(
    warehouse,
) -> None:
    """Covers: ETL-148 — quarantined, asked for again, and failed by DQ-INJURY-003."""
    moving = injury.FixtureClient(updated_after={"nation": 1900000001})
    result = injury.run_dataset(warehouse, "nation", client=moving)
    assert (result["status"], result["stored"]) == ("quarantined", 0)
    assert rows(
        warehouse, "SELECT error_code FROM silver_cdc_injury_deaths.quarantine"
    ) == [("changed_during_read",)]
    assert _outcome(warehouse, cdc_injury_deaths_read_reconciliation).result == "fail"

    broken = injury.fixture_rows("nation")
    broken[3]["rate"] = "n/a"
    refused = injury.run_dataset(
        warehouse, "nation", client=injury.FixtureClient({"nation": broken})
    )
    assert refused["status"] == "quarantined"
    assert (
        rows(warehouse, "SELECT * FROM gold_cdc_injury_deaths.observation_latest") == []
    )

    injury.run_dataset(warehouse, "nation")
    assert _outcome(warehouse, cdc_injury_deaths_read_reconciliation).result == "pass"
