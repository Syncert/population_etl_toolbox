"""Real PostgreSQL HealthCare.gov premium capture-to-gold contract.

Covers: ETL-143
"""

from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.cms_marketplace.measures import (
    ALL_MEASURES,
    ENROLLMENT_MEASURES,
    MEASURES,
)
from data_ingestion_toolbox.cms_marketplace.plan import answered_years
from data_ingestion_toolbox.glossary.harvest import (
    Publisher,
    harvest_publisher,
    process_pending_events,
)
from data_ingestion_toolbox.quality.sources import (
    cms_marketplace_file_reconciliation,
    cms_marketplace_unplaced_counties,
)
from tests.support import cms_marketplace as market
from tests.support.dol_childcare import rows

pytestmark = [pytest.mark.integration, pytest.mark.database]


@pytest.fixture
def warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return market.reviewed_warehouse(postgres_connection_factory, request)


def _outcome(factory: Callable[[], connection], executor):
    reader = factory()
    try:
        with reader.cursor() as cursor:
            return executor(cursor, {})[0]
    finally:
        reader.close()


def _latest(factory, metric_key: str, geo_id: str) -> dict[int, Decimal | None]:
    return dict(
        rows(
            factory,
            """
            SELECT year, value FROM gold_cms_marketplace.observation_latest
            WHERE metric_key = %s AND geo_id = %s
            """,
            (metric_key, geo_id),
        )
    )


def test_every_layout_reaches_gold_on_its_county(warehouse) -> None:
    """Covers: ETL-143 — named and coded counties meet in one series, and an
    unplaced county is counted, not served."""
    assert _outcome(warehouse, cms_marketplace_file_reconciliation).result == (
        "not_applicable"
    )
    for key in market.FIXTURE_FILES:
        market.run_file(warehouse, key)
    # 2016 names the county, 2017 on gives its code.
    assert _latest(warehouse, "lowest_silver_premium:age_40", market.MENOMINEE) == {
        2016: Decimal("277.83"),
        2017: Decimal("389.53"),
        2019: Decimal("581.53"),
        2026: Decimal("563.70"),
    }
    assert _latest(warehouse, "lowest_silver_premium:age_40", market.SHANNON) == {
        2014: Decimal("304.12"),
        2016: Decimal("352.44"),
        2017: Decimal("448.58"),
    }
    assert _latest(
        warehouse, "second_lowest_silver_ehb_premium:age_40", market.SHANNON
    ).keys() == {2016, 2017}
    assert _outcome(warehouse, cms_marketplace_file_reconciliation).result == "pass"
    unplaced = _outcome(warehouse, cms_marketplace_unplaced_counties)
    assert (unplaced.result, unplaced.observed_count) == ("warn", 1)

    assert rows(
        warehouse,
        """
        SELECT rating_area_label FROM gold_cms_marketplace.county_rating_area
        WHERE geo_id = %s AND plan_year = 2026
        """,
        (market.DANE,),
    ) == [("WI Rating Area 2",)]
    assert rows(
        warehouse,
        """
        SELECT geo_id, coverage_status, counties_listed
        FROM gold_cms_marketplace.state_coverage
        WHERE plan_year = 2014 AND geo_id IN ('state:46', 'state:55')
        ORDER BY geo_id
        """,
    ) == [("state:46", "listed", 1), ("state:55", "not_in_files", 0)]
    assert {
        tuple(row)
        for row in rows(
            warehouse,
            """
            SELECT metric_key, measure_id, age, measure_label, unit
            FROM gold_cms_marketplace.measure_definition
            """,
        )
    } == {(m.metric_key, m.measure_id, m.age, m.label, m.unit) for m in ALL_MEASURES}


def test_a_repeated_read_stores_nothing_and_a_corrected_file_replaces_it(
    warehouse,
) -> None:
    """Covers: ETL-143 — CHURN RULE, then a correction beside the original."""
    key = "2026:federal"
    market.run_file(warehouse, key)
    stored = rows(warehouse, "SELECT COUNT(*) FROM silver_cms_marketplace.fact_figure")
    _run, figures, published = market.run_file(warehouse, key)
    assert (figures, published) == (0, 0)
    assert (
        rows(warehouse, "SELECT COUNT(*) FROM silver_cms_marketplace.fact_figure")
        == stored
    )
    assert rows(
        warehouse,
        "SELECT status, COUNT(*) FROM control.cms_marketplace_file GROUP BY 1 ORDER BY 1",
    ) == [("published", 1), ("unchanged", 1)]

    corrected = market.landscape_bytes(
        [
            market.plan_row("11111WI0010001", "Silver", 400),
            market.plan_row("11111WI0010002", "Silver", 410),
        ]
    )
    market.run_file(
        warehouse, key, client=market.FixtureClient({"2026:federal": corrected})
    )
    metric = "second_lowest_silver_premium:age_40"
    assert _latest(warehouse, metric, market.DANE) == {2026: Decimal("410.00")}
    assert rows(
        warehouse,
        """
        SELECT value FROM gold_cms_marketplace.observation_revision
        WHERE metric_key = %s AND geo_id = %s ORDER BY retrieved_at
        """,
        (metric, market.DANE),
    ) == [(Decimal("547.95"),), (Decimal("410.00"),)]
    bronze = rows(
        warehouse,
        """
        SELECT value, value_status, missing_reason
        FROM gold_cms_marketplace.observation_latest
        WHERE metric_key = 'lowest_bronze_premium:age_40' AND geo_id = %s
        """,
        (market.DANE,),
    )
    assert bronze == [(None, "missing", "no_plan_listed")]


def test_a_refused_file_serves_nothing_and_its_year_is_asked_again(warehouse) -> None:
    """Covers: ETL-143"""
    broken = market.landscape_bytes(
        [market.plan_row("11111WI0010001", "Copper", 400)], banner=1
    )
    _run, figures, published = market.run_file(
        warehouse, "2027:federal", client=market.FixtureClient({"2027:federal": broken})
    )
    assert (figures, published) == (0, 0)
    assert rows(
        warehouse,
        """
        SELECT source_row_index, error_code FROM silver_cms_marketplace.quarantine
        ORDER BY 1
        """,
    ) == [(0, "rows_unreadable"), (3, "metal_level_unknown")]
    assert _outcome(warehouse, cms_marketplace_file_reconciliation).result == "fail"
    reader = warehouse()
    try:
        assert answered_years(reader) == set()
    finally:
        reader.close()


def test_the_glossary_receives_one_metric_per_measure(warehouse) -> None:
    """Covers: ETL-143"""
    market.run_file(warehouse, "2026:federal")
    process_pending_events(warehouse)
    harvest_publisher(warehouse, Publisher("gold_cms_marketplace"))
    published = rows(
        warehouse,
        """
        SELECT source_object_key, valid_geo_grains, source_watermark
        FROM gold_cms_marketplace.metric_publisher
        """,
    )
    assert {row[0] for row in published} == {m.metric_key for m in MEASURES}
    assert {(tuple(row[1]), row[2]) for row in published} == {(("COUNTY",), "2026")}


def test_enrollment_files_reach_gold_by_county_state_and_nation(warehouse) -> None:
    """Covers: ETL-144 — each file's own figures land on their place, a withheld
    one has its reason and no number, and a repeated read stores nothing."""
    for key in market.ENROLLMENT_FIXTURES:
        market.run_file(warehouse, key)
    assert _latest(warehouse, "plan_selections", market.DANE) == {
        2015: Decimal(14504),
        2017: Decimal(17733),
        2019: Decimal(15972),
        2026: Decimal(24437),
    }
    after = "average_premium_after_tax_credit"
    assert _latest(warehouse, after, market.DANE) == {
        2019: Decimal("209.89"),
        2026: Decimal(286),
    }
    assert _latest(warehouse, after, market.WISCONSIN) == {
        2017: Decimal("189.21"),
        2026: Decimal(250),
    }
    assert _latest(warehouse, after, market.NATION) == {2017: None, 2026: Decimal(178)}
    assert rows(
        warehouse,
        """
        SELECT value, value_source, value_status, missing_reason
        FROM gold_cms_marketplace.observation_latest
        WHERE metric_key = 'consumers_with_tax_credit' AND year = 2015 AND geo_id = %s
        """,
        (market.MENOMINEE,),
    ) == [(None, "*", "missing", "suppressed")]
    assert _outcome(warehouse, cms_marketplace_file_reconciliation).result == "pass"
    # Two states of 51 are seeded, in two state files.
    unplaced = _outcome(warehouse, cms_marketplace_unplaced_counties)
    assert (unplaced.result, unplaced.observed_count) == ("warn", 98)
    # An enrollment file says nothing about which states' plans CMS lists.
    assert rows(warehouse, "SELECT * FROM gold_cms_marketplace.state_coverage") == []
    _run, figures, published = market.run_file(warehouse, "2026:enrollment_state")
    assert (figures, published) == (0, 0)
    assert dict(
        rows(
            warehouse,
            """
            SELECT source_object_key, valid_geo_grains
            FROM gold_cms_marketplace.metric_publisher
            """,
        )
    ) == {
        measure.metric_key: ["COUNTY", "NATIONAL", "STATE"]
        for measure in ENROLLMENT_MEASURES
    }
