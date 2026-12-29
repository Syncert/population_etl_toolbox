"""Real PostgreSQL MEPS employer premium capture-to-gold contract.

Covers: ETL-145
"""

from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.ahrq_meps_ic.config import AhrqMepsIcConfig
from data_ingestion_toolbox.ahrq_meps_ic.measures import MEASURES
from data_ingestion_toolbox.ahrq_meps_ic.plan import answered_years
from data_ingestion_toolbox.ahrq_meps_ic.registry import PLACE_BY_NAME, files_for_year
from data_ingestion_toolbox.ahrq_meps_ic.silver_ahrq_meps_ic.load import ingest_year
from data_ingestion_toolbox.glossary.harvest import (
    Publisher,
    harvest_publisher,
    process_pending_events,
)
from data_ingestion_toolbox.quality.sources import (
    ahrq_meps_ic_file_reconciliation,
    ahrq_meps_ic_share_agreement,
)
from tests.support import ahrq_meps_ic as meps
from tests.support.dol_childcare import rows

pytestmark = [pytest.mark.integration, pytest.mark.database]

CONFIG = AhrqMepsIcConfig(min_spacing_seconds=0, max_attempts=1)


@pytest.fixture
def warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return meps.reviewed_warehouse(postgres_connection_factory, request)


def _outcome(factory: Callable[[], connection], executor):
    reader = factory()
    try:
        with reader.cursor() as cursor:
            return executor(cursor, {})[0]
    finally:
        reader.close()


def _latest(factory, metric_key: str, geo_id: str) -> dict[int, tuple]:
    return {
        year: (value, reason, error)
        for year, value, reason, error in rows(
            factory,
            """
            SELECT year, value, missing_reason, standard_error
            FROM gold_ahrq_meps_ic.observation_latest
            WHERE metric_key = %s AND geo_id = %s
            """,
            (metric_key, geo_id),
        )
    }


def test_both_layouts_meet_in_one_series_and_missing_figures_say_why(
    warehouse,
) -> None:
    """Covers: ETL-145 — a page and a workbook give one series per place."""
    assert _outcome(warehouse, ahrq_meps_ic_file_reconciliation).result == (
        "not_applicable"
    )
    assert _outcome(warehouse, ahrq_meps_ic_share_agreement).result == "not_applicable"
    for key in meps.FIXTURE_FILES:
        meps.run_file(warehouse, key)
    family = _latest(warehouse, "family_premium", meps.WISCONSIN)
    assert family.keys() == {2020, 2021, 2025}
    assert family[2025][0] == Decimal("27309")
    assert _latest(warehouse, "single_employee_contribution", meps.WYOMING) == {
        1996: (None, "not_shown_separately", None),
        1999: (None, "not_shown_separately", None),
    }
    assert _outcome(warehouse, ahrq_meps_ic_file_reconciliation).result == "pass"
    assert _outcome(warehouse, ahrq_meps_ic_share_agreement).result == "pass"
    assert {
        tuple(row)
        for row in rows(
            warehouse,
            """
            SELECT metric_key, table_number, measure_label, unit
            FROM gold_ahrq_meps_ic.measure_definition
            """,
        )
    } == {(m.metric_key, m.table_number, m.label, m.unit) for m in MEASURES}
    assert harvest_publisher(warehouse, Publisher("gold_ahrq_meps_ic")) == 8


def test_a_year_resumes_repeats_nothing_and_keeps_a_replaced_file_beside_the_first(
    warehouse,
) -> None:
    """Covers: ETL-145 — a stopped year, then CHURN RULE, then a replacement."""
    client = meps.FixtureClient(fill=True)
    meps.run_file(warehouse, "2024:US", client=client)

    def answered() -> set[int]:
        reader = warehouse()
        try:
            return answered_years(reader)
        finally:
            reader.close()

    assert answered() == set()
    count = len(files_for_year(2024))
    assert ingest_year(warehouse, 2024, config=CONFIG, client=client) == {
        "files": count,
        "published": count - 1,
        "refused": 0,
        "figures": 8 * (count - 1),
    }
    assert answered() == {2024}
    stored = rows(warehouse, "SELECT COUNT(*) FROM silver_ahrq_meps_ic.fact_figure")
    assert stored == [(8 * count,)]
    assert ingest_year(warehouse, 2024, config=CONFIG, client=client)["figures"] == 0
    assert (
        rows(warehouse, "SELECT COUNT(*) FROM silver_ahrq_meps_ic.fact_figure")
        == stored
    )
    process_pending_events(warehouse)

    replaced = meps.place_workbook(
        2024, PLACE_BY_NAME["Wisconsin"], {"single_premium": "1,234"}
    )
    meps.run_file(
        warehouse, "2024:WI", client=meps.FixtureClient({"2024:WI": replaced})
    )
    assert _latest(warehouse, "single_premium", meps.WISCONSIN)[2024][0] == Decimal(
        "1234"
    )
    assert rows(
        warehouse,
        """
        SELECT COUNT(*) FROM gold_ahrq_meps_ic.observation_revision
        WHERE metric_key = 'single_premium' AND geo_id = %s
        """,
        (meps.WISCONSIN,),
    ) == [(2,)]
    # The share is still AHRQ's 20 percent of the old premium: the rule says so.
    disagreement = _outcome(warehouse, ahrq_meps_ic_share_agreement)
    assert disagreement.result == "warn"


def test_a_refused_file_is_recorded_and_serves_nothing(warehouse) -> None:
    """Covers: ETL-145 — quarantined, asked for again, and failed by DQ-MEPS-003."""
    wrong = meps.place_workbook(2025, PLACE_BY_NAME["Utah"])
    _run, figures, published = meps.run_file(
        warehouse, "2025:WI", client=meps.FixtureClient({"2025:WI": wrong})
    )
    assert (figures, published) == (0, 0)
    assert rows(warehouse, "SELECT error_code FROM silver_ahrq_meps_ic.quarantine") == [
        ("unexpected_place",)
    ]
    assert rows(warehouse, "SELECT * FROM gold_ahrq_meps_ic.observation_latest") == []
    assert _outcome(warehouse, ahrq_meps_ic_file_reconciliation).result == "fail"
    meps.run_file(warehouse, "2025:WI")
    assert _outcome(warehouse, ahrq_meps_ic_file_reconciliation).result == "pass"
