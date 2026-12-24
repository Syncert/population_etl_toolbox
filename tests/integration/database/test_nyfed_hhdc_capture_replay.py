"""Real PostgreSQL household debt capture-to-gold contract.

Covers: ETL-146
"""

from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.glossary.harvest import (
    Publisher,
    harvest_publisher,
    process_pending_events,
)
from data_ingestion_toolbox.nyfed_hhdc.config import NyfedHhdcConfig
from data_ingestion_toolbox.nyfed_hhdc.measures import MEASURES
from data_ingestion_toolbox.nyfed_hhdc.plan import published_reports
from data_ingestion_toolbox.nyfed_hhdc.registry import STATE_WORKBOOK, ReportWorkbook
from data_ingestion_toolbox.nyfed_hhdc.silver_nyfed_hhdc.load import (
    NyfedHhdcPublicationError,
    ingest_file,
)
from data_ingestion_toolbox.quality.sources import (
    nyfed_hhdc_file_reconciliation,
    nyfed_hhdc_parts_agreement,
)
from tests.support import nyfed_hhdc as hhdc
from tests.support.dol_childcare import rows

pytestmark = [pytest.mark.integration, pytest.mark.database]

CONFIG = NyfedHhdcConfig(min_spacing_seconds=0, max_attempts=1)


@pytest.fixture
def warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return hhdc.reviewed_warehouse(postgres_connection_factory, request)


def _outcome(factory: Callable[[], connection], executor):
    reader = factory()
    try:
        with reader.cursor() as cursor:
            return executor(cursor, {})[0]
    finally:
        reader.close()


def _latest(factory, metric_key: str, geo_id: str) -> dict[tuple[int, int], tuple]:
    return {
        (year, quarter): (value, reason)
        for year, quarter, value, reason in rows(
            factory,
            """
            SELECT year, quarter, value, missing_reason
            FROM gold_nyfed_hhdc.observation_latest
            WHERE metric_key = %s AND geo_id = %s
            """,
            (metric_key, geo_id),
        )
    }


def test_both_workbooks_publish_with_their_attribution_and_missing_cells_say_why(
    warehouse,
) -> None:
    """Covers: ETL-146 — the nation each quarter, every state each fourth quarter."""
    assert (
        _outcome(warehouse, nyfed_hhdc_file_reconciliation).result == "not_applicable"
    )
    assert _outcome(warehouse, nyfed_hhdc_parts_agreement).result == "not_applicable"
    client = hhdc.FixtureClient()
    assert ingest_file(warehouse, hhdc.REPORT, config=CONFIG, client=client) == {
        "file": "report:2026Q3",
        "outcome": "published",
        "figures": 95 * 34,
    }
    assert ingest_file(warehouse, STATE_WORKBOOK, config=CONFIG, client=client) == {
        "file": "state:current",
        "outcome": "published",
        "figures": 23 * 53 * 10,
    }
    total = _latest(warehouse, "balance_total", "us:1")
    assert len(total) == 95
    assert total[(2026, 3)] == (Decimal("19.104699999999998"), None)
    assert _latest(warehouse, "pct_balance_new_90plus_student_loan", "us:1")[
        (2003, 1)
    ] == (
        None,
        "not_published",
    )
    wisconsin = _latest(warehouse, "per_capita_total", hhdc.WISCONSIN)
    assert set(wisconsin) == {(year, 4) for year in range(2003, 2026)}
    assert wisconsin[(2025, 4)] == (Decimal("49210"), None)
    assert rows(
        warehouse,
        """
        SELECT DISTINCT period_start::TEXT, period_end::TEXT, attribution
        FROM gold_nyfed_hhdc.observation_latest
        WHERE metric_key = 'per_capita_total' AND year = 2025
        """,
    ) == [
        (
            "2025-10-01",
            "2025-12-31",
            "Source: New York Fed Consumer Credit Panel / Equifax. © 2026 Federal "
            "Reserve Bank of New York. Content from the New York Fed subject to the "
            "Terms of Use at newyorkfed.org.",
        )
    ]
    assert _outcome(warehouse, nyfed_hhdc_file_reconciliation).result == "pass"
    assert _outcome(warehouse, nyfed_hhdc_parts_agreement).result == "pass"
    assert {
        tuple(row)
        for row in rows(
            warehouse,
            "SELECT metric_key, file_scope, measure_label, unit FROM "
            "gold_nyfed_hhdc.measure_definition",
        )
    } == {(m.metric_key, m.file_scope, m.label, m.unit) for m in MEASURES}
    assert harvest_publisher(warehouse, Publisher("gold_nyfed_hhdc")) == 44


def test_a_repeat_read_stores_nothing_and_a_newer_report_supersedes_history(
    warehouse,
) -> None:
    """Covers: ETL-146 — CHURN RULE, then a restated quarter from a newer report."""
    client = hhdc.FixtureClient()
    ingest_file(warehouse, STATE_WORKBOOK, config=CONFIG, client=client)
    ingest_file(warehouse, hhdc.REPORT, config=CONFIG, client=client)
    stored = rows(warehouse, "SELECT COUNT(*) FROM silver_nyfed_hhdc.fact_figure")
    assert ingest_file(warehouse, STATE_WORKBOOK, config=CONFIG, client=client)[
        "outcome"
    ] == ("unchanged")
    assert (
        rows(warehouse, "SELECT COUNT(*) FROM silver_nyfed_hhdc.fact_figure") == stored
    )
    process_pending_events(warehouse)

    # Not posted yet: nothing is written and the run is not a failure.
    later = ReportWorkbook(2026, 4)
    assert ingest_file(warehouse, later, config=CONFIG, client=client)["outcome"] == (
        "not_posted"
    )
    reader = warehouse()
    try:
        assert published_reports(reader) == {hhdc.REPORT}
    finally:
        reader.close()

    # A replaced workbook restates 2026 Q3's mortgage balance (a newer report does the same).
    def restate(xml: str) -> str:
        return xml.replace("<v>13.374000000000001</v>", "<v>13.4</v>", 1)

    newer = hhdc.rewrite_sheet(hhdc.REPORT.key, "Page 3 Data", restate)
    ingest_file(
        warehouse,
        hhdc.REPORT,
        config=CONFIG,
        client=hhdc.FixtureClient({hhdc.REPORT.key: newer}),
    )
    assert _latest(warehouse, "balance_mortgage", "us:1")[(2026, 3)] == (
        Decimal("13.4"),
        None,
    )
    assert rows(
        warehouse,
        """
        SELECT COUNT(*) FROM gold_nyfed_hhdc.observation_revision
        WHERE metric_key = 'balance_mortgage' AND year = 2026 AND quarter = 3
        """,
    ) == [(2,)]
    # Its own total still says 19.1047: the parts no longer add up and the rule says so.
    assert _outcome(warehouse, nyfed_hhdc_parts_agreement).result == "warn"


def test_a_refused_file_is_recorded_fails_the_task_and_serves_nothing(
    warehouse,
) -> None:
    """Covers: ETL-146 — quarantined, asked for again, and failed by DQ-HHDC-003."""
    wrong = hhdc.fixture_bytes(STATE_WORKBOOK.key)
    client = hhdc.FixtureClient({hhdc.REPORT.key: wrong})
    with pytest.raises(NyfedHhdcPublicationError, match="refused"):
        ingest_file(warehouse, hhdc.REPORT, config=CONFIG, client=client)
    assert rows(warehouse, "SELECT error_code FROM silver_nyfed_hhdc.quarantine") == [
        ("edition_missing",)
    ]
    assert rows(warehouse, "SELECT * FROM gold_nyfed_hhdc.observation_latest") == []
    assert _outcome(warehouse, nyfed_hhdc_file_reconciliation).result == "fail"
    ingest_file(warehouse, hhdc.REPORT, config=CONFIG, client=hhdc.FixtureClient())
    assert _outcome(warehouse, nyfed_hhdc_file_reconciliation).result == "pass"
