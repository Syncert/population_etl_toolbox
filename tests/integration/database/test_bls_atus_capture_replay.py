"""Real PostgreSQL ATUS capture-to-gold contract.

Covers: ETL-146
"""

from __future__ import annotations

import json
from collections.abc import Callable
from decimal import Decimal

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.bls_atus.plan import answered_windows
from data_ingestion_toolbox.bls_atus.registry import SERIES_BY_ID, requests_for_window
from data_ingestion_toolbox.bls_atus.silver_bls_atus.load import ingest_window
from data_ingestion_toolbox.glossary.harvest import (
    Publisher,
    harvest_publisher,
    process_pending_events,
)
from data_ingestion_toolbox.quality.sources import (
    bls_atus_request_reconciliation,
    bls_atus_series_titles,
)
from tests.support import bls_atus as atus
from tests.support.dol_childcare import rows

pytestmark = [pytest.mark.integration, pytest.mark.database]


@pytest.fixture
def warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return atus.reviewed_warehouse(postgres_connection_factory, request)


def _outcome(factory: Callable[[], connection], executor):
    reader = factory()
    try:
        with reader.cursor() as cursor:
            return executor(cursor, {})[0]
    finally:
        reader.close()


def _latest(factory, series_id: str) -> dict[int, tuple]:
    return {
        year: (value, reason, footnote)
        for year, value, reason, footnote in rows(
            factory,
            """
            SELECT year, value, missing_reason, footnote
            FROM gold_bls_atus.observation_latest
            WHERE metric_key = %s AND geo_id = %s
            """,
            (series_id, atus.NATION),
        )
    }


def _answered(factory) -> set[int]:
    reader = factory()
    try:
        return answered_windows(reader)
    finally:
        reader.close()


def test_both_windows_meet_in_one_series_and_2020_says_why(warehouse) -> None:
    """Covers: ETL-146 — 2003-2025 as BLS states it; 2020 missing with its footnote."""
    assert (
        _outcome(warehouse, bls_atus_request_reconciliation).result == "not_applicable"
    )
    assert _outcome(warehouse, bls_atus_series_titles).result == "not_applicable"
    for start in (2003, 2023):
        for item in requests_for_window(start):
            atus.run_request(warehouse, start, item.batch_no)
    work = _latest(warehouse, atus.WORK_SERIES)
    assert sorted(work) == list(range(2003, 2026))
    assert work[2003][0] == Decimal("3.69")
    assert work[2025][0] == Decimal("3.32")
    assert work[2020][:2] == (None, "not_published")
    assert work[2020][2].startswith("M: See Footnote M")
    assert rows(
        warehouse,
        """
        SELECT unit, activity, sex, age, days
        FROM gold_bls_atus.series_definition WHERE metric_key = %s
        """,
        (atus.WORK_SERIES,),
    ) == [
        (
            "hours per day",
            "Working and work-related activities (includes travel)",
            "Both sexes",
            "15 years and over",
            "All days",
        )
    ]
    assert _outcome(warehouse, bls_atus_request_reconciliation).result == "pass"
    assert _outcome(warehouse, bls_atus_series_titles).result == "pass"
    assert harvest_publisher(warehouse, Publisher("gold_bls_atus")) == len(SERIES_BY_ID)


def test_a_window_resumes_repeats_nothing_and_keeps_a_revision_beside_the_first(
    warehouse,
) -> None:
    """Covers: ETL-146 — resume by window, then CHURN RULE, then a revised estimate."""
    config = atus.fixture_config()
    client = atus.FixtureClient()
    assert _answered(warehouse) == set()
    count = len(requests_for_window(2003))
    totals = ingest_window(warehouse, 2003, config=config, client=client)
    assert totals["requests"] == totals["published"] == count
    assert totals["refused"] == 0
    assert _answered(warehouse) == {2003}
    stored = rows(warehouse, "SELECT COUNT(*) FROM silver_bls_atus.fact_figure")
    assert ingest_window(warehouse, 2003, config=config, client=client)["figures"] == 0
    assert rows(warehouse, "SELECT COUNT(*) FROM silver_bls_atus.fact_figure") == stored
    process_pending_events(warehouse)

    revised = atus.fixture_answer(2023)
    revised["Results"]["series"][0]["data"][0]["value"] = "3.30"
    atus.run_request(
        warehouse,
        2023,
        client=atus.FixtureClient({"2023:001": json.dumps(revised).encode()}),
    )
    atus.run_request(warehouse, 2023)
    assert _latest(warehouse, atus.WORK_SERIES)[2025][0] == Decimal("3.32")
    assert rows(
        warehouse,
        """
        SELECT value FROM gold_bls_atus.observation_revision
        WHERE metric_key = %s AND year = 2025 ORDER BY retrieved_at
        """,
        (atus.WORK_SERIES,),
    ) == [(Decimal("3.30"),), (Decimal("3.32"),)]


def test_a_refused_answer_is_recorded_and_serves_nothing(warehouse) -> None:
    """Covers: ETL-146 — quarantined, asked for again, and failed by DQ-ATUS-003."""
    wrong = atus.fixture_answer(2003)
    wrong["Results"]["series"][0]["data"][0]["period"] = "M12"
    _run, figures, published = atus.run_request(
        warehouse,
        2003,
        client=atus.FixtureClient({"2003:001": json.dumps(wrong).encode()}),
    )
    assert (figures, published) == (0, 0)
    assert rows(warehouse, "SELECT error_code FROM silver_bls_atus.quarantine") == [
        ("not_annual",)
    ]
    assert rows(warehouse, "SELECT * FROM gold_bls_atus.observation_latest") == []
    assert _outcome(warehouse, bls_atus_request_reconciliation).result == "fail"
    atus.run_request(warehouse, 2003)
    assert _outcome(warehouse, bls_atus_request_reconciliation).result == "pass"


def test_a_renamed_series_warns(warehouse) -> None:
    """Covers: ETL-146 — DQ-ATUS-004 warns when BLS gives a series another title."""
    renamed = atus.fixture_answer(2003)
    renamed["Results"]["series"][0]["catalog"]["series_title"] = "Something else"
    atus.run_request(
        warehouse,
        2003,
        client=atus.FixtureClient({"2003:001": json.dumps(renamed).encode()}),
    )
    outcome = _outcome(warehouse, bls_atus_series_titles)
    assert outcome.result == "warn"
    assert outcome.observed_count == 1
