"""DQ-BLS-010 against a real PostgreSQL: a BLS list kept too long warns.

Covers: ETL-140. download.bls.gov refuses the scheduler for stretches, the
loaders keep the stored list (ADR-0015), and `raw_bls.bls_list_refresh`
records when each list last refreshed. The rule warns once a list goes six
months without one, which is when the owner downloads it again by hand.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.bls.list_refresh import (
    record_list_refreshed,
    record_list_refused,
)
from data_ingestion_toolbox.quality.sources import SOURCE_EXECUTORS, bls_list_freshness

pytestmark = [pytest.mark.integration, pytest.mark.database]


def _outcome(cursor):
    [outcome] = bls_list_freshness(cursor, {})
    return outcome


def test_an_empty_refresh_record_is_not_applicable(
    postgres_connection: connection,
) -> None:
    """Covers: ETL-140 — before any list sync records itself, nothing is measured."""
    with postgres_connection.cursor() as cursor:
        cursor.execute("DELETE FROM raw_bls.bls_list_refresh")
        assert _outcome(cursor).result == "not_applicable"
    postgres_connection.rollback()
    assert SOURCE_EXECUTORS["DQ-BLS-010"] is bls_list_freshness


def test_a_list_older_than_six_months_warns_and_a_fresh_one_passes(
    postgres_connection: connection,
) -> None:
    """Covers: ETL-140 — stale by last refresh, or by refusal when never refreshed."""
    now = datetime.now(timezone.utc)
    with postgres_connection.cursor() as cursor:
        cursor.execute("DELETE FROM raw_bls.bls_list_refresh")
        record_list_refreshed(cursor, "cu.series", via="download")
        record_list_refreshed(
            cursor, "la.series", via="manual", refreshed_at=now - timedelta(days=30)
        )
        assert _outcome(cursor).result == "pass"

        # A manual download saved seven months ago is stale.
        record_list_refreshed(
            cursor, "ap.series", via="manual", refreshed_at=now - timedelta(days=214)
        )
        # A list refused since before any refresh was recorded counts from
        # the start of the refusal.
        record_list_refused(cursor, "cu.area", RuntimeError("403 Forbidden"))
        cursor.execute(
            "UPDATE raw_bls.bls_list_refresh"
            " SET refused_since = NOW() - INTERVAL '200 days'"
            " WHERE list_name = 'cu.area'"
        )
        outcome = _outcome(cursor)
        assert outcome.result == "warn"
        assert outcome.observed_count == 2
        assert any("ap.series" in entry for entry in outcome.evidence)
        assert any("cu.area" in entry for entry in outcome.evidence)
    postgres_connection.rollback()


def test_a_refusal_keeps_its_start_and_a_refresh_clears_it(
    postgres_connection: connection,
) -> None:
    """Covers: ETL-140 — `refused_since` measures the whole stretch of refusals."""
    with postgres_connection.cursor() as cursor:
        cursor.execute("DELETE FROM raw_bls.bls_list_refresh")
        record_list_refreshed(cursor, "jt.series", via="download")
        record_list_refused(cursor, "jt.series", RuntimeError("403 first"))
        cursor.execute(
            "UPDATE raw_bls.bls_list_refresh SET refused_since = %s"
            " WHERE list_name = 'jt.series'",
            (datetime(2026, 11, 1, tzinfo=timezone.utc),),
        )
        record_list_refused(cursor, "jt.series", RuntimeError("403 again"))
        cursor.execute(
            "SELECT refused_since, last_refusal, last_refreshed_at IS NOT NULL"
            " FROM raw_bls.bls_list_refresh WHERE list_name = 'jt.series'"
        )
        since, refusal, refreshed = cursor.fetchone()
        assert since == datetime(2026, 11, 1, tzinfo=timezone.utc)
        assert "403 again" in refusal and refreshed
        record_list_refreshed(cursor, "jt.series", via="manual")
        cursor.execute(
            "SELECT refused_since, last_refusal, refreshed_via"
            " FROM raw_bls.bls_list_refresh WHERE list_name = 'jt.series'"
        )
        assert cursor.fetchone() == (None, None, "manual")
    postgres_connection.rollback()
