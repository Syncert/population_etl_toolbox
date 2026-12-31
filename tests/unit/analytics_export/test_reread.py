"""Exercise the event SQL locally and the harvest guard with fixed facts."""

from datetime import timedelta
from unittest.mock import Mock

import duckdb
import pytest

from data_ingestion_toolbox.glossary import harvest
from tests.unit.shared.test_glossary_harvest_guard import (
    PUBLICATION,
    _documents,
    _harvest,
    _row,
    _upserted,
)

pytestmark = pytest.mark.unit


def test_same_watermark_only_requeues_for_newer_time_or_force():
    """Covers: ARC-004, DAG-025. Execute the upsert against an isolated event table."""
    with duckdb.connect() as db:
        db.execute("create schema control")
        db.execute("""
            create table control.publisher_ready_event(
                event_id uuid, source_code varchar, publisher_contract_version varchar,
                source_watermark varchar, source_run_id uuid, publication_time timestamptz,
                status varchar default 'pending', available_at timestamptz,
                claimed_at timestamptz, processed_at timestamptz, last_error varchar,
                unique(source_code, publisher_contract_version, source_watermark))
        """)
        connection = Mock()
        cursor = connection.cursor.return_value
        cursor.__enter__ = Mock(return_value=cursor)
        cursor.__exit__ = Mock(return_value=False)
        cursor.execute.side_effect = lambda sql, params: db.execute(
            sql.replace("%s", "?"), params
        )

        def emit(when, requeue=False):
            harvest.emit_publisher_ready(
                lambda: connection,
                source_code="BLS",
                publisher_contract_version="1",
                source_watermark="same",
                publication_time=when,
                requeue=requeue,
            )
            return db.execute(
                "select status, publication_time from control.publisher_ready_event"
            ).fetchall()

        later = PUBLICATION + timedelta(hours=1)
        assert emit(PUBLICATION) == [("pending", PUBLICATION)]
        db.execute("update control.publisher_ready_event set status='processed'")
        assert emit(PUBLICATION) == [("processed", PUBLICATION)]
        assert emit(later) == [("pending", later)]
        db.execute("update control.publisher_ready_event set status='processed'")
        assert emit(PUBLICATION) == [("processed", later)]
        assert emit(PUBLICATION, requeue=True) == [("pending", later)]


def test_new_time_writes_even_when_fingerprint_matches():
    """Covers: ARC-004, DAG-025. The publication metadata reaches the glossary."""
    digest = harvest.content_fingerprint(_documents(_row()))
    row = _row(publication_time=PUBLICATION + timedelta(days=1))
    assert harvest.content_fingerprint(_documents(row)) == digest
    written, connection = _harvest([row], (PUBLICATION, digest))
    assert written == 1 and _upserted(connection) and connection.committed


def test_processed_count_drives_the_signal_with_the_new_publication(tmp_path):
    """Covers: ARC-004, DAG-025. A new time reaches the outlet even with identical facts."""
    import json
    from unittest.mock import MagicMock

    from data_ingestion_toolbox.analytics_export.publication import (
        publish_after_harvest,
    )
    from tests.unit.shared.test_glossary_harvest_guard import GuardConnection

    later = PUBLICATION + timedelta(days=1)
    digest = harvest.content_fingerprint(_documents(_row()))
    publisher = GuardConnection([_row(publication_time=later)], (PUBLICATION, digest))
    claim, lookup, event, glossary = (MagicMock() for _ in range(4))
    claim.cursor.return_value.__enter__.return_value.fetchall.return_value = [
        ("id", "BLS", later)
    ]
    lookup.cursor.return_value.__enter__.return_value.fetchone.return_value = (
        "gold_bls",
        "metric_publisher",
    )
    glossary.cursor.return_value.__enter__.return_value.fetchall.return_value = [
        ("gold_bls", "same", later)
    ]
    factory = Mock(side_effect=[claim, lookup, event, publisher, glossary])
    count = harvest.process_pending_events(factory)
    assert count == 1 and publisher.committed and _upserted(publisher)
    event.commit.assert_called_once()
    assert publish_after_harvest(
        count, factory, {"ANALYTICS_EXPORT_ROOT": str(tmp_path)}
    )
    doc = json.loads((tmp_path / "published.json").read_text())
    assert doc["publishers"]["gold_bls"]["publication_time"] == later.isoformat()
