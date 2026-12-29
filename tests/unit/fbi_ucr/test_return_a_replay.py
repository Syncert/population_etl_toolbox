"""Covers: ETL-122 — reuse original evidence, no synthetic capture on replay."""

import hashlib
from datetime import UTC, date, datetime
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import pytest

from data_ingestion_toolbox.fbi_ucr.return_a import load

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    "prior", ["fbi-return-a-v1", "fbi-return-a-v3-owners-1", load.PARSER_VERSION]
)
def test_stored_replay_uses_original_id_and_skips_bytes_when_current(
    monkeypatch, prior
):
    """Covers: ETL-122 — stored replay uses original id and skips bytes when current."""
    factory = MagicMock()
    capture = uuid4()
    control = MagicMock()
    monkeypatch.setattr(load, "CaptureControl", Mock(return_value=control))
    monkeypatch.setattr(
        load,
        "_standing_release",
        lambda c: ("2026-08-01", date(2026, 8, 1), "published"),
    )
    payload = b"stored zip"
    checksum = hashlib.sha256(payload).hexdigest()
    year = load._LedgerYear(checksum, prior, datetime(2026, 8, 1, tzinfo=UTC))
    monkeypatch.setattr(load, "_ledger", lambda *a: {2023: year})
    monkeypatch.setattr(load, "_loaded_since_published", lambda *a: False)
    monkeypatch.setattr(load, "_newest_county_added", lambda *a: None)
    cursor = factory.return_value.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (
        capture,
        load.object_key(2023),
        200,
        {},
        "2026-08-01",
        checksum,
        checksum,
    )
    read = Mock(return_value=payload)
    persist = Mock(side_effect=AssertionError("new capture"))
    finish = Mock()
    monkeypatch.setattr(load, "load_captured_payload", read)
    monkeypatch.setattr(load, "persist_response_capture", persist)
    monkeypatch.setattr(load, "_county_reference", lambda *a: [])
    monkeypatch.setattr(load, "unzip_text", lambda payload: "")
    monkeypatch.setattr(
        load, "_load_year", Mock(return_value=load.YearResult(2023, "loaded"))
    )
    monkeypatch.setattr(load, "_record_ledger", finish)
    result = load.load(
        factory, [2023], fetch=load.stored_files(factory), publish_release=False
    )
    assert not result["failed_years"]
    assert result["years"][0]["status"] == (
        "already_loaded" if prior == load.PARSER_VERSION else "loaded"
    )
    persist.assert_not_called()
    control.start_request.assert_not_called()
    if prior == load.PARSER_VERSION:
        read.assert_not_called()
        finish.assert_not_called()
    else:
        read.assert_called_once_with(factory, capture)
        assert finish.call_args.args[3:5] == (capture, checksum)


def test_failed_run_creation_releases_lock(monkeypatch):
    """Covers: ETL-122 — failed run creation releases lock."""
    factory = MagicMock()
    control = MagicMock()
    control.start_run.side_effect = ValueError("run start")
    monkeypatch.setattr(load, "CaptureControl", Mock(return_value=control))
    with pytest.raises(ValueError, match="run start"):
        load.load(factory, [2023], fetch=load.stored_files(factory))
    factory.return_value.close.assert_called_once()
