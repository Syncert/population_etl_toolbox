"""The operator may see only the propagated exception, without a log."""

import os

import pytest

from data_ingestion_toolbox.analytics_export import catalog

pytestmark = pytest.mark.unit


def test_failed_swap_names_kept_wal_and_chains_original_io_error(tmp_path, monkeypatch):
    """Covers: ETL-141. A failed non-permission swap tells us where the log went."""
    dest = tmp_path / "warehouse.duckdb"
    dest.write_bytes(b"old")
    log = tmp_path / "warehouse.duckdb.wal"
    log.write_bytes(b"keep")
    failure = OSError(5, "Input/output error")

    def fail(*_):
        raise failure

    monkeypatch.setattr(os, "replace", fail)
    with pytest.raises(OSError, match="Input/output error") as caught:
        catalog._put_in_place(tmp_path / "new", dest)
    (kept,) = tmp_path.glob("replaced-*.wal")
    assert str(kept) in str(caught.value)
    assert caught.value.__cause__ is failure
    assert dest.read_bytes() == b"old" and kept.read_bytes() == b"keep"
