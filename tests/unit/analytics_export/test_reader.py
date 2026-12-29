"""The gold reader's own bookkeeping, without a database."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Self

import pytest

from data_ingestion_toolbox.analytics_export.reader import PostgresGoldReader

pytestmark = pytest.mark.unit


class _Cursor:
    def __init__(self, log: list[str]) -> None:
        self.log = log

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, statement: Any, parameters: Any = None) -> None:
        self.log.append(f"{statement} {parameters or ''}")

    def fetchone(self) -> tuple[str, datetime]:
        return ("2023", datetime(2026, 11, 1, tzinfo=timezone.utc))

    def fetchall(self) -> list[tuple[str, str, datetime]]:
        return [
            ("gold_census_govfin", "2024", datetime(2026, 12, 1, tzinfo=timezone.utc))
        ]


class _Connection:
    def __init__(self, log: list[str]) -> None:
        self.log = log

    def set_session(self, **_: Any) -> None:
        return None

    def cursor(self) -> _Cursor:
        return _Cursor(self.log)

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        return None


def test_publication_states_come_from_one_catalog_read():
    """Covers: ETL-141 — one catalog query answers every source; a source not yet in it reads its own view, once."""
    log: list[str] = []
    reader = PostgresGoldReader(lambda: _Connection(log))
    states = []
    for _ in range(3):  # three datasets of one source, one transaction each
        reader.begin()
        states.append(reader.publisher_state("gold_census_govfin"))
        reader.end()
    for _ in range(2):  # a source the harvest has not copied yet
        reader.begin()
        fallback = reader.publisher_state("gold_bls")
        reader.end()

    catalog_reads = [line for line in log if "dim_metric_catalog" in line]
    view_reads = [line for line in log if "metric_publisher" in line]
    assert len(catalog_reads) == 1
    assert len(view_reads) == 1 and "gold_bls" in view_reads[0]
    assert states == [("2024", "2026-12-01T00:00:00+00:00")] * 3
    assert fallback == ("2023", "2026-11-01T00:00:00+00:00")


def test_every_transaction_carries_the_statement_timeout():
    """Covers: ETL-141 — a slow view is cancelled by Postgres instead of holding the run."""
    log: list[str] = []
    PostgresGoldReader(lambda: _Connection(log), statement_timeout_ms=1234).begin()
    assert any("statement_timeout" in line and "1234" in line for line in log)
    log.clear()
    PostgresGoldReader(lambda: _Connection(log)).begin()
    assert any("statement_timeout" in line and "900000" in line for line in log)


def test_every_transaction_reads_without_parallel_workers():
    """Covers: ETL-141 — export reads use serial plans, so no hash table lands in the database container's small /dev/shm."""
    log: list[str] = []
    PostgresGoldReader(lambda: _Connection(log)).begin()
    assert any("max_parallel_workers_per_gather = 0" in line for line in log)
