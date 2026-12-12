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

    def execute(self, statement: Any) -> None:
        self.log.append(str(statement))

    def fetchone(self) -> tuple[str, datetime]:
        return ("2024", datetime(2026, 12, 1, tzinfo=timezone.utc))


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


def test_each_publisher_is_read_once_per_run():
    """Covers: ETL-141 — a source's publication state is read once per run, not per dataset."""
    log: list[str] = []
    reader = PostgresGoldReader(lambda: _Connection(log))
    states = []
    for _ in range(3):  # three datasets of one source, one transaction each
        reader.begin()
        states.append(reader.publisher_state("gold_census_govfin"))
        reader.end()
    reader.begin()
    reader.publisher_state("gold_bls")
    reader.end()

    reads = [line for line in log if "metric_publisher" in line]
    assert len(reads) == 2
    assert states == [("2024", "2026-12-01T00:00:00+00:00")] * 3
