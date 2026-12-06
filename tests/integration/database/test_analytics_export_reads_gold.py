"""The analytics export against a real warehouse, as the gold-only role.

Covers: ETL-141 -- gold reaches Parquet exactly, an unchanged dataset writes
        no file, and the export's login cannot read or write outside gold
        (ADR-0016).
"""

from __future__ import annotations

import pathlib
from collections.abc import Callable

import duckdb
import psycopg2
import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.analytics_export import (
    build_catalog,
    export_datasets,
    read_current_manifest,
)
from data_ingestion_toolbox.analytics_export.reader import PostgresGoldReader
from data_ingestion_toolbox.analytics_export.registry import dataset
from tests.support.postgres import PostgresTestConfig

pytestmark = [pytest.mark.integration, pytest.mark.database]

REPOSITORY_ROOT = pathlib.Path(__file__).resolve().parents[3]
BOOTSTRAP_SQL = REPOSITORY_ROOT / "sql/bootstrap/001_api_readonly.sql"
SERVING_ROLE = "api_reader"


@pytest.fixture
def gold_only_factory(
    postgres_connection_factory: Callable[[], connection],
    postgres_test_config: PostgresTestConfig,
) -> Callable[[], connection]:
    owner = postgres_connection_factory()
    owner.autocommit = True
    try:
        with owner.cursor() as cursor:
            cursor.execute(BOOTSTRAP_SQL.read_text(encoding="utf-8"))
            cursor.execute(f"ALTER ROLE {SERVING_ROLE} LOGIN PASSWORD 'api_reader'")
    finally:
        owner.close()

    def connect() -> connection:
        return psycopg2.connect(
            host=postgres_test_config.host,
            port=postgres_test_config.port,
            user=SERVING_ROLE,
            password="api_reader",
            dbname=postgres_test_config.database,
            connect_timeout=5,
        )

    return connect


def test_gold_reaches_parquet_exactly_and_a_second_run_writes_nothing(
    gold_only_factory, postgres_connection, tmp_path
):
    """Covers: ETL-141 — gold reaches parquet exactly and a second run writes nothing."""
    entry = dataset("glossary.source_system")
    with postgres_connection.cursor() as cursor:
        cursor.execute(
            "SELECT source_system_sk, source_code, source_name, source_type, "
            "reference_url FROM gold_glossary.dim_source_system ORDER BY source_code"
        )
        expected = cursor.fetchall()
    assert expected, "the bootstrap seeds the source systems"

    reader = PostgresGoldReader(gold_only_factory)
    first = export_datasets(reader, tmp_path, [entry])
    assert first.outcomes[0].status == "changed"
    assert first.outcomes[0].rows == len(expected)

    catalog = duckdb.connect(str(build_catalog(tmp_path)), read_only=True)
    try:
        catalog.execute(f"SET file_search_path = '{tmp_path.as_posix()}'")
        exported = catalog.execute(
            "SELECT source_system_sk, source_code, source_name, source_type, "
            "reference_url FROM glossary.source_system ORDER BY source_code"
        ).fetchall()
    finally:
        catalog.close()
    assert exported == expected

    files = sorted((tmp_path / "data").rglob("*.parquet"))
    stamps = [path.stat().st_mtime_ns for path in files]
    second = export_datasets(reader, tmp_path, [entry])
    assert second.outcomes[0].status == "unchanged"
    assert second.files_written == 0
    assert sorted((tmp_path / "data").rglob("*.parquet")) == files
    assert [path.stat().st_mtime_ns for path in files] == stamps
    assert read_current_manifest(tmp_path).datasets[entry.key].rows == len(expected)


def test_the_export_login_cannot_leave_gold_or_write(gold_only_factory):
    """Covers: ETL-141 — the export login cannot leave gold or write."""
    reader = PostgresGoldReader(gold_only_factory)
    reader.begin()
    try:
        with (
            reader._connection.cursor() as cursor,
            pytest.raises(psycopg2.errors.InsufficientPrivilege),
        ):
            cursor.execute("SELECT 1 FROM control.ingestion_run LIMIT 1")
    finally:
        reader.end()

    reader.begin()
    try:
        with reader._connection.cursor() as cursor, pytest.raises(psycopg2.Error):
            cursor.execute(
                "UPDATE gold_glossary.dim_source_system SET source_name = source_name"
            )
    finally:
        reader.end()
