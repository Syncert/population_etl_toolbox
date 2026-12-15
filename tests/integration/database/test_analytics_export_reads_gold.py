"""The analytics export against a real warehouse, as the gold-only role.

Covers: ETL-141 -- gold reaches Parquet exactly, an unchanged dataset writes
        no file, and the export's login cannot read or write outside gold
        (ADR-0016).
"""

from __future__ import annotations

import pathlib
from collections.abc import Callable
from decimal import Decimal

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
from data_ingestion_toolbox.analytics_export.registry import (
    PERIOD_YEAR,
    Dataset,
    dataset,
)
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


FIGURES = "gold_glossary.zz_export_numeric_fixture"


def test_unsized_and_float_derived_numerics_reach_parquet_exactly(
    gold_only_factory, postgres_connection_factory, tmp_path
):
    """Covers: ETL-141 — unsized and float derived numerics reach parquet exactly."""
    owner = postgres_connection_factory()
    owner.autocommit = True
    try:
        with owner.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {FIGURES}")
            # `numeric` with no precision is how gold declares its figures.
            cursor.execute(
                f"CREATE TABLE {FIGURES} (year integer, state_fips text, "
                "geo_id text, value numeric, margin numeric(12,3), "
                "pct numeric, big numeric)"
            )
            cursor.execute(
                f"INSERT INTO {FIGURES} VALUES "
                "(2023, '01', 'a', 12.5, 1.250, "
                "(7::float8 / 3::float8)::numeric, 54397237577.34), "
                "(2023, '01', 'b', 301.2345581054688, NULL, "
                "(1::float8 / 30000::float8)::numeric, 1), "
                "(2022, NULL, 'us', NULL, 0.001, NULL, 12345678901234567890.5)"
            )
            cursor.execute(f"GRANT SELECT ON {FIGURES} TO {SERVING_ROLE}")
            cursor.execute(
                f"SELECT geo_id, state_fips, value, margin, pct::float8, big "
                f"FROM {FIGURES} ORDER BY geo_id"
            )
            expected = cursor.fetchall()

        entry = Dataset(
            source="fixture",
            name="figures",
            relation=FIGURES,
            publisher_schema=None,
            partition_by=("year", "state_fips"),
            sort_by=("geo_id",),
            doubles=("pct",),
        )
        reader = PostgresGoldReader(gold_only_factory)
        # A pilot on one year measures only that year's values.
        export_datasets(reader, tmp_path, [entry], only={"year": "2023"})
        pilot = dict(read_current_manifest(tmp_path).datasets[entry.key].columns)
        assert pilot["value"] == "DECIMAL(18,13)"
        assert pilot["margin"] == "DECIMAL(12,3)"
        assert pilot["pct"] == "DOUBLE"
        assert pilot["big"] == "DECIMAL(18,2)"

        # The whole dataset needs a wider column; nothing is rounded to fit.
        export_datasets(reader, tmp_path, [entry])
        state = read_current_manifest(tmp_path).datasets[entry.key]
        assert dict(state.columns)["big"] == "DECIMAL(38,2)"
        assert state.complete and state.rows == 3
        assert export_datasets(reader, tmp_path, [entry], full=True).files_written == 0

        catalog = duckdb.connect(str(build_catalog(tmp_path)), read_only=True)
        try:
            catalog.execute(f"SET file_search_path = '{tmp_path.as_posix()}'")
            exported = catalog.execute(
                "SELECT geo_id, state_fips, value, margin, pct, big "
                "FROM fixture.figures ORDER BY geo_id"
            ).fetchall()
        finally:
            catalog.close()
        assert exported == expected
    finally:
        with owner.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {FIGURES}")
        owner.close()


SERIES = "gold_glossary.zz_export_series_fixture"


def test_a_new_period_rewrites_only_its_year(
    gold_only_factory, postgres_connection_factory, tmp_path
):
    """Covers: ETL-141 — a new period rewrites only its year's file."""
    owner = postgres_connection_factory()
    owner.autocommit = True
    try:
        with owner.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {SERIES}")
            cursor.execute(
                f"CREATE TABLE {SERIES} (program_code text, geo_id text, "
                "observation_date date, value numeric)"
            )
            cursor.execute(
                f"INSERT INTO {SERIES} SELECT program, 'g', month::date, 1.5 "
                "FROM unnest(ARRAY['la', 'cu']) AS program, "
                "generate_series('2023-01-01'::date, '2025-12-01', '1 month') AS month"
            )
            cursor.execute(f"GRANT SELECT ON {SERIES} TO {SERVING_ROLE}")

        entry = Dataset(
            source="fixture",
            name="series",
            relation=SERIES,
            publisher_schema=None,
            partition_by=("program_code", PERIOD_YEAR),
            sort_by=("geo_id", "observation_date"),
            year_of="observation_date",
        )
        reader = PostgresGoldReader(gold_only_factory)
        assert export_datasets(reader, tmp_path, [entry]).files_written == 6

        # A new month of one program touches that program's newest year.
        with owner.cursor() as cursor:
            cursor.execute(f"INSERT INTO {SERIES} VALUES ('la', 'g', '2026-01-01', 2)")
        assert export_datasets(reader, tmp_path, [entry]).files_written == 1

        # A revision reaching back rewrites the year it reached, not the rest.
        with owner.cursor() as cursor:
            cursor.execute(
                f"UPDATE {SERIES} SET value = 9 "
                "WHERE program_code = 'cu' AND observation_date = '2024-11-01'"
            )
        assert export_datasets(reader, tmp_path, [entry]).files_written == 1

        state = read_current_manifest(tmp_path).datasets[entry.key]
        assert dict(state.columns)[PERIOD_YEAR] == "INTEGER"
        assert sorted(
            (item.keys["program_code"], item.keys[PERIOD_YEAR]) for item in state.files
        ) == [("cu", 2023), ("cu", 2024), ("cu", 2025)] + [
            ("la", year) for year in (2023, 2024, 2025, 2026)
        ]
        catalog = duckdb.connect(str(build_catalog(tmp_path)), read_only=True)
        try:
            catalog.execute(f"SET file_search_path = '{tmp_path.as_posix()}'")
            assert catalog.execute(
                "SELECT count(*), sum(value) FROM fixture.series "
                "WHERE program_code = 'cu' AND period_year = 2024"
            ).fetchone() == (12, Decimal("25.5"))
        finally:
            catalog.close()
    finally:
        with owner.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {SERIES}")
        owner.close()


def test_every_registered_dataset_exports_from_the_warehouse_schema(
    gold_only_factory, tmp_path
):
    """Covers: ETL-141 — every registered dataset exports from the warehouse schema."""
    from data_ingestion_toolbox.analytics_export.registry import DATASETS

    # The disposable warehouse holds the real gold schema and few rows, so
    # this proves every entry's relation, columns, partition listing and
    # types work through the gold-only login, not the row counts.
    reader = PostgresGoldReader(gold_only_factory)
    failures = []
    for entry in DATASETS:
        try:
            export_datasets(reader, tmp_path, [entry])
        except Exception as error:  # noqa: BLE001 - collect every failure
            failures.append(f"{entry.key}: {type(error).__name__}: {error}")
    assert failures == []
    state = read_current_manifest(tmp_path)
    assert set(state.datasets) == {entry.key for entry in DATASETS}
