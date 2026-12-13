"""The analyst's guide stays true to the export (plan slice 3).

The dataset reference is generated from the registry and the schema
snapshot, and every example query in the guide runs against empty tables
with each dataset's real columns, so a renamed column fails here first.

Covers: ETL-141
"""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path

import duckdb
import pytest

from data_ingestion_toolbox.analytics_export.guide import (
    FRESHNESS_DDL,
    METRIC_DEFINITIONS_DDL,
    REFERENCE_PATH,
    exported_columns,
    metric_definition_rows,
    read_gold_columns,
    render_reference,
)
from data_ingestion_toolbox.analytics_export.registry import DATASETS
from data_ingestion_toolbox.semantics.definitions import REGISTRY_PATH

pytestmark = pytest.mark.unit

GUIDE = (
    Path(__file__).resolve().parents[3]
    / "docs/user-guides/ANALYSING_THE_WAREHOUSE_WITH_DUCKDB.md"
)
GETTING_STARTED = GUIDE.with_name("GETTING_STARTED_WITH_DUCKDB_AND_PARQUET.md")
GOLD = read_gold_columns()


def _blocks(language: str) -> list[str]:
    """The fenced blocks of one language in the analyst guide and its setup companion."""
    found: list[str] = []
    for path in (GUIDE, GETTING_STARTED):
        text = path.read_text(encoding="utf-8")
        found += re.findall(rf"```{language}\n(.*?)```", text, flags=re.DOTALL)
    return found


def _queries() -> list[str]:
    return _blocks("sql")


def _empty_catalog() -> duckdb.DuckDBPyConnection:
    """Every dataset as an empty table with its exported columns and types."""
    connection = duckdb.connect()
    connection.execute("CREATE SCHEMA meta")
    connection.execute(FRESHNESS_DDL)
    connection.execute(METRIC_DEFINITIONS_DDL)
    for entry in DATASETS:
        connection.execute(f'CREATE SCHEMA IF NOT EXISTS "{entry.source}"')
        columns = ", ".join(
            f'"{name}" {"DECIMAL(38,6)" if kind == "DECIMAL" else kind}'
            for name, kind in exported_columns(entry, GOLD)
        )
        connection.execute(f'CREATE TABLE "{entry.source}"."{entry.name}" ({columns})')
    return connection


def test_the_dataset_reference_matches_the_registry():
    """Covers: ETL-141 — the committed dataset reference matches the registry; run `python -m scripts.analytics_guide`."""
    assert REFERENCE_PATH.read_text(encoding="utf-8") == render_reference(
        DATASETS, GOLD
    )


def test_the_reference_names_every_dataset_and_leaves_out_excluded_columns():
    """Covers: ETL-141 — the reference names every dataset and leaves out excluded columns."""
    text = render_reference(DATASETS, GOLD)
    for entry in DATASETS:
        assert f"### `{entry.key}`" in text
        names = [name for name, _ in exported_columns(entry, GOLD)]
        assert names, f"{entry.key} has no columns"
        assert not set(names) & set(entry.exclude_columns)


def test_every_example_query_in_the_guide_runs_against_the_real_columns():
    """Covers: ETL-141 — every example query in the guides runs against the real columns and every Python example parses."""
    queries = _queries()
    assert len(queries) >= 6
    connection = _empty_catalog()
    try:
        for query in queries:
            connection.execute(query).fetchall()
    finally:
        connection.close()
    python_blocks = _blocks("python")
    assert len(python_blocks) >= 6
    for block in python_blocks:
        ast.parse(block)


def test_the_metric_codes_the_guide_uses_have_definitions():
    """Covers: ETL-141 — the metric codes the guide uses have definitions."""
    codes = {row[0] for row in metric_definition_rows()}
    used = set(re.findall(r"'(CENSUS_ACS:[a-z0-9]+:[A-Z0-9_]+)'", "".join(_queries())))
    assert used and used <= codes


def test_metric_definitions_hold_one_row_per_code_with_its_review_status():
    """Covers: ETL-141 — metric definitions hold one row per code with its review status."""
    rows = metric_definition_rows()
    document = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
    expected = {code for entry in document["entries"] for code in entry["metric_codes"]}
    assert [row[0] for row in rows] == sorted(expected)
    statuses = {entry["metric_id"]: entry["status"] for entry in document["entries"]}
    assert all(row[8] == statuses[row[1]] for row in rows)
