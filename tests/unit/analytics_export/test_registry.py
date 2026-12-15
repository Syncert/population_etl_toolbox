"""Every gold relation is either exported or excluded with a reason, and each
registry entry names columns its relation has (ADR-0016 rule 2).

Checked against the committed warehouse schema snapshot, so a new gold view
fails here until someone decides whether it is exported.

Covers: ETL-141
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from data_ingestion_toolbox.analytics_export.registry import (
    DATASETS,
    EXCLUDED,
    PERIOD_YEAR,
    exclusion_reason,
)

pytestmark = pytest.mark.unit

SNAPSHOT = (
    Path(__file__).resolve().parents[3] / "tests/sql/warehouse_schema_snapshot.txt"
)


def _gold_relations() -> dict[str, list[str]]:
    relations: dict[str, list[str]] = {}
    current: str | None = None
    for line in SNAPSHOT.read_text(encoding="utf-8").splitlines():
        header = re.match(r"^[vrpm] (gold\S*)$", line)
        if header:
            current = header.group(1)
            relations[current] = []
            continue
        if not line.startswith(" "):
            current = None
            continue
        column = re.match(r"^    column (\S+) ", line)
        if current and column:
            relations[current].append(column.group(1))
    return relations


GOLD = _gold_relations()


def test_every_gold_relation_is_exported_or_excluded_with_a_reason():
    """Covers: ETL-141 — every gold relation is exported or excluded with a reason."""
    exported = {entry.relation for entry in DATASETS}
    undecided = sorted(
        name for name in GOLD if name not in exported and not exclusion_reason(name)
    )
    assert undecided == [], "add a registry entry or an exclusion for these"
    both = sorted(name for name in exported if exclusion_reason(name))
    assert both == [], "a relation is either exported or excluded, not both"


def test_every_entry_reads_a_relation_and_columns_that_exist():
    """Covers: ETL-141 — every entry reads a relation and columns that exist."""
    problems = []
    for entry in DATASETS:
        columns = GOLD.get(entry.relation)
        if columns is None:
            problems.append(f"{entry.key}: {entry.relation} is not in gold")
            continue
        named = {
            # `period_year` is computed from `year_of`, which must exist.
            *(name for name in entry.partition_by if name != PERIOD_YEAR),
            *([entry.year_of] if entry.year_of else []),
            *entry.sort_by,
            *entry.exclude_columns,
            *entry.decimals,
            *entry.doubles,
            *([entry.period_column] if entry.period_column else []),
        }
        problems += [
            f"{entry.key}: {entry.relation} has no column {name}"
            for name in sorted(named - set(columns))
        ]
        if entry.year_of and PERIOD_YEAR in columns:
            problems.append(f"{entry.key}: {entry.relation} already has {PERIOD_YEAR}")
        if entry.publisher_schema:
            publisher = f"{entry.publisher_schema}.metric_publisher"
            if publisher not in GOLD:
                problems.append(f"{entry.key}: {publisher} does not exist")
    assert problems == []


def test_every_written_exclusion_names_a_relation_that_exists():
    """Covers: ETL-141 — every written exclusion names a relation that exists."""
    assert sorted(name for name in EXCLUDED if name not in GOLD) == []


def test_every_religion_relation_with_a_study_year_carries_the_held_lock():
    """Covers: ETL-141 — every religion relation with a study year carries the held lock."""
    for entry in DATASETS:
        if entry.source == "religion_census" and "study_year" in GOLD[entry.relation]:
            assert entry.must_be_empty == "study_year >= 2000", entry.key


def test_the_registry_covers_every_source_that_publishes():
    """Covers: ETL-141 — the registry covers every source that publishes."""
    publishing = {
        name.partition(".")[0] for name in GOLD if name.endswith(".metric_publisher")
    }
    covered = {entry.publisher_schema for entry in DATASETS}
    assert sorted(publishing - covered) == []


def test_every_publisher_names_its_own_schema_in_its_lineage():
    """Covers: ETL-141 — the catalog's lineage schema identifies each source's publisher."""
    bodies: dict[str, str] = {}
    current = None
    for line in SNAPSHOT.read_text(encoding="utf-8").splitlines():
        header = re.match(r"^\w (\S+)$", line)
        if header:
            current = header.group(1)
            bodies[current] = ""
        elif current and line.strip().startswith("body "):
            bodies[current] += line.strip()[5:] + " "
    problems = []
    for schema in sorted({e.publisher_schema for e in DATASETS if e.publisher_schema}):
        named = set(
            re.findall(
                r"'schema'(?:::text)?, '([a-z_0-9]+)'",
                bodies.get(f"{schema}.metric_publisher", ""),
            )
        )
        if named != {schema}:
            problems.append(f"{schema}.metric_publisher lineage names {sorted(named)}")
    assert problems == []
