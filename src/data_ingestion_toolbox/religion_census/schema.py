"""Apply the religion census relations the source owns, before the DAG writes to them."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from data_ingestion_toolbox.religion_census.config import ReligionCensusConfig
from data_ingestion_toolbox.utility.gold_schema import (
    SOURCE_SCHEMA_COMPONENTS,
    ensure_gold_schema_from_files,
)

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

_PACKAGE = Path(__file__).resolve().parent

#: Silver first, then the views that read it, then the publisher.
DDL_FILES = [
    _PACKAGE / "DDL" / "silver_religion_census.sql",
    _PACKAGE / "gold_religion_census" / "DDL" / "gold_religion_census.sql",
    _PACKAGE / "gold_religion_census" / "DDL" / "publisher.sql",
]

REQUIRED_RELATIONS = (
    "control.religion_census_release",
    "control.religion_census_file",
    "silver_religion_census.dim_measure",
    "silver_religion_census.study",
    "silver_religion_census.study_group",
    "silver_religion_census.area",
    "silver_religion_census.quarantine",
    "silver_religion_census.figure",
    "gold_religion_census.observation_revision",
    "gold_religion_census.observation_latest",
    "gold_religion_census.study_coverage",
    "gold_religion_census.measure_export",
    "gold_religion_census.metric_publisher",
)


def _get_hook() -> PostgresHook:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=ReligionCensusConfig().postgres_conn_id)


def ensure_religion_census_schema(hook: PostgresHook | None = None) -> None:
    """Apply the religion census control, silver, gold and publisher DDL if stale."""
    ensure_gold_schema_from_files(
        ddl_files=list(DDL_FILES),
        component_name=SOURCE_SCHEMA_COMPONENTS["RELIGION_CENSUS"],
        required_relations=REQUIRED_RELATIONS,
        required_procedures=(),
        hook=hook or _get_hook(),
    )
