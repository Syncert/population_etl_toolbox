"""Apply the CDC injury death relations the source owns, before the DAG writes to them."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from data_ingestion_toolbox.cdc_injury_deaths.config import CdcInjuryDeathsConfig
from data_ingestion_toolbox.utility.gold_schema import (
    SOURCE_SCHEMA_COMPONENTS,
    ensure_gold_schema_from_files,
)

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

_PACKAGE = Path(__file__).resolve().parent

#: Silver first, then the views that read it, then the publisher.
DDL_FILES = [
    _PACKAGE / "DDL" / "silver_cdc_injury_deaths.sql",
    _PACKAGE / "gold_cdc_injury_deaths" / "DDL" / "gold_cdc_injury_deaths.sql",
    _PACKAGE / "gold_cdc_injury_deaths" / "DDL" / "publisher.sql",
]

REQUIRED_RELATIONS = (
    "control.cdc_injury_deaths_snapshot",
    "control.cdc_injury_deaths_page",
    "silver_cdc_injury_deaths.figure_place",
    "silver_cdc_injury_deaths.quarantine",
    "silver_cdc_injury_deaths.fact_figure",
    "gold_cdc_injury_deaths.measure_definition",
    "gold_cdc_injury_deaths.observation_revision",
    "gold_cdc_injury_deaths.observation_latest",
    "gold_cdc_injury_deaths.measure_export",
    "gold_cdc_injury_deaths.metric_publisher",
)


def _get_hook() -> PostgresHook:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=CdcInjuryDeathsConfig().postgres_conn_id)


def ensure_cdc_injury_deaths_schema(hook: PostgresHook | None = None) -> None:
    """Apply the CDC injury death control, silver, gold and publisher DDL if stale."""
    ensure_gold_schema_from_files(
        ddl_files=list(DDL_FILES),
        component_name=SOURCE_SCHEMA_COMPONENTS["CDC_INJURY_DEATHS"],
        required_relations=REQUIRED_RELATIONS,
        required_procedures=(),
        hook=hook or _get_hook(),
    )
