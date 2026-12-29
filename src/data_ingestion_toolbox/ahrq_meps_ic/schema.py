"""Apply the MEPS employer premium relations the source owns, before the DAG writes to them."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from data_ingestion_toolbox.ahrq_meps_ic.config import AhrqMepsIcConfig
from data_ingestion_toolbox.utility.gold_schema import (
    SOURCE_SCHEMA_COMPONENTS,
    ensure_gold_schema_from_files,
)

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

_PACKAGE = Path(__file__).resolve().parent

#: Silver first, then the views that read it, then the publisher.
DDL_FILES = [
    _PACKAGE / "DDL" / "silver_ahrq_meps_ic.sql",
    _PACKAGE / "gold_ahrq_meps_ic" / "DDL" / "gold_ahrq_meps_ic.sql",
    _PACKAGE / "gold_ahrq_meps_ic" / "DDL" / "publisher.sql",
]

REQUIRED_RELATIONS = (
    "control.ahrq_meps_ic_file",
    "silver_ahrq_meps_ic.figure_place",
    "silver_ahrq_meps_ic.quarantine",
    "silver_ahrq_meps_ic.fact_figure",
    "gold_ahrq_meps_ic.measure_definition",
    "gold_ahrq_meps_ic.observation_revision",
    "gold_ahrq_meps_ic.observation_latest",
    "gold_ahrq_meps_ic.measure_export",
    "gold_ahrq_meps_ic.metric_publisher",
)


def _get_hook() -> PostgresHook:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=AhrqMepsIcConfig().postgres_conn_id)


def ensure_ahrq_meps_ic_schema(hook: PostgresHook | None = None) -> None:
    """Apply the MEPS employer premium control, silver, gold and publisher DDL if stale."""
    ensure_gold_schema_from_files(
        ddl_files=list(DDL_FILES),
        component_name=SOURCE_SCHEMA_COMPONENTS["AHRQ_MEPS_IC"],
        required_relations=REQUIRED_RELATIONS,
        required_procedures=(),
        hook=hook or _get_hook(),
    )
