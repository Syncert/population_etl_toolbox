"""Apply the household debt relations the source owns, before the DAG writes to them."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from data_ingestion_toolbox.nyfed_hhdc.config import NyfedHhdcConfig
from data_ingestion_toolbox.utility.gold_schema import (
    SOURCE_SCHEMA_COMPONENTS,
    ensure_gold_schema_from_files,
)

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

_PACKAGE = Path(__file__).resolve().parent

#: Silver first, then the views that read it, then the publisher.
DDL_FILES = [
    _PACKAGE / "DDL" / "silver_nyfed_hhdc.sql",
    _PACKAGE / "gold_nyfed_hhdc" / "DDL" / "gold_nyfed_hhdc.sql",
    _PACKAGE / "gold_nyfed_hhdc" / "DDL" / "publisher.sql",
]

REQUIRED_RELATIONS = (
    "control.nyfed_hhdc_file",
    "silver_nyfed_hhdc.figure_place",
    "silver_nyfed_hhdc.quarantine",
    "silver_nyfed_hhdc.fact_figure",
    "gold_nyfed_hhdc.measure_definition",
    "gold_nyfed_hhdc.observation_revision",
    "gold_nyfed_hhdc.observation_latest",
    "gold_nyfed_hhdc.measure_export",
    "gold_nyfed_hhdc.metric_publisher",
)


def _get_hook() -> PostgresHook:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=NyfedHhdcConfig().postgres_conn_id)


def ensure_nyfed_hhdc_schema(hook: PostgresHook | None = None) -> None:
    """Apply the household debt control, silver, gold and publisher DDL if stale."""
    ensure_gold_schema_from_files(
        ddl_files=list(DDL_FILES),
        component_name=SOURCE_SCHEMA_COMPONENTS["NYFED_HHDC"],
        required_relations=REQUIRED_RELATIONS,
        required_procedures=(),
        hook=hook or _get_hook(),
    )
