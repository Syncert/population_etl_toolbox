"""Apply the ATUS relations the source owns, before the DAG writes to them."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from data_ingestion_toolbox.bls_atus.config import BlsAtusConfig
from data_ingestion_toolbox.utility.gold_schema import (
    SOURCE_SCHEMA_COMPONENTS,
    ensure_gold_schema_from_files,
)

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

_PACKAGE = Path(__file__).resolve().parent

#: Silver first, then the views that read it, then the publisher.
DDL_FILES = [
    _PACKAGE / "DDL" / "silver_bls_atus.sql",
    _PACKAGE / "gold_bls_atus" / "DDL" / "gold_bls_atus.sql",
    _PACKAGE / "gold_bls_atus" / "DDL" / "publisher.sql",
]

REQUIRED_RELATIONS = (
    "control.bls_atus_request",
    "silver_bls_atus.series_catalog",
    "silver_bls_atus.quarantine",
    "silver_bls_atus.fact_figure",
    "gold_bls_atus.series_definition",
    "gold_bls_atus.observation_revision",
    "gold_bls_atus.observation_latest",
    "gold_bls_atus.measure_export",
    "gold_bls_atus.metric_publisher",
)


def _get_hook() -> PostgresHook:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=BlsAtusConfig().postgres_conn_id)


def ensure_bls_atus_schema(hook: PostgresHook | None = None) -> None:
    """Apply the ATUS control, silver, gold and publisher DDL if stale."""
    ensure_gold_schema_from_files(
        ddl_files=list(DDL_FILES),
        component_name=SOURCE_SCHEMA_COMPONENTS["BLS_ATUS"],
        required_relations=REQUIRED_RELATIONS,
        required_procedures=(),
        hook=hook or _get_hook(),
    )
