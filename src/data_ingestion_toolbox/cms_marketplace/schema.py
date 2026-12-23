"""Apply the Marketplace premium and enrollment relations the source owns, before the DAG writes to them."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from data_ingestion_toolbox.cms_marketplace.config import CmsMarketplaceConfig
from data_ingestion_toolbox.utility.gold_schema import (
    SOURCE_SCHEMA_COMPONENTS,
    ensure_gold_schema_from_files,
)

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

_PACKAGE = Path(__file__).resolve().parent

#: Silver first, then the views that read it, then the publisher.
DDL_FILES = [
    _PACKAGE / "DDL" / "silver_cms_marketplace.sql",
    _PACKAGE / "gold_cms_marketplace" / "DDL" / "gold_cms_marketplace.sql",
    _PACKAGE / "gold_cms_marketplace" / "DDL" / "publisher.sql",
]

REQUIRED_RELATIONS = (
    "control.cms_marketplace_file",
    "silver_cms_marketplace.county_listing",
    "silver_cms_marketplace.enrollment_place",
    "silver_cms_marketplace.quarantine",
    "silver_cms_marketplace.fact_figure",
    "gold_cms_marketplace.measure_definition",
    "gold_cms_marketplace.observation_revision",
    "gold_cms_marketplace.observation_latest",
    "gold_cms_marketplace.file_latest",
    "gold_cms_marketplace.county_rating_area",
    "gold_cms_marketplace.state_coverage",
    "gold_cms_marketplace.measure_export",
    "gold_cms_marketplace.metric_publisher",
)


def _get_hook() -> PostgresHook:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=CmsMarketplaceConfig().postgres_conn_id)


def ensure_cms_marketplace_schema(hook: PostgresHook | None = None) -> None:
    """Apply the Marketplace premium control, silver, gold and publisher DDL if stale."""
    ensure_gold_schema_from_files(
        ddl_files=list(DDL_FILES),
        component_name=SOURCE_SCHEMA_COMPONENTS["CMS_MARKETPLACE"],
        required_relations=REQUIRED_RELATIONS,
        required_procedures=(),
        hook=hook or _get_hook(),
    )
