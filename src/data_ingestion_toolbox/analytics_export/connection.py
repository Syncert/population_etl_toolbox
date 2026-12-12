"""The gold-only login the export reads through (ADR-0016 rule 6)."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from data_ingestion_toolbox.analytics_export.export import AnalyticsExportError


def _setting(values: Mapping[str, str], key: str, default: str = "") -> str:
    return str(values.get(key) or default).strip()


def gold_only_connection_factory(values: Mapping[str, str]) -> Callable[[], Any]:
    """Connects as `ANALYTICS_EXPORT_DB_USER`, or the serving login
    `ANALYTICS_API_DB_USER`; never as the warehouse owner. Refuses when
    neither is set rather than falling back to a login that can write."""
    user = _setting(values, "ANALYTICS_EXPORT_DB_USER") or _setting(
        values, "ANALYTICS_API_DB_USER"
    )
    password = _setting(values, "ANALYTICS_EXPORT_DB_PASSWORD") or _setting(
        values, "ANALYTICS_API_DB_PASSWORD"
    )
    if not user:
        raise AnalyticsExportError(
            "Set ANALYTICS_EXPORT_DB_USER or ANALYTICS_API_DB_USER: the export "
            "reads through a gold-only login, not the warehouse owner."
        )
    host = _setting(values, "ANALYTICS_DB_HOST", "localhost")
    port = int(_setting(values, "ANALYTICS_DB_PORT", "5432"))
    name = _setting(values, "ANALYTICS_DB_NAME", "population_etl")

    def connect() -> Any:
        import psycopg2

        return psycopg2.connect(
            host=host, port=port, user=user, password=password, dbname=name
        )

    return connect
