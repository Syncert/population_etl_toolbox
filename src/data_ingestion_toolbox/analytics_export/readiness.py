"""Read three independent shutdown conditions. Never trigger a run."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep

import duckdb
import psycopg2

from data_ingestion_toolbox.analytics_export.target import ExportTargetError
from data_ingestion_toolbox.normalization import sanitize_error_message
from data_ingestion_toolbox.utility.db_connection import WAREHOUSE_DATABASE_VARIABLE

from data_ingestion_toolbox.analytics_export.status import status_report

#: The second column names what failed, so a timeout says what to look at.
_EVENTS = """
SELECT EXISTS (
    SELECT 1 FROM control.publisher_ready_event
    WHERE status IN ('pending', 'processing', 'failed')
), (
    SELECT string_agg(
        source_code || ' (' || left(coalesce(last_error, 'no error text'), 200) || ')',
        '; ' ORDER BY source_code
    )
    FROM control.publisher_ready_event WHERE status = 'failed'
)
"""
_RUNS = """
SELECT EXISTS (
    SELECT 1 FROM dag_run
    WHERE dag_id IN ('analytics_export', 'analytics_export_full', 'glossary_harvest')
      AND state IN ('queued', 'running')
)
"""


def _busy(environment: Mapping[str, str], prefix: str, query: str) -> tuple[bool, str]:
    """Use the existing dictionary and metadata logins, never the export reader.

    Whether the query's first column is true, and what its second names."""

    def setting(key: str, default: str = "") -> str:
        name = (
            WAREHOUSE_DATABASE_VARIABLE
            if prefix == "PUBLIC_DATA" and key == "NAME"
            else f"{prefix}_DB_{key}"
        )
        value = environment.get(name)
        if not value and prefix == "PUBLIC_DATA":
            value = environment.get(f"ANALYTICS_DB_{key}")
        return value or default

    if not setting("USER"):
        raise ValueError(f"Set {prefix}_DB_USER for --wait-current")
    with closing(
        psycopg2.connect(
            host=setting("HOST", "localhost"),
            port=int(setting("PORT", "5432")),
            dbname=setting(
                "NAME", "airflow" if prefix == "AIRFLOW_METADATA" else "population_etl"
            ),
            user=setting("USER"),
            password=setting("PASSWORD"),
            connect_timeout=5,
            options="-c statement_timeout=5000",
        )
    ) as connection:
        connection.set_session(readonly=True, autocommit=True)
        with connection.cursor() as cursor:
            cursor.execute(query)
            row = cursor.fetchone()
            detail = row[1] if len(row) > 1 and isinstance(row[1], str) else ""
            # Stored errors are already redacted; redact again on the way out.
            return bool(row[0]), sanitize_error_message(detail, limit=600)


def wait_current(root: Path, environment: Mapping[str, str], timeout: int) -> int:
    deadline = monotonic() + timeout
    while True:
        blockers = []
        for prefix, query, label in (
            ("PUBLIC_DATA", _EVENTS, "publisher event pending, processing or failed"),
            (
                "AIRFLOW_METADATA",
                _RUNS,
                "export DAG or dictionary refresh running or queued",
            ),
        ):
            try:
                busy, detail = _busy(environment, prefix, query)
                if busy:
                    blockers.append(
                        f"{label}; failed: {detail}; see 'A failed event' in "
                        "docs/user-guides/ANALYTICS_EXPORT_OPERATIONS.md"
                        if detail
                        else label
                    )
            except psycopg2.Error:
                # A database exception can include connection details.
                blockers.append(f"could not check {label}")
        try:
            status = status_report(root)["overall"]["status"]
            if status not in ("current", "current_except_long_run"):
                blockers.append(f"export status {status}")
        except (
            OSError,
            ValueError,
            KeyError,
            duckdb.Error,
            ExportTargetError,
        ) as error:
            blockers.append(f"export status unavailable ({type(error).__name__})")
        if not blockers:
            print(f"Export {status}, no pending events or active export runs")
            return 0
        remaining = deadline - monotonic()
        if remaining <= 0:
            print("Timed out waiting for shutdown readiness. " + ", ".join(blockers))
            return 1
        sleep(min(5, remaining))
