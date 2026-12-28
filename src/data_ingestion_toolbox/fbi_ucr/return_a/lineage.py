"""Repair missing physical Return A lines referenced by either fact table.

A revised year can contain facts from several captures. The ledger names
only the newest. Inspect both sets of references under the load lock and
fetch bytes only for gaps. Backfill never assigns an ORI or rewrites facts.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any
from uuid import UUID

from data_ingestion_toolbox.capture import load_captured_payload

from .fetch import unzip_text
from .layout import ReturnARecord, parse_record
from .load import LOCK_KEY, _write_source_rows
from .registry import RETURN_A_PRODUCTS

logger = logging.getLogger(__name__)


def years_missing_source_rows(
    cursor: Any,
) -> list[tuple[UUID, str, int, UUID, set[int]]]:
    """Return exactly the missing physical indices, including older captures."""
    cursor.execute(
        """
        WITH referenced AS (
            SELECT DISTINCT capture_id, source_row_index, release_key,
                   EXTRACT(YEAR FROM period_start)::int AS data_year
              FROM silver_fbi.fact_crime_observation
             WHERE product_id = ANY(%(products)s)
            UNION
            SELECT DISTINCT capture_id, source_row_index, release_key,
                   EXTRACT(YEAR FROM period_start)::int AS data_year
              FROM silver_fbi.fact_reporting_participation
             WHERE product_id = ANY(%(products)s)
        )
        SELECT ref.capture_id, ref.release_key, ref.data_year, capture.run_id,
               array_agg(ref.source_row_index ORDER BY ref.source_row_index)
          FROM referenced AS ref
          JOIN raw_capture.response_capture AS capture USING (capture_id)
         WHERE NOT EXISTS (
             SELECT 1 FROM silver_fbi.return_a_source_row AS stored
              WHERE stored.capture_id = ref.capture_id
                AND stored.source_row_index = ref.source_row_index)
         GROUP BY ref.capture_id, ref.release_key, ref.data_year, capture.run_id
         ORDER BY ref.data_year DESC, ref.release_key, ref.capture_id
        """,
        {"products": [product.product_id for product in RETURN_A_PRODUCTS]},
    )
    return [
        (UUID(str(capture)), release, int(year), UUID(str(run)), set(indices))
        for capture, release, year, run, indices in cursor.fetchall()
    ]


def referenced_lines(text: str, indices: set[int], year: int) -> list[ReturnARecord]:
    """Use the original physical indices, regardless of parser-era selection."""
    rows = []
    for i, line in enumerate(text.split("\n"), 1):
        if i in indices:
            record = parse_record(line.rstrip("\r"), i)
            if record.data_year != year:
                raise ValueError(f"expected Return A {year} on line {i}")
            rows.append(record)
    missing = indices - {r.line_number for r in rows}
    if missing:
        raise ValueError(f"Return A {year} missing referenced lines {sorted(missing)}")
    return rows


def backfill_source_rows(connection_factory: Callable[[], Any]) -> dict[str, Any]:
    """Record the source rows of every loaded year that lacks them."""
    summary: dict[str, Any] = {"status": "done", "years": [], "inserted": 0}
    database = connection_factory()
    try:
        with database.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
            if not cursor.fetchone()[0]:
                database.rollback()
                logger.info("a Return A load is running; source rows wait a run")
                return {**summary, "status": "deferred"}
        try:
            with database.cursor() as cursor:
                pending = years_missing_source_rows(cursor)
            database.commit()
            for capture_id, release_key, year, run_id, indices in pending:
                text = unzip_text(load_captured_payload(connection_factory, capture_id))
                agencies = referenced_lines(text, indices, year)
                with database.cursor() as cursor:
                    inserted = _write_source_rows(
                        cursor,
                        run_id=run_id,
                        release_key=release_key,
                        year=year,
                        capture_id=capture_id,
                        agencies=agencies,
                    )
                database.commit()
                logger.info(
                    "Return A %s (%s): %s source rows recorded",
                    year,
                    capture_id,
                    inserted,
                )
                summary["years"].append(
                    {
                        "data_year": year,
                        "release_key": release_key,
                        "capture_id": str(capture_id),
                        "inserted": inserted,
                    }
                )
                summary["inserted"] += inserted
            if summary["inserted"]:
                # The planner must see the new rows before the next anti-join.
                with database.cursor() as cursor:
                    cursor.execute("ANALYZE silver_fbi.return_a_source_row")
                database.commit()
        finally:
            # Every year above committed or failed; the lock is held by the
            # session, so it outlives this rollback until the unlock.
            database.rollback()
            with database.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
            database.commit()
    except BaseException:
        database.rollback()
        raise
    finally:
        database.close()
    return summary
