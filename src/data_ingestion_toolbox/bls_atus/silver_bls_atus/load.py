"""Replay one captured ATUS answer into silver, reconcile it, and publish it.

Everything here reads the committed capture, never the network. One
transaction per answer: the catalog rows and the figures land together or not
at all. An answer the parser refused is marked ``quarantined`` with no
figures, so the next scheduled run asks for it again. A read recorded
``unchanged`` repeats the last published answer and replays nothing.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any
from uuid import UUID

from psycopg2.extras import Json, execute_values

from data_ingestion_toolbox.capture import load_captured_payload

from ..capture import capture_request
from ..config import BlsAtusConfig
from ..registry import requests_for_window
from .parse import parse_answer

PUBLISHER_SCHEMA = "gold_bls_atus"
NATION_GEO_ID = "us:1"
logger = logging.getLogger(__name__)


class BlsAtusReconciliationError(RuntimeError):
    """A replayed answer does not account for every figure it states."""


class BlsAtusPublicationError(RuntimeError):
    """An answer has not reached the silver publication gate."""


def _count_figures(cursor: Any, run_id: UUID) -> int:
    cursor.execute(
        "SELECT COUNT(*) FROM silver_bls_atus.fact_figure WHERE run_id = %s",
        (str(run_id),),
    )
    return int(cursor.fetchone()[0])


def replay_run(connection_factory: Callable[[], Any], *, run_id: UUID) -> int:
    """Parse and conform one captured answer; return the number of figures."""
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT request.window_start, request.window_end, request.series_ids,
                       request.capture_id::TEXT, request.status, response.retrieved_at
                FROM control.bls_atus_request AS request
                JOIN raw_capture.response_capture AS response
                  ON response.capture_id = request.capture_id
                WHERE request.run_id = %s
                """,
                (str(run_id),),
            )
            row = cursor.fetchone()
            if row is None:
                raise BlsAtusReconciliationError(f"run {run_id} captured no answer")
            start, end, series_ids, capture_id, status, retrieved_at = row
            if status == "unchanged":
                connection.commit()
                return 0
            if status == "published":
                return _count_figures(cursor, run_id)
            parsed = parse_answer(
                load_captured_payload(connection_factory, UUID(capture_id)),
                series_ids=tuple(series_ids),
                window_start=int(start),
                window_end=int(end),
            )
            stored = 0
            if parsed.quarantined is not None:
                cursor.execute(
                    """
                    INSERT INTO silver_bls_atus.quarantine (
                        capture_id, run_id, error_code, error_summary
                    ) VALUES (%s, %s, %s, %s)
                    ON CONFLICT (capture_id, error_code) DO NOTHING
                    """,
                    (
                        capture_id,
                        str(run_id),
                        parsed.quarantined.error_code,
                        parsed.quarantined.error_summary,
                    ),
                )
            else:
                cursor.execute(
                    "SELECT geo_sk FROM silver_ref.dim_geo_entity "
                    "WHERE geo_type = 'nation' AND geo_id = %s",
                    (NATION_GEO_ID,),
                )
                found = cursor.fetchone()
                if found is None:
                    raise BlsAtusReconciliationError(
                        "the shared geography has no nation row"
                    )
                nation_sk = int(found[0])
                execute_values(
                    cursor,
                    """
                    INSERT INTO silver_bls_atus.series_catalog (
                        capture_id, series_id, run_id, series_title,
                        measure_data_type, catalog
                    ) VALUES %s
                    ON CONFLICT (capture_id, series_id) DO NOTHING
                    """,
                    [
                        (
                            capture_id,
                            entry.series_id,
                            str(run_id),
                            entry.series_title,
                            entry.measure_data_type,
                            Json(entry.catalog),
                        )
                        for entry in parsed.series
                    ],
                )
                rows = [
                    (
                        figure.series_id,
                        figure.year,
                        capture_id,
                        str(run_id),
                        NATION_GEO_ID,
                        nation_sk,
                        "nation",
                        "resolved",
                        figure.value,
                        figure.value_source,
                        figure.value_status,
                        figure.missing_reason,
                        figure.footnote,
                        retrieved_at,
                    )
                    for figure in parsed.figures
                ]
                if rows:
                    execute_values(
                        cursor,
                        """
                        INSERT INTO silver_bls_atus.fact_figure (
                            series_id, year, capture_id, run_id, geo_id, geo_sk,
                            geo_type, geography_status, value, value_source,
                            value_status, missing_reason, footnote, retrieved_at
                        ) VALUES %s
                        ON CONFLICT (series_id, year, capture_id) DO NOTHING
                        """,
                        rows,
                        page_size=1000,
                    )
                stored = _count_figures(cursor, run_id)
                if stored != len(rows):
                    raise BlsAtusReconciliationError(
                        f"run {run_id} stored {stored} of {len(rows)} figures"
                    )
            cursor.execute(
                """
                UPDATE control.bls_atus_request
                   SET series_count = %s, figure_count = %s, status = %s,
                       updated_at = NOW()
                 WHERE run_id = %s AND status <> 'published'
                """,
                (
                    len(parsed.series),
                    len(parsed.figures),
                    "quarantined" if parsed.rejected else "silver_ready",
                    str(run_id),
                ),
            )
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()
    return stored


def publish_run(connection_factory: Callable[[], Any], *, run_id: UUID) -> int:
    """Expose a reconciled answer through the gold views; return 1 when published."""
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE control.bls_atus_request
                   SET status = 'published', published_at = NOW(), updated_at = NOW()
                 WHERE run_id = %s AND status = 'silver_ready'
                """,
                (str(run_id),),
            )
            cursor.execute(
                "SELECT status FROM control.bls_atus_request WHERE run_id = %s",
                (str(run_id),),
            )
            row = cursor.fetchone()
            if row is None or row[0] == "captured":
                raise BlsAtusPublicationError(f"run {run_id} was never replayed")
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()
    return int(row[0] == "published")


def announce_publication(connection_factory: Callable[[], Any]) -> None:
    """Refresh the statistics and tell the glossary what is now published."""
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            # Prevention list: statistics follow every load.
            cursor.execute("ANALYZE silver_bls_atus.fact_figure")
            cursor.execute("ANALYZE silver_bls_atus.series_catalog")
        connection.commit()
    finally:
        connection.close()
    from data_ingestion_toolbox.glossary import emit_latest_publisher_ready

    emit_latest_publisher_ready(connection_factory, publisher_schema=PUBLISHER_SCHEMA)


def _pause(seconds: float) -> None:
    """Wait between two requests to the one host."""
    time.sleep(seconds)


def _was_refused(connection_factory: Callable[[], Any], run_id: UUID) -> int:
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT status = 'quarantined' FROM control.bls_atus_request "
                "WHERE run_id = %s",
                (str(run_id),),
            )
            return int(cursor.fetchone()[0])
    finally:
        connection.close()


def ingest_window(
    connection_factory: Callable[[], Any],
    window_start: int,
    *,
    config: BlsAtusConfig | None = None,
    client: Any | None = None,
) -> dict[str, int]:
    """Capture, replay and publish every batch of one window.

    Each request commits on its own, so a stopped window keeps what it has;
    the next attempt records those answers ``unchanged`` and stores the rest.
    """
    runtime = config or BlsAtusConfig()
    totals = {"requests": 0, "published": 0, "refused": 0, "figures": 0}
    for item in requests_for_window(window_start):
        if totals["requests"]:
            _pause(runtime.min_spacing_seconds)
        run_id, _capture = capture_request(
            connection_factory, item, config=runtime, client=client
        )
        figures = replay_run(connection_factory, run_id=run_id)
        published = publish_run(connection_factory, run_id=run_id)
        totals["requests"] += 1
        totals["figures"] += figures
        totals["published"] += published
        if not published:
            refused = _was_refused(connection_factory, run_id)
            totals["refused"] += refused
            if refused:
                logger.warning("ATUS request %s was refused; see quarantine", item.key)
    announce_publication(connection_factory)
    return totals
