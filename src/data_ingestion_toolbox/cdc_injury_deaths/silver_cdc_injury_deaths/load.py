"""Replay one captured CDC injury death read into silver, reconcile, publish.

Everything here reads the committed pages, never the network. One
transaction per read: the places it names and the figures it stores land
together or not at all. Only figures that are new, or whose published text
changed since the newest published figure of the same intent, place and
period, are stored (CHURN RULE): CDC rewrites every row of a dataset each
month, and most of them repeat. A refused read is marked ``quarantined`` with
no figures, so the next scheduled run reads the dataset again.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any
from uuid import UUID

from psycopg2.extras import execute_values

from data_ingestion_toolbox.capture import load_captured_payload

from ..capture import capture_dataset
from ..client import page_rows
from ..config import CdcInjuryDeathsConfig
from ..registry import DATASETS, get_dataset
from .parse import parse_rows

PUBLISHER_SCHEMA = "gold_cdc_injury_deaths"
logger = logging.getLogger(__name__)

#: The newest published text of every figure of one geography type.
LATEST_FIGURES_SQL = """
    SELECT DISTINCT ON (fact.metric_key, fact.geo_id, fact.period_type,
                        fact.period_start, fact.period_end)
           fact.metric_key, fact.geo_id, fact.period_type, fact.period_start,
           fact.period_end, fact.value_source, fact.missing_reason
    FROM silver_cdc_injury_deaths.fact_figure AS fact
    JOIN control.cdc_injury_deaths_snapshot AS snapshot ON snapshot.run_id = fact.run_id
    WHERE snapshot.status = 'published' AND fact.geo_type = %s
    ORDER BY fact.metric_key, fact.geo_id, fact.period_type, fact.period_start,
             fact.period_end, snapshot.published_at DESC
"""


class CdcInjuryReconciliationError(RuntimeError):
    """A replayed read does not account for every figure it states."""


class CdcInjuryPublicationError(RuntimeError):
    """A read has not reached the silver publication gate."""


def _stored(cursor: Any, run_id: UUID) -> int:
    cursor.execute(
        "SELECT COUNT(*) FROM silver_cdc_injury_deaths.fact_figure WHERE run_id = %s",
        (str(run_id),),
    )
    return int(cursor.fetchone()[0])


def replay_run(connection_factory: Callable[[], Any], *, run_id: UUID) -> int:
    """Parse and conform one captured read; return the number of figures stored."""
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT dataset_level, status
                FROM control.cdc_injury_deaths_snapshot WHERE run_id = %s
                """,
                (str(run_id),),
            )
            row = cursor.fetchone()
            if row is None:
                raise CdcInjuryReconciliationError(f"run {run_id} read no dataset")
            level, status = row
            if status in ("unchanged", "quarantined"):
                connection.commit()
                return 0
            if status == "published":
                return _stored(cursor, run_id)
            if status == "capturing":
                raise CdcInjuryReconciliationError(
                    f"run {run_id} never finished its pages"
                )
            dataset = get_dataset(level)
            cursor.execute(
                """
                SELECT page.capture_id::TEXT, page.row_count, response.retrieved_at
                FROM control.cdc_injury_deaths_page AS page
                JOIN raw_capture.response_capture AS response
                  ON response.capture_id = page.capture_id
                WHERE page.run_id = %s
                ORDER BY page.page_number
                """,
                (str(run_id),),
            )
            pages = cursor.fetchall()
            rows: list[dict[str, Any]] = []
            page_of_row: dict[str, tuple[str, Any]] = {}
            for capture_id, count, retrieved_at in pages:
                batch = page_rows(
                    load_captured_payload(connection_factory, UUID(capture_id)),
                    dataset.resource_path,
                )
                if len(batch) != count:
                    raise CdcInjuryReconciliationError(
                        f"page {capture_id} holds {len(batch)} rows, recorded {count}"
                    )
                for item in batch:
                    page_of_row[str(item.get(":id") or "")] = (capture_id, retrieved_at)
                rows.extend(batch)
            parsed = parse_rows(dataset, rows)
            stored = 0
            if parsed.quarantined is not None:
                cursor.execute(
                    """
                    INSERT INTO silver_cdc_injury_deaths.quarantine (
                        run_id, error_code, error_summary
                    ) VALUES (%s, %s, %s)
                    ON CONFLICT (run_id, error_code) DO NOTHING
                    """,
                    (
                        str(run_id),
                        parsed.quarantined.error_code,
                        parsed.quarantined.error_summary,
                    ),
                )
            else:
                places = sorted(parsed.places.values(), key=lambda item: item.geo_id)
                cursor.execute(
                    """
                    SELECT geo_id, geo_sk FROM silver_ref.dim_geo_entity
                    WHERE geo_type = %s AND geo_id = ANY(%s)
                    """,
                    (level, [place.geo_id for place in places]),
                )
                known = {str(geo_id): int(sk) for geo_id, sk in cursor.fetchall()}
                if places:
                    execute_values(
                        cursor,
                        """
                        INSERT INTO silver_cdc_injury_deaths.figure_place (
                            run_id, geo_id, geo_type, source_geo_code, place_name,
                            geo_sk, geography_status
                        ) VALUES %s
                        ON CONFLICT (run_id, geo_id) DO NOTHING
                        """,
                        [
                            (
                                str(run_id),
                                place.geo_id,
                                place.geo_type,
                                place.source_code,
                                place.name,
                                known.get(place.geo_id),
                                "resolved" if place.geo_id in known else "unmapped",
                            )
                            for place in places
                        ],
                        page_size=1000,
                    )
                cursor.execute(LATEST_FIGURES_SQL, (level,))
                published = {
                    (key, geo, kind, start, end): (text, reason)
                    for key, geo, kind, start, end, text, reason in cursor.fetchall()
                }
                fresh = [
                    figure
                    for figure in parsed.figures
                    if figure.place.geo_id in known
                    and published.get(figure.key)
                    != (figure.value_source, figure.missing_reason)
                ]
                if fresh:
                    execute_values(
                        cursor,
                        """
                        INSERT INTO silver_cdc_injury_deaths.fact_figure (
                            metric_key, geo_id, period_type, period_start,
                            period_end, run_id, capture_id, source_row_id, geo_sk,
                            geo_type, geography_status, value, value_source,
                            value_status, missing_reason, data_as_of,
                            period_label, retrieved_at
                        ) VALUES %s
                        ON CONFLICT DO NOTHING
                        """,
                        [
                            (
                                figure.metric_key,
                                figure.place.geo_id,
                                figure.period_type,
                                figure.period_start,
                                figure.period_end,
                                str(run_id),
                                page_of_row[figure.source_row_id][0],
                                figure.source_row_id,
                                known[figure.place.geo_id],
                                figure.place.geo_type,
                                "resolved",
                                figure.value,
                                figure.value_source,
                                figure.value_status,
                                figure.missing_reason,
                                figure.data_as_of,
                                figure.period_label,
                                page_of_row[figure.source_row_id][1],
                            )
                            for figure in fresh
                        ],
                        page_size=5000,
                    )
                stored = _stored(cursor, run_id)
                if stored != len(fresh):
                    raise CdcInjuryReconciliationError(
                        f"run {run_id} stored {stored} of {len(fresh)} figures"
                    )
            cursor.execute(
                """
                UPDATE control.cdc_injury_deaths_snapshot
                   SET set_aside_count = %s, figure_count = %s, stored_count = %s,
                       status = %s, updated_at = NOW()
                 WHERE run_id = %s AND status = 'captured'
                """,
                (
                    parsed.rows_set_aside,
                    len(parsed.figures),
                    stored,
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
    """Expose a reconciled read through the gold views; return 1 when published."""
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE control.cdc_injury_deaths_snapshot
                   SET status = 'published', published_at = NOW(), updated_at = NOW()
                 WHERE run_id = %s AND status = 'silver_ready'
                """,
                (str(run_id),),
            )
            cursor.execute(
                "SELECT status FROM control.cdc_injury_deaths_snapshot WHERE run_id = %s",
                (str(run_id),),
            )
            row = cursor.fetchone()
            if row is None or row[0] in ("capturing", "captured"):
                raise CdcInjuryPublicationError(f"run {run_id} was never replayed")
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
            cursor.execute("ANALYZE silver_cdc_injury_deaths.fact_figure")
            cursor.execute("ANALYZE silver_cdc_injury_deaths.figure_place")
        connection.commit()
    finally:
        connection.close()
    from data_ingestion_toolbox.glossary import emit_latest_publisher_ready

    emit_latest_publisher_ready(connection_factory, publisher_schema=PUBLISHER_SCHEMA)


def _pause(seconds: float) -> None:
    """Wait between two requests to the one host."""
    import time

    time.sleep(seconds)


def ingest_dataset(
    connection_factory: Callable[[], Any],
    level: str,
    *,
    config: CdcInjuryDeathsConfig | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Capture, replay and publish one dataset; return what the read did."""
    dataset = get_dataset(level)
    run_id = capture_dataset(
        connection_factory, dataset, config=config, client=client, pause=_pause
    )
    stored = replay_run(connection_factory, run_id=run_id)
    published = publish_run(connection_factory, run_id=run_id)
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT status, row_count, figure_count, set_aside_count
                FROM control.cdc_injury_deaths_snapshot WHERE run_id = %s
                """,
                (str(run_id),),
            )
            status, row_count, figure_count, set_aside = cursor.fetchone()
    finally:
        connection.close()
    if status == "quarantined":
        logger.warning("CDC injury dataset %s was refused; see quarantine", level)
    return {
        "level": level,
        "run_id": str(run_id),
        "status": status,
        "rows": int(row_count),
        "set_aside": int(set_aside),
        "figures": int(figure_count),
        "stored": stored,
        "published": published,
    }


def ingest_all(
    connection_factory: Callable[[], Any],
    *,
    config: CdcInjuryDeathsConfig | None = None,
    client: Any | None = None,
) -> list[dict[str, Any]]:
    """Every registered dataset, one after another, then one announcement."""
    results = [
        ingest_dataset(connection_factory, item.level, config=config, client=client)
        for item in DATASETS
    ]
    announce_publication(connection_factory)
    logger.info("CDC injury deaths: %s", json.dumps(results))
    return results
