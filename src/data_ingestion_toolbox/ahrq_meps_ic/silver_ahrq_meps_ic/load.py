"""Replay one captured MEPS file into silver, reconcile it, and publish it.

Everything here reads the committed capture, never the network. One
transaction per file: the places the file names and the figures land together
or not at all. A file the parser refused is marked ``quarantined`` with no
figures, so the next scheduled run asks for it again. A read recorded
``unchanged`` repeats the last published file and replays nothing.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any
from uuid import UUID

from psycopg2.extras import execute_values

from data_ingestion_toolbox.capture import load_captured_payload

from ..capture import capture_file
from ..config import AhrqMepsIcConfig
from ..registry import files_for_year, get_file
from .parse import parse_file

PUBLISHER_SCHEMA = "gold_ahrq_meps_ic"
logger = logging.getLogger(__name__)


class AhrqMepsIcReconciliationError(RuntimeError):
    """A replayed file does not account for every figure it states."""


class AhrqMepsIcPublicationError(RuntimeError):
    """A file has not reached the silver publication gate."""


def _count_figures(cursor: Any, run_id: UUID) -> int:
    cursor.execute(
        "SELECT COUNT(*) FROM silver_ahrq_meps_ic.fact_figure WHERE run_id = %s",
        (str(run_id),),
    )
    return int(cursor.fetchone()[0])


def replay_run(connection_factory: Callable[[], Any], *, run_id: UUID) -> int:
    """Parse and conform one captured file; return the number of figures."""
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT file.survey_year, file.file_scope, file.capture_id::TEXT,
                       file.status, response.retrieved_at
                FROM control.ahrq_meps_ic_file AS file
                JOIN raw_capture.response_capture AS response
                  ON response.capture_id = file.capture_id
                WHERE file.run_id = %s
                """,
                (str(run_id),),
            )
            row = cursor.fetchone()
            if row is None:
                raise AhrqMepsIcReconciliationError(f"run {run_id} captured no file")
            year, scope, capture_id, status, retrieved_at = row
            if status == "unchanged":
                # The bytes repeat the last published file (utility.unchanged).
                connection.commit()
                return 0
            if status == "published":
                return _count_figures(cursor, run_id)
            parsed = parse_file(
                get_file(f"{year}:{scope}"),
                load_captured_payload(connection_factory, UUID(capture_id)),
            )
            stored = 0
            if parsed.quarantined is not None:
                cursor.execute(
                    """
                    INSERT INTO silver_ahrq_meps_ic.quarantine (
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
                places = {figure.place for figure in parsed.figures}
                cursor.execute(
                    """
                    SELECT geo_id, geo_sk FROM silver_ref.dim_geo_entity
                    WHERE geo_type IN ('nation', 'state') AND geo_id = ANY(%s)
                    """,
                    ([place.geo_id for place in places],),
                )
                known = {str(geo_id): int(sk) for geo_id, sk in cursor.fetchall()}
                execute_values(
                    cursor,
                    """
                    INSERT INTO silver_ahrq_meps_ic.figure_place (
                        capture_id, geo_id, run_id, survey_year, place_name,
                        geo_type, geo_sk, geography_status
                    ) VALUES %s
                    ON CONFLICT (capture_id, geo_id) DO NOTHING
                    """,
                    [
                        (
                            capture_id,
                            place.geo_id,
                            str(run_id),
                            year,
                            place.name,
                            place.geo_type,
                            known.get(place.geo_id),
                            "resolved" if place.geo_id in known else "unmapped",
                        )
                        for place in sorted(places, key=lambda item: item.geo_id)
                    ],
                )
                rows = [
                    (
                        figure.metric_key,
                        figure.place.geo_id,
                        year,
                        capture_id,
                        str(run_id),
                        known[figure.place.geo_id],
                        figure.place.geo_type,
                        "resolved",
                        figure.value,
                        figure.value_source,
                        figure.value_status,
                        figure.missing_reason,
                        figure.standard_error,
                        figure.standard_error_source,
                        figure.footnote,
                        retrieved_at,
                    )
                    for figure in parsed.figures
                    if figure.place.geo_id in known
                ]
                if rows:
                    execute_values(
                        cursor,
                        """
                        INSERT INTO silver_ahrq_meps_ic.fact_figure (
                            metric_key, geo_id, survey_year, capture_id, run_id,
                            geo_sk, geo_type, geography_status, value,
                            value_source, value_status, missing_reason,
                            standard_error, standard_error_source, footnote,
                            retrieved_at
                        ) VALUES %s
                        ON CONFLICT (metric_key, geo_id, survey_year, capture_id)
                        DO NOTHING
                        """,
                        rows,
                        page_size=1000,
                    )
                stored = _count_figures(cursor, run_id)
                if stored != len(rows):
                    raise AhrqMepsIcReconciliationError(
                        f"run {run_id} stored {stored} of {len(rows)} figures"
                    )
            cursor.execute(
                """
                UPDATE control.ahrq_meps_ic_file
                   SET place_count = %s, figure_count = %s, status = %s,
                       updated_at = NOW()
                 WHERE run_id = %s AND status <> 'published'
                """,
                (
                    parsed.place_count,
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
    """Expose a reconciled file through the gold views; return 1 when published."""
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE control.ahrq_meps_ic_file
                   SET status = 'published', published_at = NOW(), updated_at = NOW()
                 WHERE run_id = %s AND status = 'silver_ready'
                """,
                (str(run_id),),
            )
            cursor.execute(
                "SELECT status FROM control.ahrq_meps_ic_file WHERE run_id = %s",
                (str(run_id),),
            )
            row = cursor.fetchone()
            if row is None or row[0] == "captured":
                raise AhrqMepsIcPublicationError(f"run {run_id} was never replayed")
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
            cursor.execute("ANALYZE silver_ahrq_meps_ic.fact_figure")
            cursor.execute("ANALYZE silver_ahrq_meps_ic.figure_place")
        connection.commit()
    finally:
        connection.close()
    from data_ingestion_toolbox.glossary import emit_latest_publisher_ready

    emit_latest_publisher_ready(connection_factory, publisher_schema=PUBLISHER_SCHEMA)


def _pause(seconds: float) -> None:
    """Wait between two requests to the one host."""
    time.sleep(seconds)


def ingest_year(
    connection_factory: Callable[[], Any],
    year: int,
    *,
    config: AhrqMepsIcConfig | None = None,
    client: Any | None = None,
) -> dict[str, int]:
    """Capture, replay and publish every file of one survey year.

    Each file commits on its own, so a stopped year keeps what it has; the
    next attempt records those files ``unchanged`` and stores the rest.
    """
    runtime = config or AhrqMepsIcConfig()
    totals = {"files": 0, "published": 0, "refused": 0, "figures": 0}
    for item in files_for_year(year):
        if totals["files"]:
            _pause(runtime.min_spacing_seconds)
        run_id, _capture = capture_file(
            connection_factory, item, config=runtime, client=client
        )
        figures = replay_run(connection_factory, run_id=run_id)
        published = publish_run(connection_factory, run_id=run_id)
        totals["files"] += 1
        totals["figures"] += figures
        totals["published"] += published
        if not published:
            refused = _was_refused(connection_factory, run_id)
            totals["refused"] += refused
            if refused:
                logger.warning("MEPS file %s was refused; see quarantine", item.key)
    announce_publication(connection_factory)
    return totals


def _was_refused(connection_factory: Callable[[], Any], run_id: UUID) -> int:
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT status = 'quarantined' FROM control.ahrq_meps_ic_file "
                "WHERE run_id = %s",
                (str(run_id),),
            )
            return int(cursor.fetchone()[0])
    finally:
        connection.close()
