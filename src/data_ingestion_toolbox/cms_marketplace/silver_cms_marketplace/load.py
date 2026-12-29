"""Replay one captured Marketplace file into silver, reconcile it, and publish it.

Everything here reads the committed capture, never the network. One
transaction per file: the places the file names and the figures land together or not
at all, and the file is only marked ready when every figure of every placed
county is stored. A file the parser refused is marked ``quarantined`` with no
figures, so the next scheduled run asks for it again. A read recorded
``unchanged`` repeats the last published file and replays nothing.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID

from psycopg2.extras import execute_values

from data_ingestion_toolbox.capture import load_captured_payload

from ..registry import EnrollmentFile, LandscapeFile, MarketplaceFile, get_file
from .enrollment import EnrollmentPlace, ParsedEnrollment, parse_enrollment
from .parse import CountyKey, ParsedFile, parse_file
from .places import Placement, place_counties

PAGE_SIZE = 5000
PUBLISHER_SCHEMA = "gold_cms_marketplace"

_COUNTIES_SQL = """
    SELECT entity.geo_id, entity.geo_sk, entity.state_fips, attribute.name
    FROM silver_ref.dim_geo_entity AS entity
    JOIN LATERAL (
        SELECT version.name
        FROM silver_ref.dim_geo_entity_version AS version
        WHERE version.geo_sk = entity.geo_sk
        ORDER BY version.geography_vintage DESC, version.ingested_at DESC
        LIMIT 1
    ) AS attribute ON TRUE
    WHERE entity.geo_type = 'county'
"""

_PLACES_SQL = """
    SELECT entity.geo_id, entity.geo_sk
    FROM silver_ref.dim_geo_entity AS entity
    WHERE entity.geo_type IN ('nation', 'state', 'county')
      AND entity.geo_id = ANY(%s)
"""


_INSERT_FIGURES_SQL = """
    INSERT INTO silver_cms_marketplace.fact_figure (
        metric_key, geo_id, plan_year, capture_id, run_id, geo_sk, geo_type,
        geography_status, value, value_source, value_status, missing_reason,
        plan_id, plan_name, issuer_name, metal_level, source_row_index,
        footnote, retrieved_at
    ) VALUES %s
    ON CONFLICT (metric_key, geo_id, plan_year, capture_id) DO NOTHING
"""


class CmsMarketplaceReconciliationError(RuntimeError):
    """A replayed file does not account for every figure it states."""


class CmsMarketplacePublicationError(RuntimeError):
    """A file has not reached the silver publication gate."""


def _file(cursor: Any, run_id: UUID) -> tuple[MarketplaceFile, str, str]:
    cursor.execute(
        """
        SELECT plan_year, file_scope, capture_id::TEXT, status
        FROM control.cms_marketplace_file
        WHERE run_id = %s
        """,
        (str(run_id),),
    )
    row = cursor.fetchone()
    if row is None:
        raise CmsMarketplaceReconciliationError(f"run {run_id} captured no file")
    plan_year, scope, capture_id, status = row
    return get_file(f"{plan_year}:{scope}"), str(capture_id), str(status)


def _count_figures(cursor: Any, run_id: UUID) -> int:
    cursor.execute(
        "SELECT COUNT(*) FROM silver_cms_marketplace.fact_figure WHERE run_id = %s",
        (str(run_id),),
    )
    return int(cursor.fetchone()[0])


def _write_listing(
    cursor: Any,
    run_id: UUID,
    capture_id: str,
    item: LandscapeFile,
    parsed: ParsedFile,
    placed: dict[CountyKey, Placement],
) -> None:
    execute_values(
        cursor,
        """
        INSERT INTO silver_cms_marketplace.county_listing (
            capture_id, state_code, source_county, run_id, plan_year,
            county_name, geo_id, geo_sk, geography_status, county_match,
            rating_areas
        ) VALUES %s
        ON CONFLICT (capture_id, state_code, source_county) DO NOTHING
        """,
        [
            (
                capture_id,
                county.state_code,
                county.county_fips or county.county_name,
                str(run_id),
                item.plan_year,
                county.county_name,
                placed[county].geo_id,
                placed[county].geo_sk,
                placed[county].status,
                placed[county].match,
                list(areas),
            )
            for county, areas in parsed.rating_areas.items()
        ],
        page_size=PAGE_SIZE,
    )


def _write_figures(
    cursor: Any,
    run_id: UUID,
    capture_id: str,
    item: LandscapeFile,
    parsed: ParsedFile,
    placed: dict[CountyKey, Placement],
) -> int:
    """Store every figure of every placed county; return how many there are."""
    cursor.execute(
        "SELECT retrieved_at FROM raw_capture.response_capture WHERE capture_id = %s",
        (capture_id,),
    )
    retrieved_at = cursor.fetchone()[0]
    rows = []
    for figure in parsed.figures:
        placement = placed[figure.county]
        if placement.status != "resolved":
            continue
        plan = figure.plan
        rows.append(
            (
                figure.metric_key,
                placement.geo_id,
                item.plan_year,
                capture_id,
                str(run_id),
                placement.geo_sk,
                "county",
                "resolved",
                figure.value,
                figure.value_source,
                figure.value_status,
                figure.missing_reason,
                plan.plan_id if plan else None,
                plan.plan_name if plan else None,
                plan.issuer_name if plan else None,
                plan.metal_level if plan else None,
                plan.source_row_index if plan else None,
                figure.footnote,
                retrieved_at,
            )
        )
    execute_values(cursor, _INSERT_FIGURES_SQL, rows, page_size=PAGE_SIZE)
    return len(rows)


def _write_places(
    cursor: Any,
    run_id: UUID,
    capture_id: str,
    item: EnrollmentFile,
    parsed: ParsedEnrollment,
    known: dict[str, int],
) -> None:
    execute_values(
        cursor,
        """
        INSERT INTO silver_cms_marketplace.enrollment_place (
            capture_id, source_code, run_id, plan_year, place_name, platform,
            geo_type, geo_id, geo_sk, geography_status
        ) VALUES %s
        ON CONFLICT (capture_id, source_code) DO NOTHING
        """,
        [
            (
                capture_id,
                place.source_code,
                str(run_id),
                item.plan_year,
                place.name,
                place.platform,
                place.geo_type,
                place.geo_id,
                known.get(place.geo_id),
                _place_status(place, known),
            )
            for place in parsed.places
        ],
        page_size=PAGE_SIZE,
    )


def _place_status(place: EnrollmentPlace, known: dict[str, int]) -> str:
    return "resolved" if place.geo_id in known else "unmapped"


def _write_enrollment_figures(
    cursor: Any,
    run_id: UUID,
    capture_id: str,
    item: EnrollmentFile,
    parsed: ParsedEnrollment,
    known: dict[str, int],
) -> int:
    """Store every figure of every placed county, state and the nation."""
    cursor.execute(
        "SELECT retrieved_at FROM raw_capture.response_capture WHERE capture_id = %s",
        (capture_id,),
    )
    retrieved_at = cursor.fetchone()[0]
    rows = [
        (
            figure.metric_key,
            figure.place.geo_id,
            item.plan_year,
            capture_id,
            str(run_id),
            known[figure.place.geo_id],
            figure.place.geo_type,
            "resolved",
            figure.value,
            figure.value_source,
            figure.value_status,
            figure.missing_reason,
            None,
            None,
            None,
            None,
            figure.source_row_index,
            figure.footnote,
            retrieved_at,
        )
        for figure in parsed.figures
        if figure.place.geo_id in known
    ]
    execute_values(cursor, _INSERT_FIGURES_SQL, rows, page_size=PAGE_SIZE)
    return len(rows)


def _write_quarantine(
    cursor: Any,
    run_id: UUID,
    capture_id: str,
    parsed: ParsedFile | ParsedEnrollment,
) -> None:
    execute_values(
        cursor,
        """
        INSERT INTO silver_cms_marketplace.quarantine (
            run_id, capture_id, source_row_index, error_code, error_summary
        ) VALUES %s
        ON CONFLICT (capture_id, source_row_index, error_code) DO NOTHING
        """,
        [
            (
                str(run_id),
                capture_id,
                entry.source_row_index,
                entry.error_code,
                entry.error_summary,
            )
            for entry in parsed.quarantined
        ],
    )


def replay_run(connection_factory: Callable[[], Any], *, run_id: UUID) -> int:
    """Parse and conform one captured file; return the number of figures."""
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            item, capture_id, status = _file(cursor, run_id)
            if status == "unchanged":
                # The bytes repeat the last published file (utility.unchanged).
                connection.commit()
                return 0
            if status == "published":
                return _count_figures(cursor, run_id)
            payload = load_captured_payload(connection_factory, UUID(capture_id))
            parsed: ParsedFile | ParsedEnrollment
            named = unplaced = stored = expected = 0
            if isinstance(item, EnrollmentFile):
                parsed = parse_enrollment(item, payload)
                if not parsed.rejected:
                    cursor.execute(
                        _PLACES_SQL, ([place.geo_id for place in parsed.places],)
                    )
                    known = {str(geo_id): int(sk) for geo_id, sk in cursor.fetchall()}
                    _write_places(cursor, run_id, capture_id, item, parsed, known)
                    expected = _write_enrollment_figures(
                        cursor, run_id, capture_id, item, parsed, known
                    )
                    named, unplaced = (
                        len(parsed.places),
                        len(parsed.places) - len(known),
                    )
            else:
                parsed = parse_file(item, payload)
                if not parsed.rejected:
                    cursor.execute(_COUNTIES_SQL)
                    placed = place_counties(parsed.rating_areas, cursor.fetchall())
                    _write_listing(cursor, run_id, capture_id, item, parsed, placed)
                    expected = _write_figures(
                        cursor, run_id, capture_id, item, parsed, placed
                    )
                    named = len(placed)
                    unplaced = sum(
                        entry.status != "resolved" for entry in placed.values()
                    )
            if parsed.rejected:
                _write_quarantine(cursor, run_id, capture_id, parsed)
            else:
                stored = _count_figures(cursor, run_id)
                if stored != expected:
                    raise CmsMarketplaceReconciliationError(
                        f"run {run_id} stored {stored} of {expected} figures"
                    )
            cursor.execute(
                """
                UPDATE control.cms_marketplace_file
                   SET captured_row_count = %s,
                       stated_row_count = %s,
                       county_count = %s,
                       unplaced_county_count = %s,
                       status = %s,
                       updated_at = NOW()
                 WHERE run_id = %s AND status <> 'published'
                """,
                (
                    parsed.row_count,
                    # Only a landscape file states its own record count.
                    getattr(parsed, "stated_row_count", None),
                    named,
                    unplaced,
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
                UPDATE control.cms_marketplace_file
                   SET status = 'published', published_at = NOW(), updated_at = NOW()
                 WHERE run_id = %s AND status = 'silver_ready'
                """,
                (str(run_id),),
            )
            cursor.execute(
                "SELECT status FROM control.cms_marketplace_file WHERE run_id = %s",
                (str(run_id),),
            )
            row = cursor.fetchone()
            if row is None or row[0] == "captured":
                raise CmsMarketplacePublicationError(f"run {run_id} was never replayed")
            published = row[0] == "published"
            if published:
                # Prevention list: statistics follow every load.
                cursor.execute("ANALYZE silver_cms_marketplace.fact_figure")
                cursor.execute("ANALYZE silver_cms_marketplace.county_listing")
                cursor.execute("ANALYZE silver_cms_marketplace.enrollment_place")
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()
    if published:
        from data_ingestion_toolbox.glossary import emit_latest_publisher_ready

        emit_latest_publisher_ready(
            connection_factory, publisher_schema=PUBLISHER_SCHEMA
        )
    return int(published)
