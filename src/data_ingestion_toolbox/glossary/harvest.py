"""Provider-neutral publisher discovery, harvesting, and durable event handling."""

from __future__ import annotations

import hashlib
import json
import logging
import os
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from psycopg2 import sql
from psycopg2.extras import Json, execute_values

from data_ingestion_toolbox.normalization import sanitize_error_message

logger = logging.getLogger(__name__)

PUBLISHER_VIEW = "metric_publisher"

#: The columns whose values the harvest actually writes into the catalog and
#: the source-system row. A change to any of them must reach the catalog, and a
#: change to nothing else should not cost a rewrite.
#:
#: ``source_watermark``, ``source_run_id``, and ``publication_time`` are
#: deliberately absent: they move on every ingestion, so including them would
#: make the fingerprint a slower restatement of the publication-time guard.
FINGERPRINTED_COLUMNS = (
    "source_object_key",
    "source_object_type",
    "metric_display_name",
    "units",
    "measure_kind",
    "valid_geo_grains",
    "valid_time_grains",
    "aggregation_characteristic",
    "physical_lineage",
    "publisher_contract_version",
    "source_name",
    "source_type",
    "reference_url",
)
REQUIRED_COLUMNS = (
    "source_code",
    "publisher_contract_version",
    "source_object_key",
    "source_object_type",
    "metric_display_name",
    "units",
    "measure_kind",
    "valid_geo_grains",
    "valid_time_grains",
    "aggregation_characteristic",
    "physical_lineage",
    "source_watermark",
    "source_run_id",
    "publication_time",
    "source_name",
    "source_type",
    "reference_url",
)


#: Columns a publisher *may* carry. Read through ``to_jsonb`` of the row, so a
#: publisher view without one answers NULL instead of failing the read, and no
#: publisher has to change for another to opt in.
#:
#: ``last_value_date`` is the date of the newest observation the publisher
#: serves *with a value*. A provider can keep listing a series it stopped
#: publishing: BLS still answers the Midwest whole-milk Average Price
#: (APU0200709112), whose newest price is April 2020, so the key never left
#: the publisher and the catalog called it ``current`` for six years.
OPTIONAL_COLUMNS = ("last_value_date",)

#: The published state of a key the publisher still emits whose newest real
#: value is older than its time grain allows (migration 042). Its history is
#: still served; it is not ``retired``, and not ``stale`` either, which stays
#: the warning that a publisher stopped emitting a key.
FRESHNESS_ENDED = "ended"

#: How old, in days, a key's newest real value may be before the key is
#: ``ended``, by the time grain it publishes. A key publishing several grains
#: takes the most lenient. Grains not named here are never ended by age:
#: an annual or decennial series (ACS, the census, NOAA normals, elections)
#: can legitimately go years between values, and only a person can say when
#: one has stopped. The monthly allowance covers BLS's semiannual and
#: every-other-month area series and the lag of an annual revision.
#:
#: Overridden by ``GLOSSARY_ENDED_AFTER_DAYS``, a JSON object of grain to days
#: (``{"MONTHLY": 400}``), so an operator can change it without a release; a
#: grain set to ``null`` there is never ended by age.
DEFAULT_ENDED_AFTER_DAYS: dict[str, int] = {
    "DAILY": 90,
    "WEEKLY": 120,
    "MONTHLY": 548,
    "QUARTERLY": 730,
}
ENDED_AFTER_DAYS_ENV = "GLOSSARY_ENDED_AFTER_DAYS"


def ended_after_days(
    environ: Mapping[str, str] | None = None,
) -> dict[str, int]:
    """The configured thresholds: the defaults, overlaid by the environment."""
    thresholds = dict(DEFAULT_ENDED_AFTER_DAYS)
    raw = (environ if environ is not None else os.environ).get(ENDED_AFTER_DAYS_ENV)
    if not raw:
        return thresholds
    overrides = json.loads(raw)
    if not isinstance(overrides, dict):
        raise ValueError(
            f"{ENDED_AFTER_DAYS_ENV} must be a JSON object of grain to days"
        )
    for grain, days in overrides.items():
        key = str(grain).strip().upper()
        if days is None:
            thresholds.pop(key, None)
            continue
        if isinstance(days, bool) or not isinstance(days, int) or days < 1:
            raise ValueError(
                f"{ENDED_AFTER_DAYS_ENV}[{grain!r}] must be a positive integer"
            )
        thresholds[key] = days
    return thresholds


def _as_date(value: Any) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def freshness_of(
    document: Mapping[str, Any],
    *,
    today: date,
    thresholds: Mapping[str, int],
) -> str:
    """``current`` or ``ended`` for a key its publisher emits.

    ``ended`` only when the publisher says when its newest real value was and
    that date is older than every threshold its time grains have. A publisher
    that reports no date, or a grain with no threshold, stays ``current``:
    inventing an end from an unread signal would hide a live measure.
    """
    newest = _as_date(document.get("last_value_date"))
    if newest is None:
        return "current"
    allowed = [
        thresholds[str(grain).strip().upper()]
        for grain in (document.get("valid_time_grains") or [])
        if str(grain).strip().upper() in thresholds
    ]
    if not allowed:
        return "current"
    return FRESHNESS_ENDED if (today - newest).days > max(allowed) else "current"


@dataclass(frozen=True)
class Publisher:
    schema: str
    view: str = PUBLISHER_VIEW


def discover_publishers(database_connection: Any) -> list[Publisher]:
    """Find any schema that exposes the complete standard publisher view."""
    with database_connection.cursor() as cursor:
        cursor.execute(
            """
            -- information_schema columns are the sql_identifier domain; cast to
            -- text so the driver returns a real list instead of a raw array
            -- literal string (which made every publisher look column-incomplete).
            SELECT table_schema, array_agg(column_name::text ORDER BY ordinal_position)
            FROM information_schema.columns
            WHERE table_name = %s
              AND table_schema NOT IN ('pg_catalog', 'information_schema')
            GROUP BY table_schema
            ORDER BY table_schema
            """,
            (PUBLISHER_VIEW,),
        )
        discovered = cursor.fetchall()
    required = set(REQUIRED_COLUMNS)
    return [
        Publisher(schema)
        for schema, columns in discovered
        if required.issubset(set(columns))
    ]


def _publisher_rows(database_connection: Any, publisher: Publisher) -> list[tuple]:
    """The publisher's rows: ``REQUIRED_COLUMNS``, then ``OPTIONAL_COLUMNS``."""
    statement = sql.SQL("SELECT {}, {} FROM {}.{} AS publisher").format(
        sql.SQL(", ").join(
            sql.SQL("publisher.{}").format(sql.Identifier(column))
            for column in REQUIRED_COLUMNS
        ),
        sql.SQL(", ").join(
            sql.SQL("to_jsonb(publisher) ->> {}").format(sql.Literal(column))
            for column in OPTIONAL_COLUMNS
        ),
        sql.Identifier(publisher.schema),
        sql.Identifier(publisher.view),
    )
    with database_connection.cursor() as cursor:
        cursor.execute(statement)
        return cursor.fetchall()


def content_fingerprint(documents: list[dict[str, Any]]) -> str:
    """Digest the catalog content a harvest of ``documents`` would write.

    Rows are sorted by key so the publisher view's own ordering cannot change
    the digest, and values are serialized with sorted object keys so a JSONB
    lineage blob that round-trips differently still compares equal.
    """
    canonical = sorted(
        [
            [_canonical(document.get(column)) for column in FINGERPRINTED_COLUMNS]
            for document in documents
        ],
        key=repr,
    )
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _canonical(value: Any) -> Any:
    """Render one publisher value comparably across driver representations."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, dict):
        return {str(key): _canonical(item) for key, item in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    return str(value)


def _advance_retirement(
    cursor: Any,
    source_code: str,
    published_keys: list[str],
    retirement_grace_harvests: int,
) -> int:
    """Count one harvest against every catalog key the publisher did not emit.

    Returns how many rows advanced, so a caller that wrote nothing else can
    still say what it did. Callers reach this only after successfully reading a
    non-empty publisher: a harvest that could not read the publisher must never
    count against a key, or an outage would retire a live metric.
    """
    cursor.execute(
        """
        UPDATE gold_glossary.dim_metric_catalog
           SET missing_harvest_count = missing_harvest_count + 1,
               freshness_state = CASE
                   WHEN missing_harvest_count + 1 >= %s THEN 'retired'
                   ELSE 'stale'
               END,
               harvested_at = NOW()
         WHERE source_code = %s
           AND NOT (source_object_key = ANY(%s))
        """,
        (retirement_grace_harvests, source_code, published_keys),
    )
    return cursor.rowcount


def _apply_age_states(cursor: Any, source_code: str, states: dict[str, str]) -> int:
    """Move emitted keys between ``current`` and ``ended``; return how many.

    Only a row whose state differs is written (no refresh rewrites an
    unchanged row), and only a row the publisher emits is touched: a
    ``stale`` or ``retired`` key is the retirement count's to move.
    """
    if not states:
        return 0
    execute_values(
        cursor,
        """
        UPDATE gold_glossary.dim_metric_catalog AS catalog
           SET freshness_state = computed.freshness_state,
               harvested_at = NOW()
          FROM (VALUES %s)
               AS computed (source_code, source_object_key, freshness_state)
         WHERE catalog.source_code = computed.source_code
           AND catalog.source_object_key = computed.source_object_key
           AND catalog.freshness_state IN ('current', 'ended')
           AND catalog.freshness_state <> computed.freshness_state
        """,
        [(source_code, key, state) for key, state in sorted(states.items())],
        # One page, so `rowcount` counts every row the statement moved.
        page_size=max(len(states), 1),
    )
    return cursor.rowcount


def harvest_publisher(
    connection_factory: Callable[[], Any],
    publisher: Publisher,
    *,
    retirement_grace_harvests: int = 2,
    force: bool = False,
    today: date | None = None,
    thresholds: Mapping[str, int] | None = None,
) -> int:
    """Harvest one publisher in an isolated, source-locked transaction.

    Skips without writing when the publisher has published nothing newer *and*
    says exactly what it said last time. A publisher-contract change -- a
    metric's identity, display name, units, grains, lineage, or the set of keys
    it emits -- moves no fact watermark, so the content fingerprint is what
    makes it visible; before it existed, such a change could never reach the
    catalog without an operator editing the harvest state by hand.

    A skip is not a no-op: keys the publisher no longer emits still advance
    toward retirement, so a dropped key reaches ``retired`` on ordinary
    scheduled harvests instead of requiring one forced run per grace step.

    ``force`` bypasses both guards for a deliberate re-harvest, changing
    nothing else about what is written.

    A key the publisher emits is ``current`` or, when the publisher reports
    the date of its newest real value and that date is older than its time
    grain allows, ``ended`` (``freshness_of``). The age moves with the
    calendar and not with the publisher, so a skip still moves a key between
    the two -- rewriting only the rows whose state changes.
    """
    if retirement_grace_harvests < 1:
        raise ValueError("retirement grace must be positive")
    database_connection = connection_factory()
    try:
        rows = _publisher_rows(database_connection, publisher)
        if not rows:
            database_connection.rollback()
            return 0
        documents = [
            dict(zip(REQUIRED_COLUMNS + OPTIONAL_COLUMNS, row)) for row in rows
        ]
        as_of = today or datetime.now(timezone.utc).date()
        limits = thresholds if thresholds is not None else ended_after_days()
        states = {
            str(item["source_object_key"]): freshness_of(
                item, today=as_of, thresholds=limits
            )
            for item in documents
        }
        source_codes = {str(item["source_code"]).strip().upper() for item in documents}
        versions = {str(item["publisher_contract_version"]) for item in documents}
        if len(source_codes) != 1 or len(versions) != 1:
            raise ValueError("publisher rows disagree on source or contract version")
        source_code = source_codes.pop()
        contract_version = versions.pop()
        publication_time = max(item["publication_time"] for item in documents)
        source_watermark = max(str(item["source_watermark"]) for item in documents)
        source_run_ids = {
            item["source_run_id"]
            for item in documents
            if item["source_run_id"] is not None
        }
        source_run_id = source_run_ids.pop() if len(source_run_ids) == 1 else None
        fingerprint = content_fingerprint(documents)
        keys = [str(item["source_object_key"]) for item in documents]

        with database_connection.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (f"gold_glossary.harvest:{source_code}",),
            )
            cursor.execute(
                """
                SELECT last_publication_time, last_content_fingerprint
                FROM gold_glossary.publisher_harvest_state
                WHERE source_code = %s AND status = 'success'
                """,
                (source_code,),
            )
            prior = cursor.fetchone()
            # A NULL stored fingerprint means "never recorded" -- every row
            # predating the fingerprint column -- and must harvest, not skip.
            nothing_newer = (
                prior is not None
                and prior[0] is not None
                and prior[0] >= publication_time
            )
            same_content = (
                prior is not None and prior[1] is not None and prior[1] == fingerprint
            )
            if nothing_newer and same_content and not force:
                # The catalog content is unchanged, so nothing is upserted --
                # but a key this publisher has stopped emitting must still count
                # down its retirement grace, or a dropped key would sit 'stale'
                # forever waiting for an unrelated republication.
                retired = _advance_retirement(
                    cursor, source_code, keys, retirement_grace_harvests
                )
                moved = _apply_age_states(cursor, source_code, states)
                database_connection.commit()
                if retired or moved:
                    logger.info(
                        "harvest_publisher: %s unchanged; advanced retirement "
                        "for %d absent key(s); %d key(s) changed between "
                        "current and ended",
                        source_code,
                        retired,
                        moved,
                    )
                return 0
            if force:
                logger.info(
                    "harvest_publisher: %s forced; bypassing the publication-"
                    "time and fingerprint guards",
                    source_code,
                )
            first = documents[0]
            cursor.execute(
                """
                INSERT INTO gold_glossary.dim_source_system (
                    source_code, source_name, source_type, reference_url
                ) VALUES (%s, %s, %s, %s)
                ON CONFLICT (source_code) DO UPDATE SET
                    source_name = EXCLUDED.source_name,
                    source_type = EXCLUDED.source_type,
                    reference_url = EXCLUDED.reference_url,
                    last_harvested_at = NOW()
                """,
                (
                    source_code,
                    first["source_name"],
                    first["source_type"],
                    first["reference_url"],
                ),
            )
            cursor.execute(
                """
                INSERT INTO gold_glossary.publisher_registry (
                    source_code, publisher_schema, publisher_view,
                    publisher_contract_version, discovery_status,
                    last_discovered_at, last_error
                ) VALUES (%s, %s, %s, %s, 'active', NOW(), NULL)
                ON CONFLICT (source_code) DO UPDATE SET
                    publisher_schema = EXCLUDED.publisher_schema,
                    publisher_view = EXCLUDED.publisher_view,
                    publisher_contract_version = EXCLUDED.publisher_contract_version,
                    discovery_status = 'active',
                    last_discovered_at = NOW(),
                    last_error = NULL
                """,
                (source_code, publisher.schema, publisher.view, contract_version),
            )
            records = [
                (
                    f"{source_code}:{item['source_object_key']}",
                    source_code,
                    item["source_object_type"],
                    item["source_object_key"],
                    item["metric_display_name"],
                    item["units"],
                    item["measure_kind"],
                    item["valid_geo_grains"] or [],
                    item["valid_time_grains"] or [],
                    item["aggregation_characteristic"],
                    Json(item["physical_lineage"] or {}),
                    contract_version,
                    item["source_watermark"],
                    str(item["source_run_id"]) if item["source_run_id"] else None,
                    item["publication_time"],
                    states[str(item["source_object_key"])],
                )
                for item in documents
            ]
            execute_values(
                cursor,
                """
                INSERT INTO gold_glossary.dim_metric_catalog (
                    metric_code, source_code, source_object_type,
                    source_object_key, metric_display_name, units, measure_kind,
                    valid_geo_grains, valid_time_grains,
                    aggregation_characteristic, physical_lineage,
                    publisher_contract_version, source_watermark,
                    source_run_id, publication_time, freshness_state
                ) VALUES %s
                ON CONFLICT (metric_code) DO UPDATE SET
                    source_object_type = EXCLUDED.source_object_type,
                    source_object_key = EXCLUDED.source_object_key,
                    metric_display_name = EXCLUDED.metric_display_name,
                    units = EXCLUDED.units,
                    measure_kind = EXCLUDED.measure_kind,
                    valid_geo_grains = EXCLUDED.valid_geo_grains,
                    valid_time_grains = EXCLUDED.valid_time_grains,
                    aggregation_characteristic = EXCLUDED.aggregation_characteristic,
                    physical_lineage = EXCLUDED.physical_lineage,
                    publisher_contract_version = EXCLUDED.publisher_contract_version,
                    source_watermark = EXCLUDED.source_watermark,
                    source_run_id = EXCLUDED.source_run_id,
                    publication_time = EXCLUDED.publication_time,
                    harvested_at = NOW(),
                    freshness_state = EXCLUDED.freshness_state,
                    missing_harvest_count = 0
                """,
                records,
            )
            _advance_retirement(cursor, source_code, keys, retirement_grace_harvests)
            cursor.execute(
                """
                INSERT INTO gold_glossary.publisher_harvest_state (
                    source_code, publisher_contract_version,
                    last_source_watermark, last_source_run_id,
                    last_publication_time, last_content_fingerprint,
                    last_harvest_forced, last_harvest_started_at,
                    last_harvest_completed_at, status, last_error
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, NOW(), NOW(), 'success', NULL)
                ON CONFLICT (source_code) DO UPDATE SET
                    publisher_contract_version = EXCLUDED.publisher_contract_version,
                    last_source_watermark = EXCLUDED.last_source_watermark,
                    last_source_run_id = EXCLUDED.last_source_run_id,
                    last_publication_time = EXCLUDED.last_publication_time,
                    last_content_fingerprint = EXCLUDED.last_content_fingerprint,
                    last_harvest_forced = EXCLUDED.last_harvest_forced,
                    last_harvest_completed_at = NOW(),
                    status = 'success',
                    last_error = NULL
                """,
                (
                    source_code,
                    contract_version,
                    source_watermark,
                    str(source_run_id) if source_run_id else None,
                    publication_time,
                    fingerprint,
                    force,
                ),
            )
        database_connection.commit()
        return len(records)
    except BaseException:
        database_connection.rollback()
        raise
    finally:
        database_connection.close()


def reconciliation_arguments(conf: Any) -> dict[str, Any]:
    """Read an operator's reconciliation request out of a DAG run conf.

    Lives here rather than in the DAG so it is testable without importing
    Airflow. Both keys are absent from every scheduled run, so the default is
    always the ordinary incremental reconciliation.

    - ``force``: re-harvest even where the publisher published nothing newer
      and says exactly what it said last time.
    - ``schemas``: limit the run to named publisher schemas, so a repair does
      not rewrite every source's catalog.
    """
    mapping = conf if isinstance(conf, dict) else {}
    schemas = mapping.get("schemas")
    if isinstance(schemas, str):
        raise ValueError("schemas must be a list of publisher schemas, not a string")
    return {
        "force": bool(mapping.get("force", False)),
        "schemas": [str(schema) for schema in schemas] if schemas else None,
    }


def harvest_all_publishers(
    connection_factory: Callable[[], Any],
    *,
    force: bool = False,
    schemas: Collection[str] | None = None,
) -> dict[str, int | str]:
    """Refresh valid publishers independently; one failure cannot roll back another.

    ``force`` re-harvests even where nothing changed, and ``schemas`` narrows
    the run to named publisher schemas, so a repair can target one source
    without rewriting every catalog.
    """
    discovery_connection = connection_factory()
    try:
        publishers = discover_publishers(discovery_connection)
    finally:
        discovery_connection.close()
    if schemas is not None:
        wanted = {str(schema) for schema in schemas}
        unknown = wanted - {publisher.schema for publisher in publishers}
        if unknown:
            raise ValueError(
                f"no publisher view found for schema(s): {sorted(unknown)}"
            )
        publishers = [
            publisher for publisher in publishers if publisher.schema in wanted
        ]
    results: dict[str, int | str] = {}
    for publisher in publishers:
        try:
            results[publisher.schema] = harvest_publisher(
                connection_factory, publisher, force=force
            )
        except BaseException as error:
            results[publisher.schema] = sanitize_error_message(error)
    return results


def emit_publisher_ready(
    connection_factory: Callable[[], Any],
    *,
    source_code: str,
    publisher_contract_version: str,
    source_watermark: str,
    publication_time: datetime,
    source_run_id: UUID | None = None,
    requeue: bool = False,
) -> UUID:
    """Append an idempotent durable event after source-gold publication commits.

    A later publication of the same release is fresh work. A duplicate
    or older delivery leaves the event alone unless explicitly requeued.
    ``requeue`` sets an already processed event for this watermark pending
    again, as migration 029 does by hand: for a publication that changes
    what the publisher says (a newly loaded line) without moving its
    watermark. The harvest's content fingerprint then sees the change; an
    unchanged publisher is skipped as before.
    """
    event_id = uuid4()
    database_connection = connection_factory()
    try:
        with database_connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO control.publisher_ready_event AS prior (
                    event_id, source_code, publisher_contract_version,
                    source_watermark, source_run_id, publication_time
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (
                    source_code, publisher_contract_version, source_watermark
                ) DO UPDATE SET
                    status = 'pending', available_at = NOW(),
                    claimed_at = NULL, processed_at = NULL, last_error = NULL,
                    publication_time = GREATEST(prior.publication_time, EXCLUDED.publication_time),
                    source_run_id = CASE WHEN EXCLUDED.publication_time > prior.publication_time
                                         THEN EXCLUDED.source_run_id ELSE prior.source_run_id END
                WHERE EXCLUDED.publication_time > prior.publication_time OR %s
                """,
                (
                    str(event_id),
                    source_code.strip().upper(),
                    publisher_contract_version,
                    source_watermark,
                    str(source_run_id) if source_run_id else None,
                    publication_time,
                    requeue,
                ),
            )
        database_connection.commit()
    except BaseException:
        database_connection.rollback()
        raise
    finally:
        database_connection.close()
    return event_id


def emit_latest_publisher_ready(
    connection_factory: Callable[[], Any],
    *,
    publisher_schema: str,
    requeue: bool = False,
) -> UUID | None:
    """Read a source-owned publisher watermark and append its outbox event."""
    database_connection = connection_factory()
    try:
        statement = sql.SQL(
            """
            SELECT source_code, publisher_contract_version, source_watermark,
                   source_run_id, publication_time
            FROM {}.{}
            ORDER BY publication_time DESC, source_watermark DESC
            LIMIT 1
            """
        ).format(sql.Identifier(publisher_schema), sql.Identifier(PUBLISHER_VIEW))
        with database_connection.cursor() as cursor:
            cursor.execute(statement)
            row = cursor.fetchone()
    finally:
        database_connection.close()
    if row is None:
        return None
    return emit_publisher_ready(
        connection_factory,
        source_code=row[0],
        publisher_contract_version=row[1],
        source_watermark=row[2],
        source_run_id=row[3],
        publication_time=row[4],
        requeue=requeue,
    )


def _publisher_of(
    connection_factory: Callable[[], Any],
    candidates: list[Publisher],
    source_code: str,
) -> Publisher | None:
    """The discovered publisher whose own rows name ``source_code``, if one does."""
    connection = connection_factory()
    try:
        for item in candidates:
            statement = sql.SQL(
                "SELECT 1 FROM {}.{} WHERE source_code = %s LIMIT 1"
            ).format(sql.Identifier(item.schema), sql.Identifier(item.view))
            with connection.cursor() as cursor:
                cursor.execute(statement, (source_code,))
                if cursor.fetchone() is not None:
                    return item
    finally:
        connection.close()
    return None


#: Names the advisory lock that says a harvest of events is alive. Each
#: `process_pending_events` holds it shared, on its claim connection, until
#: it returns. A harvest that is killed loses that connection, and with it
#: the lock.
HARVEST_LOCK = "glossary.process_pending_events"


def process_pending_events(
    connection_factory: Callable[[], Any], *, limit: int = 50
) -> int:
    """Claim pending events and harvest only their named publishers.

    An event left `processing` by a harvest that was killed is claimed again,
    but only when no harvest is alive: nothing else would ever move it on,
    and `analytics_export --wait-current` would wait on it for good. "No
    harvest is alive" is a fact, not a guess from the claim's age (one
    refresh has taken 40 minutes): every harvest holds `HARVEST_LOCK` shared
    while it works, so the lock can be had exclusively only when none does.
    """
    if limit < 1:
        raise ValueError("event limit must be positive")
    database_connection = connection_factory()
    try:
        return _process_pending_events(database_connection, connection_factory, limit)
    finally:
        # Ends the session, and so releases the lock.
        database_connection.close()


def _process_pending_events(
    database_connection: Any, connection_factory: Callable[[], Any], limit: int
) -> int:
    with database_connection.cursor() as cursor:
        cursor.execute("SELECT pg_try_advisory_lock(hashtext(%s))", (HARVEST_LOCK,))
        alone = bool(cursor.fetchone()[0])
        # Shared from here to the end of the run. Another harvest's shared
        # request waits while this one is alone and claiming.
        cursor.execute("SELECT pg_advisory_lock_shared(hashtext(%s))", (HARVEST_LOCK,))
        cursor.execute(
            """
            SELECT event_id, source_code, publication_time
            FROM control.publisher_ready_event
            WHERE (status IN ('pending', 'failed') OR (%s AND status = 'processing'))
              AND available_at <= NOW()
            ORDER BY created_at
            FOR UPDATE SKIP LOCKED
            LIMIT %s
            """,
            (alone, limit),
        )
        events = cursor.fetchall()
        event_ids = [str(row[0]) for row in events]
        if event_ids:
            cursor.execute(
                """
                UPDATE control.publisher_ready_event
                   SET status = 'processing', claimed_at = NOW(),
                       attempt_count = attempt_count + 1
                 WHERE event_id = ANY(%s::UUID[])
                """,
                (event_ids,),
            )
    # Session-level locks outlive the commit.
    database_connection.commit()
    if alone:
        # Only now may another harvest start claiming: released any earlier,
        # it could claim a pending event and commit before the query above
        # ran, and that live claim would be taken as an abandoned one. The
        # shared hold stays and keeps any later harvest from being alone.
        with database_connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_unlock(hashtext(%s))", (HARVEST_LOCK,))
        database_connection.commit()

    processed = 0
    # A reread can requeue the same row after the claim commits. Neither
    # completion nor failure of that old claim may consume the new work.
    for event_id, source_code, claimed_publication in events:
        lookup = connection_factory()
        try:
            with lookup.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT publisher_schema, publisher_view
                    FROM gold_glossary.publisher_registry
                    WHERE source_code = %s AND discovery_status = 'active'
                    """,
                    (source_code,),
                )
                registry = cursor.fetchone()
        finally:
            lookup.close()
        if registry is None:
            discovery = connection_factory()
            try:
                candidates = discover_publishers(discovery)
            finally:
                discovery.close()
            candidate = next(
                (
                    item
                    for item in candidates
                    if item.schema.lower().endswith(str(source_code).lower())
                ),
                None,
            )
            if candidate is None:
                # A schema need not spell its source code (`gold_census_sae`
                # publishes CENSUS_SAIPE_SAHIE), so ask each publisher what it
                # publishes rather than guessing from its name.
                candidate = _publisher_of(connection_factory, candidates, source_code)
        else:
            candidate = Publisher(registry[0], registry[1])
        event_connection = connection_factory()
        try:
            if candidate is None:
                raise LookupError(f"publisher not found for {source_code}")
            harvest_publisher(connection_factory, candidate)
            with event_connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE control.publisher_ready_event
                       SET status = 'processed', processed_at = NOW(), last_error = NULL
                     WHERE event_id = %s AND status = 'processing'
                       AND publication_time = %s
                    """,
                    (str(event_id), claimed_publication),
                )
            event_connection.commit()
            processed += 1
        except BaseException as error:
            event_connection.rollback()
            with event_connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE control.publisher_ready_event
                       SET status = 'failed', last_error = %s
                     WHERE event_id = %s AND status = 'processing'
                       AND publication_time = %s
                    """,
                    (sanitize_error_message(error), str(event_id), claimed_publication),
                )
            event_connection.commit()
        finally:
            event_connection.close()
    return processed
