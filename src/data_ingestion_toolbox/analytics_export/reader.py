"""Gold as the export reads it from Postgres: read-only, one snapshot per dataset.

Connect with the gold-only login. Every statement here is a `SELECT` or a
`COPY ... TO STDOUT`; the transaction is opened `REPEATABLE READ READ ONLY`,
so a partition's rows and the figures they are checked against are one view
of gold even while a load is publishing.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg2
from psycopg2 import extensions, sql

from data_ingestion_toolbox.analytics_export.decimals import (
    decimal_type,
    declared_size,
    sized_decimal,
)
from data_ingestion_toolbox.analytics_export.registry import (
    DEFAULT_DECIMAL,
    PERIOD_YEAR,
    Dataset,
)

Column = tuple[str, str]

LOGGER = logging.getLogger(__name__)

#: Postgres type OID -> DuckDB type. Anything else (arrays, jsonb, enums) is
#: carried as the text Postgres prints.
_DUCKDB_TYPES = {
    16: "BOOLEAN",
    20: "BIGINT",
    21: "SMALLINT",
    23: "INTEGER",
    700: "FLOAT",
    701: "DOUBLE",
    1082: "DATE",
    1114: "TIMESTAMP",
    1184: "TIMESTAMPTZ",
    2950: "UUID",
}
_NUMERIC_OID = 1700
PUBLISHER_VIEW = "metric_publisher"

#: 15 minutes. The longest single read measured is one ACS partition: all of
#: Wisconsin's 2023 ACS took 57 s on OFFICE_LAB (2026-12-12). 0 turns it off.
DEFAULT_STATEMENT_TIMEOUT_MS = 15 * 60 * 1000

#: Each publisher's newest row, as `glossary_harvest` copied it: the rows the
#: publisher still emits (`current` or `ended`), ordered as
#: `_read_publisher_state` orders the view itself.
_CATALOG_STATES = """
SELECT DISTINCT ON (physical_lineage ->> 'schema')
       physical_lineage ->> 'schema', source_watermark, publication_time
FROM gold_glossary.dim_metric_catalog
WHERE freshness_state IN ('current', 'ended')
  AND physical_lineage ->> 'schema' IS NOT NULL
ORDER BY physical_lineage ->> 'schema',
         publication_time DESC, source_watermark DESC
"""


class PostgresGoldReader:
    """Reads gold relations through one read-only connection."""

    def __init__(
        self,
        connection_factory: Callable[[], Any],
        *,
        statement_timeout_ms: int = DEFAULT_STATEMENT_TIMEOUT_MS,
        live_publication_state: bool = False,
    ) -> None:
        self._connection_factory = connection_factory
        self._statement_timeout_ms = int(statement_timeout_ms)
        # True: each source's own `metric_publisher` view, which a load
        # moves in the same transaction as its rows. False: the glossary's
        # copy, one cheap query, which lags until `glossary_harvest` runs.
        self._live_publication_state = bool(live_publication_state)
        self._connection: Any = None
        # One read of each source's publication state per run. A publisher
        # view aggregates over the source's facts (48 s for govfin on
        # OFFICE_LAB, 2026-12-12) and a source has several datasets. A
        # publication landing mid-run is seen by the next run: the state
        # kept here can only be older than the rows read, never newer.
        self._publisher_states: dict[str, tuple[str | None, str | None] | None] = {}
        self._catalog_states: dict[str, tuple[str | None, str | None]] | None = None
        self._live_states: dict[str, tuple[str | None, str | None] | None] = {}

    def begin(self) -> None:
        self._connection = self._connection_factory()
        self._connection.set_session(
            isolation_level=extensions.ISOLATION_LEVEL_REPEATABLE_READ,
            readonly=True,
        )
        with self._connection.cursor() as cursor:
            cursor.execute("SET LOCAL TIME ZONE 'UTC'")
            cursor.execute("SET LOCAL application_name = 'analytics_export'")
            # One slow view must not hold the run: a statement past this is
            # cancelled by Postgres and that dataset fails (`keep_going`).
            cursor.execute(
                "SET LOCAL statement_timeout = %s", (self._statement_timeout_ms,)
            )
            # No parallel plans. A parallel hash join keeps its hash table
            # in shared memory (/dev/shm), sized from work_mem for every
            # worker, and the Postgres container's /dev/shm is small
            # (ANALYTICS_PG_SHM_SIZE). `fbi.observations_history` failed
            # every hour from 2026-12-15 with DiskFull while resizing a
            # shared memory segment. A serial plan keeps its hash in the
            # backend's own memory and spills to disk.
            # COPY streams through one backend anyway, so the export loses
            # little, and the loads and the site keep the parallel workers.
            cursor.execute("SET LOCAL max_parallel_workers_per_gather = 0")

    def end(self) -> None:
        """Close the dataset's transaction. A connection the server already
        closed (2026-12-28: the stack stopped under the export) cannot roll
        back; that is not a second error, and raising it here would hide the
        first one and stop a `keep_going` run before its catalog is built."""
        if self._connection is not None:
            try:
                self._connection.rollback()
            except (psycopg2.InterfaceError, psycopg2.OperationalError) as error:
                LOGGER.warning("rollback on a closed connection: %s", error)
            finally:
                try:
                    self._connection.close()
                except psycopg2.Error:
                    pass
                self._connection = None

    def publisher_state(self, schema: str) -> tuple[str | None, str | None] | None:
        """The newest (watermark, publication time) a source has published.

        Read from the glossary's copy of every publisher (one small table,
        one query for all sources) rather than from each `metric_publisher`
        view, which aggregates over the source's facts: 38 of them took
        358 s on OFFICE_LAB, 2026-12-12. The copy is the same rows, taken
        by `glossary_harvest` within minutes of a publication and by the
        nightly reconciliation; a source it has not taken yet is read from
        its view. Either way the pair is the newest row's, so the two agree
        once the harvest has run.

        Until then the copy is older than the view, and a reread can leave
        it older for good. The FBI loader does emit a publisher-ready event,
        from the command line as well (`return_a/load.py`), but the event is
        keyed by watermark and inserted with `ON CONFLICT DO NOTHING`: a
        reread of the same release (watermark 2026-12-15) queues nothing,
        and a stack stopped after the load never runs the nightly
        reconciliation either. On 2026-12-28 the reread published again (its
        `publish` stamps the load's time) while the copy still said
        2026-12-15, and a normal export skipped every FBI dataset as
        unpublished. With
        `live_publication_state` the view is read instead (one query per
        source, cached for the run), as the command line does by default.
        """
        if schema in self._publisher_states:
            return self._publisher_states[schema]
        if self._live_publication_state:
            state = self.live_publisher_state(schema)
            self._publisher_states[schema] = state
            return state
        if self._catalog_states is None:
            self._catalog_states = self._read_catalog_states()
        state = self._catalog_states.get(schema)
        if state is None:
            state = self._read_publisher_state(schema)
        self._publisher_states[schema] = state
        return state

    def live_publisher_state(self, schema: str) -> tuple[str | None, str | None] | None:
        """The pair from the source's own `metric_publisher` view, read once
        per run. The export asks for it when the glossary's copy is older
        than what a dataset was last exported with."""
        if schema not in self._live_states:
            self._live_states[schema] = self._read_publisher_state(schema)
        return self._live_states[schema]

    def _read_catalog_states(self) -> dict[str, tuple[str | None, str | None]]:
        with self._connection.cursor() as cursor:
            cursor.execute(_CATALOG_STATES)
            rows = cursor.fetchall()
        return {
            schema: (
                None if watermark is None else str(watermark),
                None if published is None else published.isoformat(),
            )
            for schema, watermark, published in rows
        }

    def _read_publisher_state(
        self, schema: str
    ) -> tuple[str | None, str | None] | None:
        statement = sql.SQL(
            "SELECT source_watermark, publication_time FROM {}.{} "
            "ORDER BY publication_time DESC, source_watermark DESC LIMIT 1"
        ).format(sql.Identifier(schema), sql.Identifier(PUBLISHER_VIEW))
        with self._connection.cursor() as cursor:
            cursor.execute(statement)
            row = cursor.fetchone()
        if row is None:
            return None
        watermark, published = row
        return (
            None if watermark is None else str(watermark),
            None if published is None else published.isoformat(),
        )

    def columns(
        self, dataset: Dataset, only: Mapping[str, str] | None = None
    ) -> list[Column]:
        with self._connection.cursor() as cursor:
            cursor.execute(
                sql.SQL("SELECT * FROM {} LIMIT 0").format(_relation(dataset))
            )
            described = cursor.description
        columns: list[Column] = []
        unmeasured: list[str] = []
        for item in described:
            if item.name in dataset.exclude_columns:
                continue
            if item.type_code != _NUMERIC_OID:
                kind = _DUCKDB_TYPES.get(item.type_code, "VARCHAR")
            elif item.name in dataset.doubles:
                kind = "DOUBLE"
            elif item.name in dataset.decimals:
                kind = decimal_type(*dataset.decimals[item.name])
            elif declared_size(item.precision, item.scale):
                kind = decimal_type(item.precision, item.scale)
            else:
                # `numeric` with no precision: Postgres reports 65535 for
                # both, which is not a size. Measure what the values need.
                kind = ""
                unmeasured.append(item.name)
            columns.append((item.name, kind))
        if dataset.year_of:
            if any(name == PERIOD_YEAR for name, _ in columns):
                raise ValueError(f"{dataset.relation} already has {PERIOD_YEAR}")
            columns.append((PERIOD_YEAR, "INTEGER"))
        measured = self._measure(dataset, unmeasured, only or {})
        return [(name, kind or measured[name]) for name, kind in columns]

    def _measure(
        self, dataset: Dataset, names: Sequence[str], only: Mapping[str, str]
    ) -> dict[str, str]:
        """The decimal type each unsized `numeric` column needs, from the
        values the run will read: the most digits before and after the
        point. One scan of those columns."""
        if not names:
            return {}
        selected = sql.SQL(", ").join(
            sql.SQL("max(length(trunc(abs({c}))::text)), max(min_scale({c}))").format(
                c=sql.Identifier(name)
            )
            for name in names
        )
        # An untyped literal takes the column's type, so a limit on the
        # year still prunes the table's yearly partitions.
        statement = sql.SQL("SELECT {} FROM {} WHERE {}").format(
            selected, _relation(dataset), _where(dataset, only)
        )
        with self._connection.cursor() as cursor:
            cursor.execute(statement)
            row = cursor.fetchone()
        measured: dict[str, str] = {}
        for index, name in enumerate(names):
            whole, scale = row[2 * index], row[2 * index + 1]
            if whole is None or scale is None:
                measured[name] = decimal_type(*DEFAULT_DECIMAL)
                continue
            try:
                measured[name] = sized_decimal(int(whole), int(scale))
            except ValueError as error:
                raise ValueError(
                    f"{dataset.key}: column {name} {error}. If it holds "
                    "floating-point results, name it in the entry's `doubles`."
                ) from None
        return measured

    def partitions(self, dataset: Dataset) -> list[dict[str, Any]]:
        if not dataset.partition_by:
            return [{}]
        names = sql.SQL(", ").join(
            _expression(dataset, name) for name in dataset.partition_by
        )
        statement = (
            sql.SQL(dataset.partition_query)
            if dataset.partition_query
            else sql.SQL("SELECT DISTINCT {} FROM {} ORDER BY {}").format(
                names,
                _relation(dataset),
                sql.SQL(", ").join(
                    sql.SQL(str(index + 1))
                    for index in range(len(dataset.partition_by))
                ),
            )
        )
        with self._connection.cursor() as cursor:
            cursor.execute(statement)
            return [dict(zip(dataset.partition_by, row)) for row in cursor.fetchall()]

    def write_csv(
        self,
        dataset: Dataset,
        columns: Sequence[Column],
        keys: Mapping[str, Any],
        path: Path,
    ) -> None:
        selected = sql.SQL(", ").join(
            sql.SQL("{} AS {}").format(_expression(dataset, name), sql.Identifier(name))
            for name, _ in columns
        )
        statement = sql.SQL(
            "COPY (SELECT {} FROM {} WHERE {}) TO STDOUT WITH (FORMAT csv, HEADER true)"
        ).format(selected, _relation(dataset), _where(dataset, keys))
        with self._connection.cursor() as cursor, open(path, "wb") as handle:
            cursor.copy_expert(statement.as_string(self._connection), handle)

    def figures(
        self,
        dataset: Dataset,
        exact_columns: Sequence[str],
        keys: Mapping[str, Any],
    ) -> tuple[int, dict[str, Decimal | None]]:
        sums = [
            sql.SQL("sum({})::text").format(_expression(dataset, name))
            for name in exact_columns
        ]
        statement = sql.SQL("SELECT {} FROM {} WHERE {}").format(
            sql.SQL(", ").join([sql.SQL("count(*)"), *sums]),
            _relation(dataset),
            _where(dataset, keys),
        )
        with self._connection.cursor() as cursor:
            cursor.execute(statement)
            row = cursor.fetchone()
        return int(row[0]), {
            name: None if text is None else Decimal(text)
            for name, text in zip(exact_columns, row[1:])
        }


def _relation(dataset: Dataset) -> sql.Composed:
    schema, _, relation = dataset.relation.partition(".")
    return sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(relation))


def _expression(dataset: Dataset, name: str) -> sql.Composable:
    """A column as the export reads it: itself, or for `period_year` the
    calendar year of the date it is computed from."""
    if name == PERIOD_YEAR and dataset.year_of:
        return sql.SQL("extract(year FROM {})::integer").format(
            sql.Identifier(dataset.year_of)
        )
    return sql.Identifier(name)


def _where(dataset: Dataset, keys: Mapping[str, Any]) -> sql.Composable:
    if not keys:
        return sql.SQL("true")
    # `=` and `IS NULL`, not `IS NOT DISTINCT FROM`: the planner prunes
    # partitions and uses indexes only for the former. A computed year is
    # a range on its date for the same reason.
    conditions = []
    for name, value in keys.items():
        if name == PERIOD_YEAR and dataset.year_of:
            date = sql.Identifier(dataset.year_of)
            if value is None:
                conditions.append(sql.SQL("{} IS NULL").format(date))
                continue
            year = int(value)
            conditions.append(
                sql.SQL(
                    "{date} >= make_date({y}, 1, 1) AND {date} < make_date({n}, 1, 1)"
                ).format(date=date, y=sql.Literal(year), n=sql.Literal(year + 1))
            )
        elif value is None:
            conditions.append(sql.SQL("{} IS NULL").format(sql.Identifier(name)))
        else:
            conditions.append(
                sql.SQL("{} = {}").format(sql.Identifier(name), sql.Literal(value))
            )
    return sql.SQL(" AND ").join(conditions)
