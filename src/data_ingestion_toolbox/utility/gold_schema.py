"""Shared helpers for subject-scoped gold schema bootstrap."""

from __future__ import annotations

import copy
import hashlib
import logging
import pathlib
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, timedelta
from typing import TYPE_CHECKING, Any

from .warehouse_manifest import (
    assets_for_files,
    assets_recorded_current,
    record_task_applied_assets,
)

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class GrainStep:
    """One committed part of a year chunk: the served grains it rewrites.

    A source whose year holds grains of very different size (ACS: a place year
    is ten times its counties) refreshes the year one step at a time, each in
    its own transaction under its own timeout, so the small grains readers ask
    for most are never held behind the large one.
    """

    name: str
    geo_levels: tuple[str, ...]
    statement_timeout: str
    #: Published one state per session, `step_workers` sessions at once, when
    #: the source declares `state_list_sql`: the grain's rows are state-scoped
    #: (a tract or a place lies in one state), so the sessions never touch the
    #: same row.
    by_state: bool = False


@dataclass(frozen=True)
class ServingRefreshChunkConfig:
    """Trusted SQL configuration for a source-specific annual serving refresh."""

    source_code: str
    log_label: str
    report_table: str
    report_date_column: str
    #: Plans the years whose silver rows moved past the source watermark.
    #: Takes the watermark as its one parameter. This is what every scheduled
    #: run uses.
    changed_chunks_sql: str
    report_procedure: str
    latest_procedure: str
    statement_timeout: str
    #: Plans every year the source could serve, with no watermark predicate and
    #: no parameters.
    #:
    #: A change to what a served row *says* rather than what it is worth -- a
    #: metric identity, a vocabulary, units, a new served column -- moves no
    #: silver watermark, so ``changed_chunks_sql`` skips exactly the years that
    #: most need rewriting. This is the plan a forced re-serve uses instead.
    #: It spans the reporting relation as well as silver, so a year silver no
    #: longer carries is still visited and its orphaned served rows deleted.
    all_chunks_sql: str = ""
    #: Statement timeout for a forced chunk, which rewrites every row in the
    #: year rather than the changed subset.
    full_statement_timeout: str = ""
    #: The relation ``latest_procedure`` writes. Named here only so the chunk
    #: driver can ``ANALYZE`` it beside the report table: the refresh is a
    #: delete-and-reinsert per year, which leaves the planner's statistics
    #: describing the rows that used to be there (DB-048). Empty means "do not
    #: analyse a latest relation", which is what a source serving a view
    #: rather than a table wants.
    latest_table: str = ""
    #: When set, each year chunk is refreshed as these steps in order, and
    #: ``report_procedure`` takes the step's grains as a third argument. The
    #: chunk's checkpoint completes only when every step has.
    grain_steps: tuple[GrainStep, ...] = ()
    #: Whether a grain step has anything to publish: a query taking the
    #: named parameters `year`, `geo_levels` (the step's grains) and `since`
    #: (the chunk's last completed refresh),
    #: answering one row whose single column is true when silver changed any
    #: of those grains in that year since then. Empty means "always publish".
    #: It must answer true whenever it cannot tell (skip-unchanged-grains).
    step_changed_sql: str = ""
    #: Whether silver holds publishable rows for a chunk: a query taking the
    #: chunk's start and end dates and answering one boolean. A chunk that
    #: served no report rows while this answers true fails instead of being
    #: checkpointed complete: the 1990 census's first serve dropped all 1.67M
    #: silver rows (no gold dimension rows for its datasets) and recorded the
    #: year as served. Empty means "do not check".
    silver_rows_sql: str = ""
    #: The states a `by_state` step is published for, one row each; no
    #: parameters. Empty means "never split by state".
    state_list_sql: str = ""
    #: How many states of a `by_state` step publish at once.
    step_workers: int = 1
    #: How many served rows of a year (`%(start)s` to `%(end)s`) at the step's
    #: `%(geo_levels)s` carry no state. Any such row is outside every state's
    #: session, so the step is then published whole instead.
    stateless_rows_sql: str = ""
    #: Which states of a `by_state` step have anything to publish: a query
    #: taking the same named parameters as ``step_changed_sql`` and answering
    #: one row of two columns -- the states changed since `since` (NULL when
    #: it cannot tell per state, which publishes every state) and every state
    #: it knows about. A state it does not know about is published, so the
    #: answer can only ever skip a state it has evidence is unchanged. Empty
    #: means "publish every state of a step that has changes".
    #:
    #: Without it a change to one state's tracts re-published every state's:
    #: the 2024 tract step deleted and re-inserted all ~157k tract rows of each
    #: state, and its ~157k latest rows, about 450 seconds a state (2026-11-06).
    state_changed_sql: str = ""


@dataclass(frozen=True, order=True)
class DateShard:
    """Inclusive date range used by a deterministic gold refresh shard."""

    start: date
    end: date


def _compute_ddl_hash(ddl_files: list[pathlib.Path]) -> str:
    digest = hashlib.sha256()
    for ddl_file in ddl_files:
        digest.update(str(ddl_file.name).encode("utf-8"))
        digest.update(b"\0")
        digest.update(ddl_file.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def build_month_shards(window_start: date, window_end: date) -> list[DateShard]:
    """Partition an inclusive date window into ordered calendar-month shards."""
    if window_start > window_end:
        raise ValueError("window_start must be less than or equal to window_end")

    shards: list[DateShard] = []
    cursor = window_start
    while cursor <= window_end:
        next_month = (
            date(cursor.year + 1, 1, 1)
            if cursor.month == 12
            else date(cursor.year, cursor.month + 1, 1)
        )
        shard_end = min(window_end, next_month - timedelta(days=1))
        shards.append(DateShard(start=cursor, end=shard_end))
        cursor = shard_end + timedelta(days=1)
    return shards


#: The component name each source's relation DDL is recorded under in
#: `control.schema_migration_state`, in one place rather than seven.
#:
#: The relation records exactly these: a content hash of one source's DDL
#: files, written by `ensure_gold_schema_from_files` when it applies them. It
#: records no bootstrap-manifest asset, and exactly one other writer --
#: `warehouse_manifest.apply_manifest`, which records one row per manifest
#: asset and is told apart by that id (DB-049, DQ-014).
#:
#: The values keep the `gold_ddl_` prefix they shipped with, and it is a
#: persisted key rather than a description: it names rows that already exist
#: in `control.schema_migration_state` on every running warehouse, so
#: renaming one orphans its row and re-applies that source's DDL once for
#: nothing. CDC, FBI and USDA NASS apply their silver DDL through the same
#: task, which is why the mapping itself is no longer named for gold.
SOURCE_SCHEMA_COMPONENTS: dict[str, str] = {
    "BLS": "gold_ddl_bls",
    "CDC": "gold_ddl_cdc",
    "CENSUS_ACS": "gold_ddl_acs",
    "CENSUS_PEP": "gold_ddl_pep",
    "CENSUS_SAIPE_SAHIE": "gold_ddl_census_sae",
    "CENSUS_DECENNIAL": "gold_ddl_census_decennial",
    "CMS_LTC": "gold_ddl_cms_ltc",
    "NCES_IPEDS": "gold_ddl_nces_ipeds",
    "HHS_HOSPITAL_CAPACITY": "gold_ddl_hhs_hospital_capacity",
    "CDC_COVID_CASES": "gold_ddl_cdc_covid_cases",
    "CDC_ILINET": "gold_ddl_cdc_ilinet",
    "VEHICLE_REGISTRATIONS": "gold_ddl_vehicle_registrations",
    "RELIGION_CENSUS": "gold_ddl_religion_census",
    "CMS_MARKETPLACE": "gold_ddl_cms_marketplace",
    "AHRQ_MEPS_IC": "gold_ddl_ahrq_meps_ic",
    "BLS_ATUS": "gold_ddl_bls_atus",
    "NYFED_HHDC": "gold_ddl_nyfed_hhdc",
    "CDC_INJURY_DEATHS": "gold_ddl_cdc_injury_deaths",
    "CENSUS_GOVFIN": "gold_ddl_census_govfin",
    "FBI_UCR": "gold_ddl_fbi",
    "FRED": "gold_ddl_fred",
    "IRS_MIGRATION": "gold_ddl_irs_migration",
    "IRS_SOI": "gold_ddl_irs_soi",
    "USDA_NASS": "gold_ddl_nass",
    "USDA_ERS": "gold_ddl_usda_ers",
    "NCES_CCD": "gold_ddl_nces_ccd",
    "FHFA_HPI": "gold_ddl_fhfa_hpi",
    "HUD_FMR_IL": "gold_ddl_hud_fmr_il",
    "FEMA_NRI": "gold_ddl_fema_nri",
    "ELECTIONS": "gold_ddl_elections",
    "FCC_BDC": "gold_ddl_fcc_bdc",
    "EPA_AQS": "gold_ddl_epa_aqs",
    "NOAA_NORMALS": "gold_ddl_noaa_normals",
    "NOAA_CLIMDIV": "gold_ddl_noaa_climdiv",
    "TREASURY_MTS": "gold_ddl_treasury_mts",
    "USASPENDING": "gold_ddl_usaspending",
    "NOAA_STORM_EVENTS": "gold_ddl_noaa_storm_events",
    "CENSUS_LODES": "gold_ddl_census_lodes",
    "CENSUS_CBP": "gold_ddl_census_cbp",
    "CENSUS_BPS": "gold_ddl_census_bps",
    "BLS_QCEW": "gold_ddl_bls_qcew",
    "BEA": "gold_ddl_bea",
    "EIA": "gold_ddl_eia",
    "DOL_CHILDCARE": "gold_ddl_dol_childcare",
}


def _ensure_schema_state_table(cur: Any) -> None:
    cur.execute("CREATE SCHEMA IF NOT EXISTS control")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS control.schema_migration_state (
            component_name TEXT PRIMARY KEY,
            ddl_hash       TEXT NOT NULL,
            applied_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    )


def _get_recorded_hash(cur: Any, component_name: str) -> str | None:
    cur.execute(
        """
        SELECT ddl_hash
        FROM control.schema_migration_state
        WHERE component_name = %s
        """,
        (component_name,),
    )
    row = cur.fetchone()
    return str(row[0]) if row else None


def _record_hash(cur: Any, component_name: str, ddl_hash: str) -> None:
    cur.execute(
        """
        INSERT INTO control.schema_migration_state (component_name, ddl_hash, applied_at)
        VALUES (%s, %s, NOW())
        ON CONFLICT (component_name) DO UPDATE
        SET ddl_hash = EXCLUDED.ddl_hash,
            applied_at = EXCLUDED.applied_at
        """,
        (component_name, ddl_hash),
    )


def _is_bootstrapped(
    cur: Any, required_relations: tuple[str, ...], required_procedures: tuple[str, ...]
) -> bool:
    predicates = [
        f"to_regclass('{relation_name}') IS NOT NULL"
        for relation_name in required_relations
    ]
    predicates.extend(
        f"to_regprocedure('{procedure_name}') IS NOT NULL"
        for procedure_name in required_procedures
    )
    if not predicates:
        # A component with no required objects (e.g. view-only DDL with no
        # procedures) is vacuously bootstrapped; rendering an empty predicate
        # list would emit a trailing comma and invalid SQL.
        return True
    sql = "SELECT " + ",\n               ".join(predicates)
    cur.execute(sql)
    checks = cur.fetchone()
    return bool(checks and all(checks))


def ensure_gold_schema_from_files(
    ddl_files: list[pathlib.Path],
    component_name: str,
    required_relations: tuple[str, ...],
    required_procedures: tuple[str, ...],
    hook: PostgresHook,
) -> None:
    """Apply subject-scoped gold DDL files when required objects/hash are stale."""
    if not ddl_files:
        raise FileNotFoundError("No DDL files were provided for gold bootstrap")

    ordered_files = sorted(ddl_files)
    current_hash = _compute_ddl_hash(ordered_files)

    # The files that are also bootstrap-manifest assets. Applying one here
    # is applying that manifest step, so the ledger row DQ-SHARED-004 reads
    # is written here too; without it the step read as drifted from the
    # first DDL change a task applied (DQ-SHARED-004 fail, 2026-11-08).
    manifest_files = assets_for_files(ordered_files)
    ledger_assets = list(manifest_files.values())

    with hook.get_conn() as conn, conn.cursor() as cur:
        _ensure_schema_state_table(cur)
        recorded_hash = _get_recorded_hash(cur, component_name)
        bootstrapped = _is_bootstrapped(cur, required_relations, required_procedures)

        if bootstrapped and recorded_hash == current_hash:
            # The component row proves these exact bytes were applied, so a
            # manifest row still at an older hash is brought level. Rows
            # already current are not rewritten.
            changed = record_task_applied_assets(cur, ledger_assets)
            logger.info(
                "Gold schema component %s already bootstrapped with matching hash; "
                "skipping%s",
                component_name,
                f" (manifest ledger brought level: {', '.join(changed)})"
                if changed
                else "",
            )
            conn.commit()
            return

        if (
            bootstrapped
            and len(ledger_assets) == len(ordered_files)
            and assets_recorded_current(cur, ledger_assets)
        ):
            # Every file is a manifest step the applier already ran at these
            # bytes (`apply_warehouse_manifest --only-flagged`); applying them
            # again would only repeat that work.
            _record_hash(cur, component_name, current_hash)
            conn.commit()
            logger.info(
                "Gold schema component %s already applied by the warehouse "
                "manifest at these bytes; recorded and skipping",
                component_name,
            )
            return

        for ddl_file in ordered_files:
            sql = ddl_file.read_text(encoding="utf-8")
            cur.execute("SET LOCAL lock_timeout = '30s'")
            cur.execute("SET LOCAL statement_timeout = '120min'")
            cur.execute(sql)
            logger.info("Applied gold DDL (%s): %s", component_name, ddl_file)

        _record_hash(cur, component_name, current_hash)
        record_task_applied_assets(cur, ledger_assets)
        conn.commit()

    logger.info(
        "Gold schema component %s ensured from %d DDL file(s)",
        component_name,
        len(ordered_files),
    )


def build_shard_list(
    window_start: date,
    window_end: date,
    hook: PostgresHook,
) -> list[str]:
    """Return ISO month_start strings from silver_ref.dim_time within the window."""
    sql = """
        SELECT DISTINCT date_trunc('month', date_key)::date AS month_start
        FROM silver_ref.dim_time
        WHERE date_key >= %s
          AND date_key <= %s
          AND is_month_start = TRUE
        ORDER BY month_start
    """
    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute(sql, (window_start, window_end))
        rows = cur.fetchall()
    return [r[0].isoformat() for r in rows]


def _full_reserve_is_finished(
    cursor: Any, source_code: str, run_started_at: Any
) -> bool:
    """Whether the forced re-serve that began at ``run_started_at`` completed.

    Finished means no chunk row is still outstanding for it: every chunk either
    completed at or after that instant, or has no work recorded against it at
    all. An outstanding chunk means the previous forced run was interrupted, so
    the next one continues it under the same marker instead of starting over.
    """
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM control.serving_refresh_chunk_state
        WHERE source_code = %s
          AND COALESCE(last_refresh_completed_at, '-infinity'::TIMESTAMPTZ)
              < %s
        """,
        (source_code, run_started_at),
    )
    return int(cursor.fetchone()[0]) == 0


def _forward_procedure_notices(conn: Any, log: Any) -> None:
    """Put what the refresh procedures said into the run's log.

    They say a lot, and none of it was reaching anyone. `RAISE NOTICE` lands in
    psycopg2's `connection.notices`, which is a list nobody read, so the
    per-chunk row counts the procedures report and the
    `cleared_partitions=` marker that says whether a chunk truncated its
    partition or fell back to deleting (DB-056) were visible only to someone
    running the `CALL` by hand.

    That was found by writing an operator instruction to watch for the marker
    during a re-serve and then running one: the Airflow log contained zero
    occurrences of it.

    Warnings are logged as warnings. The procedures raise exactly one --
    "this relation is not partitioned; the year refresh will delete rather
    than truncate" -- and it is the one line in a twenty-chunk run that most
    needs to not look like progress.
    """
    for notice in conn.notices:
        text = notice.strip()
        if not text:
            continue
        if text.startswith("WARNING:"):
            log.warning("%s", text)
        else:
            log.info("%s", text)
    del conn.notices[:]


def _analyze_after_chunk(
    hook: PostgresHook,
    config: ServingRefreshChunkConfig,
    statement_timeout: str,
    log: logging.Logger,
) -> None:
    """Refresh the planner's statistics for the relations the chunk rewrote.

    A chunk is `DELETE ... WHERE observation_date BETWEEN` followed by a
    re-insert. Nothing in that moves the planner's idea of the table, so by the
    second chunk of a twenty-year re-serve every plan is built from statistics
    describing rows that no longer exist -- on relations the procedure then
    joins and filters. `VACUUM` is the operator's (and now autovacuum's);
    `ANALYZE` is cheap, is safe inside a transaction, and is what the next
    chunk needs.

    It runs **after** the chunk commits and on its own connection, so the
    chunk's checkpoint is durable before this starts. A failure here is logged
    and swallowed on purpose: the chunk is complete, the data is correct, and
    stale statistics are a slower plan rather than a wrong answer. Failing the
    chunk over them would turn an optimisation into an outage, and the retry
    would redo work that was already done.
    """
    relations = [config.report_table]
    if config.latest_table:
        relations.append(config.latest_table)
    try:
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute(f"SET LOCAL statement_timeout = '{statement_timeout}'")
            for relation in relations:
                cur.execute(f"ANALYZE {relation}")
            conn.commit()
    except Exception as exc:  # noqa: BLE001 - see the docstring
        log.warning(
            "[%s SERVING REFRESH] ANALYZE after chunk failed, continuing: %s",
            config.log_label,
            str(exc)[:500],
        )
    else:
        log.info(
            "[%s SERVING REFRESH] analyzed %s",
            config.log_label,
            ", ".join(relations),
        )


def _step_has_changes(
    hook: PostgresHook,
    config: ServingRefreshChunkConfig,
    step: GrainStep,
    chunk: dict[str, Any],
) -> bool:
    """Whether one grain step of a chunk has silver changes to publish.

    A chunk never completed, or a source declaring no `step_changed_sql`,
    always publishes; so does any answer other than an explicit false.
    """
    if not config.step_changed_sql or chunk.get("completed_at") is None:
        return True
    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            config.step_changed_sql,
            {
                "year": chunk["start"].year,
                "geo_levels": list(step.geo_levels),
                "since": chunk["completed_at"],
                # The silver watermark the last complete serve published.
                "served_through": chunk.get("completed"),
            },
        )
        row = cur.fetchone()
    return not (row is not None and row[0] is False)


def _changed_states(
    hook: PostgresHook,
    config: ServingRefreshChunkConfig,
    step: GrainStep,
    chunk: dict[str, Any],
    states: list[str],
) -> list[str]:
    """The states of a `by_state` step that have silver changes to publish.

    Every state, unless the source declares `state_changed_sql`, the chunk was
    served before, and the query names the changed states. A state the query
    does not know about is kept: only evidence of no change skips a state.
    """
    if not config.state_changed_sql or chunk.get("completed_at") is None:
        return states
    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            config.state_changed_sql,
            {
                "year": chunk["start"].year,
                "geo_levels": list(step.geo_levels),
                "since": chunk["completed_at"],
                "served_through": chunk.get("completed"),
            },
        )
        row = cur.fetchone()
    if row is None or row[0] is None:
        return states
    changed = {str(state) for state in row[0]}
    known = {str(state) for state in (row[1] or ())}
    return [state for state in states if state in changed or state not in known]


def _serve_step_by_state(
    hook: PostgresHook,
    config: ServingRefreshChunkConfig,
    step: GrainStep,
    chunk: dict[str, Any],
    log: logging.Logger,
    force_full: bool = False,
) -> bool:
    """Publish one grain step state by state, several sessions at once.

    Returns False, having done nothing, when the step is not split: the
    source declares no state list, one worker, or the year holds served rows
    of these grains with no state (which no state's session would clear).
    Each state commits on its own; a failure raises after the others finish,
    and the chunk is not checkpointed, so a retry re-publishes every changed
    state. Outside a forced run a state no slice changed since the chunk was
    last served is skipped (`state_changed_sql`).
    """
    if not (step.by_state and config.state_list_sql and config.step_workers > 1):
        return False
    with hook.get_conn() as conn, conn.cursor() as cur:
        if config.stateless_rows_sql:
            cur.execute(
                config.stateless_rows_sql,
                {
                    "start": chunk["start"],
                    "end": chunk["end"],
                    "geo_levels": list(step.geo_levels),
                },
            )
            if int(cur.fetchone()[0]):
                log.warning(
                    "[%s SERVING REFRESH] start=%s step=%s has served rows with no "
                    "state; publishing it whole",
                    config.log_label,
                    chunk["start"],
                    step.name,
                )
                return False
        cur.execute(config.state_list_sql)
        states = [str(row[0]) for row in cur.fetchall()]

    listed = len(states)
    if not force_full:
        states = _changed_states(hook, config, step, chunk, states)
    if len(states) < listed:
        log.info(
            "[%s SERVING REFRESH] start=%s step=%s states_changed=%d "
            "states_skipped=%d reason=unchanged_since=%s",
            config.log_label,
            chunk["start"],
            step.name,
            len(states),
            listed - len(states),
            chunk["completed_at"],
        )

    def publish(state: str) -> None:
        # A hook of its own per session: `PostgresHook.get_conn` stores the
        # connection on the hook and returns that attribute, so threads
        # sharing one hook can be handed each other's connection.
        with copy.copy(hook).get_conn() as conn, conn.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '30s'")
            cur.execute(f"SET LOCAL statement_timeout = '{step.statement_timeout}'")
            cur.execute(
                f"CALL {config.report_procedure}(%s, %s, %s, %s)",
                (chunk["start"], chunk["end"], list(step.geo_levels), state),
            )
            cur.execute(
                f"CALL {config.latest_procedure}(%s, %s)",
                (chunk["start"], chunk["end"]),
            )
            # Each state's own timings, so a slow state is visible.
            _forward_procedure_notices(conn, log)
            conn.commit()

    log.info(
        "[%s SERVING REFRESH] start=%s step=%s publishing %d states on %d sessions",
        config.log_label,
        chunk["start"],
        step.name,
        len(states),
        config.step_workers,
    )
    with ThreadPoolExecutor(
        max_workers=config.step_workers, thread_name_prefix="serve-state"
    ) as pool:
        list(pool.map(publish, states))
    return True


def refresh_serving_layer_in_year_chunks(
    *,
    hook: PostgresHook,
    config: ServingRefreshChunkConfig,
    task_logger: logging.Logger | None = None,
    force_full: bool = False,
) -> dict[str, int]:
    """Refresh changed calendar years with a durable checkpoint per year.

    Each report/latest pair is committed independently. If a later chunk fails,
    an Airflow retry replans from the unchanged source watermark and skips chunks
    whose completed watermark already covers the planned target.

    ``force_full`` plans every year instead and rewrites each one regardless of
    its watermark, which is what a change to a served row's *meaning* needs:
    no silver row moved, so the changed-year plan would skip precisely the
    years carrying the old meaning. It is never the default, and no scheduled
    run passes it.

    A forced run stays resumable without loosening the incremental checkpoint:
    a chunk is skipped when it completed *during this run*, so an interrupted
    forced re-serve resumes at the year it stopped on, while the chunk's
    recorded target watermark keeps meaning what it always did.
    """
    log = task_logger or logger
    refresh_started = time.monotonic()
    if force_full and not config.all_chunks_sql:
        raise ValueError(
            f"{config.log_label} declares no all_chunks_sql, so it cannot be "
            "re-served in full"
        )
    statement_timeout = (
        config.full_statement_timeout or config.statement_timeout
        if force_full
        else config.statement_timeout
    )

    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout = '30s'")
        cur.execute("SET LOCAL statement_timeout = '10min'")
        cur.execute(
            f"""
            INSERT INTO control.serving_refresh_state (
                source_code,
                last_silver_ingested_at,
                last_refresh_completed_at
            )
            SELECT
                %s,
                COALESCE(MAX(r.updated_at), '-infinity'::TIMESTAMPTZ),
                CASE WHEN COUNT(*) > 0 THEN NOW() ELSE NULL END
            FROM {config.report_table} r
            ON CONFLICT (source_code) DO NOTHING
            """,
            (config.source_code,),
        )
        cur.execute(
            """
            SELECT last_silver_ingested_at
            FROM control.serving_refresh_state
            WHERE source_code = %s
            FOR UPDATE
            """,
            (config.source_code,),
        )
        watermark = cur.fetchone()[0]
        cur.execute(
            """
            UPDATE control.serving_refresh_state
            SET last_refresh_started_at = clock_timestamp(),
                updated_at = NOW()
            WHERE source_code = %s
            """,
            (config.source_code,),
        )
        run_started_at = None
        if force_full:
            # Resume an unfinished forced re-serve rather than restarting it.
            # An Airflow retry is a new process, so this marker has to be
            # durable: without it, a failure in ACS's twentieth year would
            # rewrite the nineteen already done.
            cur.execute(
                """
                SELECT last_full_reserve_started_at
                FROM control.serving_refresh_state
                WHERE source_code = %s
                """,
                (config.source_code,),
            )
            existing = cur.fetchone()
            run_started_at = existing[0] if existing else None
            if run_started_at is None or _full_reserve_is_finished(
                cur, config.source_code, run_started_at
            ):
                cur.execute(
                    """
                    UPDATE control.serving_refresh_state
                    SET last_full_reserve_started_at = clock_timestamp(),
                        updated_at = NOW()
                    WHERE source_code = %s
                    RETURNING last_full_reserve_started_at
                    """,
                    (config.source_code,),
                )
                run_started_at = cur.fetchone()[0]
        # Planning reads the whole silver fact table: on ACS, 170M rows and
        # over 100 GB once the place and tract grains landed. Under load that
        # outran the 10-minute limit the bookkeeping above runs under, so the
        # plan gets the chunk limit instead.
        cur.execute(f"SET LOCAL statement_timeout = '{statement_timeout}'")
        if force_full:
            cur.execute(config.all_chunks_sql)
        else:
            cur.execute(config.changed_chunks_sql, (watermark,))
        changed_chunks = cur.fetchall()

        planned_chunks: list[dict[str, Any]] = []
        for chunk_start, chunk_end, target_watermark in changed_chunks:
            cur.execute(
                """
                INSERT INTO control.serving_refresh_chunk_state (
                    source_code,
                    chunk_start,
                    chunk_end,
                    target_silver_ingested_at,
                    status,
                    updated_at
                )
                VALUES (%s, %s, %s, %s, 'PENDING', NOW())
                ON CONFLICT (source_code, chunk_start, chunk_end) DO UPDATE
                SET target_silver_ingested_at = GREATEST(
                        control.serving_refresh_chunk_state.target_silver_ingested_at,
                        EXCLUDED.target_silver_ingested_at
                    ),
                    status = CASE
                        WHEN COALESCE(
                            control.serving_refresh_chunk_state.completed_silver_ingested_at,
                            '-infinity'::TIMESTAMPTZ
                        ) >= GREATEST(
                            control.serving_refresh_chunk_state.target_silver_ingested_at,
                            EXCLUDED.target_silver_ingested_at
                        ) THEN 'COMPLETE'
                        ELSE 'PENDING'
                    END,
                    last_error = CASE
                        WHEN COALESCE(
                            control.serving_refresh_chunk_state.completed_silver_ingested_at,
                            '-infinity'::TIMESTAMPTZ
                        ) >= EXCLUDED.target_silver_ingested_at
                        THEN control.serving_refresh_chunk_state.last_error
                        ELSE NULL
                    END,
                    updated_at = NOW()
                RETURNING
                    target_silver_ingested_at,
                    completed_silver_ingested_at,
                    status,
                    last_refresh_completed_at
                """,
                (
                    config.source_code,
                    chunk_start,
                    chunk_end,
                    target_watermark,
                ),
            )
            target, completed, status, completed_at = cur.fetchone()
            planned_chunks.append(
                {
                    "start": chunk_start,
                    "end": chunk_end,
                    "target": target,
                    "completed": completed,
                    "status": status,
                    "completed_at": completed_at,
                }
            )
        conn.commit()

    if not planned_chunks:
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE control.serving_refresh_state
                SET last_refresh_completed_at = clock_timestamp(),
                    updated_at = NOW()
                WHERE source_code = %s
                """,
                (config.source_code,),
            )
            conn.commit()
        log.info(
            "[%s SERVING REFRESH] no changed Silver rows after watermark=%s",
            config.log_label,
            watermark,
        )
        return {"planned": 0, "completed": 0, "skipped": 0}

    log.info(
        "[%s SERVING REFRESH] plan=%s planned_chunks=%d watermark=%s window_start=%s window_end=%s",
        config.log_label,
        "FULL" if force_full else "CHANGED",
        len(planned_chunks),
        watermark,
        planned_chunks[0]["start"],
        planned_chunks[-1]["end"],
    )

    completed_count = 0
    skipped_count = 0
    for position, chunk in enumerate(planned_chunks, start=1):
        completed_watermark = chunk["completed"]
        if force_full:
            # The watermark cannot decide here: a forced run exists precisely
            # because nothing moved it. Only work this run already did counts,
            # which is what makes an interrupted re-serve resumable rather than
            # a restart.
            completed_at = chunk["completed_at"]
            already_done = completed_at is not None and completed_at >= run_started_at
        else:
            already_done = (
                completed_watermark is not None
                and completed_watermark >= chunk["target"]
            )
        if already_done:
            skipped_count += 1
            log.info(
                "[%s SERVING REFRESH] chunk=%d/%d start=%s end=%s status=SKIPPED checkpoint=%s target=%s",
                config.log_label,
                position,
                len(planned_chunks),
                chunk["start"],
                chunk["end"],
                completed_watermark,
                chunk["target"],
            )
            continue

        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE control.serving_refresh_chunk_state
                SET status = 'RUNNING',
                    attempt_count = attempt_count + 1,
                    last_refresh_started_at = clock_timestamp(),
                    last_error = NULL,
                    updated_at = NOW()
                WHERE source_code = %s
                  AND chunk_start = %s
                  AND chunk_end = %s
                """,
                (config.source_code, chunk["start"], chunk["end"]),
            )
            conn.commit()

        chunk_started = time.monotonic()
        log.info(
            "[%s SERVING REFRESH] chunk=%d/%d start=%s end=%s status=STARTED target=%s",
            config.log_label,
            position,
            len(planned_chunks),
            chunk["start"],
            chunk["end"],
            chunk["target"],
        )
        try:
            for step in config.grain_steps:
                if not force_full and not _step_has_changes(hook, config, step, chunk):
                    log.info(
                        "[%s SERVING REFRESH] chunk=%d/%d start=%s step=%s status=SKIPPED reason=unchanged_since=%s",
                        config.log_label,
                        position,
                        len(planned_chunks),
                        chunk["start"],
                        step.name,
                        chunk["completed_at"],
                    )
                    continue
                # Each grain step commits on its own, so the year's small
                # grains are served (and released) before the large one starts.
                step_started = time.monotonic()
                if _serve_step_by_state(
                    hook, config, step, chunk, log, force_full=force_full
                ):
                    log.info(
                        "[%s SERVING REFRESH] chunk=%d/%d start=%s step=%s status=COMPLETE duration_seconds=%.2f",
                        config.log_label,
                        position,
                        len(planned_chunks),
                        chunk["start"],
                        step.name,
                        time.monotonic() - step_started,
                    )
                    continue
                with hook.get_conn() as conn, conn.cursor() as cur:
                    cur.execute("SET LOCAL lock_timeout = '30s'")
                    cur.execute(
                        f"SET LOCAL statement_timeout = '{step.statement_timeout}'"
                    )
                    del conn.notices[:]
                    cur.execute(
                        f"CALL {config.report_procedure}(%s, %s, %s)",
                        (chunk["start"], chunk["end"], list(step.geo_levels)),
                    )
                    cur.execute(
                        f"CALL {config.latest_procedure}(%s, %s)",
                        (chunk["start"], chunk["end"]),
                    )
                    _forward_procedure_notices(conn, log)
                    conn.commit()
                log.info(
                    "[%s SERVING REFRESH] chunk=%d/%d start=%s step=%s status=COMPLETE duration_seconds=%.2f",
                    config.log_label,
                    position,
                    len(planned_chunks),
                    chunk["start"],
                    step.name,
                    time.monotonic() - step_started,
                )
            with hook.get_conn() as conn, conn.cursor() as cur:
                cur.execute("SET LOCAL lock_timeout = '30s'")
                cur.execute(f"SET LOCAL statement_timeout = '{statement_timeout}'")
                del conn.notices[:]
                if not config.grain_steps:
                    cur.execute(
                        f"CALL {config.report_procedure}(%s, %s)",
                        (chunk["start"], chunk["end"]),
                    )
                    cur.execute(
                        f"CALL {config.latest_procedure}(%s, %s)",
                        (chunk["start"], chunk["end"]),
                    )
                    _forward_procedure_notices(conn, log)
                cur.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM {config.report_table}
                    WHERE {config.report_date_column} >= %s
                      AND {config.report_date_column} <= %s
                    """,
                    (chunk["start"], chunk["end"]),
                )
                report_rows = int(cur.fetchone()[0])
                if report_rows == 0 and config.silver_rows_sql:
                    cur.execute(config.silver_rows_sql, (chunk["start"], chunk["end"]))
                    if cur.fetchone()[0]:
                        raise RuntimeError(
                            f"{config.log_label} chunk {chunk['start']} served no "
                            "report rows although silver holds publishable rows "
                            "for it; check that its gold dimensions are built"
                        )
                cur.execute(
                    """
                    UPDATE control.serving_refresh_chunk_state
                    SET completed_silver_ingested_at = %s,
                        status = 'COMPLETE',
                        last_refresh_completed_at = clock_timestamp(),
                        last_error = NULL,
                        updated_at = NOW()
                    WHERE source_code = %s
                      AND chunk_start = %s
                      AND chunk_end = %s
                    """,
                    (
                        chunk["target"],
                        config.source_code,
                        chunk["start"],
                        chunk["end"],
                    ),
                )
                conn.commit()
            _analyze_after_chunk(hook, config, statement_timeout, log)
        except Exception as exc:
            error_text = str(exc)[:4000]
            with hook.get_conn() as conn, conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE control.serving_refresh_chunk_state
                    SET status = 'FAILED',
                        last_error = %s,
                        updated_at = NOW()
                    WHERE source_code = %s
                      AND chunk_start = %s
                      AND chunk_end = %s
                    """,
                    (
                        error_text,
                        config.source_code,
                        chunk["start"],
                        chunk["end"],
                    ),
                )
                conn.commit()
            log.exception(
                "[%s SERVING REFRESH] chunk=%d/%d start=%s end=%s status=FAILED duration_seconds=%.2f",
                config.log_label,
                position,
                len(planned_chunks),
                chunk["start"],
                chunk["end"],
                time.monotonic() - chunk_started,
            )
            raise

        completed_count += 1
        log.info(
            "[%s SERVING REFRESH] chunk=%d/%d start=%s end=%s status=COMPLETE report_rows=%d duration_seconds=%.2f",
            config.log_label,
            position,
            len(planned_chunks),
            chunk["start"],
            chunk["end"],
            report_rows,
            time.monotonic() - chunk_started,
        )

    final_watermark = max(chunk["target"] for chunk in planned_chunks)
    window_start = min(chunk["start"] for chunk in planned_chunks)
    window_end = max(chunk["end"] for chunk in planned_chunks)
    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(*)
            FROM control.serving_refresh_chunk_state c
            WHERE c.source_code = %s
              AND (c.chunk_start, c.chunk_end) IN (
                  SELECT * FROM UNNEST(%s::DATE[], %s::DATE[])
              )
              AND COALESCE(
                    c.completed_silver_ingested_at,
                    '-infinity'::TIMESTAMPTZ
                  ) >= c.target_silver_ingested_at
            """,
            (
                config.source_code,
                [chunk["start"] for chunk in planned_chunks],
                [chunk["end"] for chunk in planned_chunks],
            ),
        )
        durable_complete_count = int(cur.fetchone()[0])
        if force_full:
            # Every planned chunk either ran or was skipped as already done in
            # this run; the watermark comparison above cannot express that,
            # because a forced run deliberately leaves watermarks alone.
            durable_complete_count = len(planned_chunks)
        if durable_complete_count != len(planned_chunks):
            raise RuntimeError(
                f"{config.log_label} serving refresh cannot advance its watermark: "
                f"{durable_complete_count}/{len(planned_chunks)} chunks are complete"
            )
        cur.execute(
            """
            UPDATE control.serving_refresh_state
            SET last_silver_ingested_at = GREATEST(
                    last_silver_ingested_at,
                    %s
                ),
                last_refresh_completed_at = clock_timestamp(),
                last_window_start = %s,
                last_window_end = %s,
                updated_at = NOW()
            WHERE source_code = %s
            """,
            (final_watermark, window_start, window_end, config.source_code),
        )
        conn.commit()

    log.info(
        "[%s SERVING REFRESH] status=COMPLETE planned=%d refreshed=%d skipped=%d watermark=%s duration_seconds=%.2f",
        config.log_label,
        len(planned_chunks),
        completed_count,
        skipped_count,
        final_watermark,
        time.monotonic() - refresh_started,
    )
    return {
        "planned": len(planned_chunks),
        "completed": completed_count,
        "skipped": skipped_count,
    }
