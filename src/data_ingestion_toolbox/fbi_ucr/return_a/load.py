"""Load the Return A master files into the FBI silver tables, one year at a time.

The weekly ``fbi_ucr_ingest`` run calls ``load`` for every registered year
(``registry.registered_years``: 2015 through last year), so a year never
loaded is loaded by the next scheduled run (LOADER RULE). An operator can
still run it by hand inside the Airflow image::

    docker exec docker-airflow-scheduler-1 \\
        python -m data_ingestion_toolbox.fbi_ucr.return_a.load --years 2025-2015

What a run does:

1. Downloads each requested year's zip and commits it to ``raw_capture``
   before anything is parsed (the payload store keeps one copy of identical
   bytes). Last year's file may not be published yet: a "not found" for it
   is recorded ``not_published``, never a failure.
2. Loads into one standing release per product: the newest Return A release
   already in the warehouse, or, on the first load, a release keyed by the
   newest file's ``Last-Modified`` date. A changed file revises that release
   in place; it never starts a second copy of all eleven years (CHURN RULE).
3. Skips, without reading it, a year whose ledger row in
   ``control.fbi_return_a_year`` holds the same bytes under the same parser
   contract with no county added to the geography reference since (the
   repeats gate of ``utility.unchanged``). So an unchanged week writes
   nothing, and a run that stops part way resumes where it stopped.
4. Otherwise builds the year's rows (county crosswalk, agencies,
   agency-county links, monthly participation and offense rows for the two
   products below) in staging and writes only the difference, in one
   transaction per year: a new row is inserted, a row whose values differ is
   updated, a row the file no longer holds is deleted, and an identical row
   is not touched -- it keeps naming the line it was first read from. Every
   line a written fact names is recorded in ``silver_fbi.return_a_source_row``
   in the same transaction, and a source row no fact names any more is
   removed.
5. Publishes the release once every requested year is in, and only when a
   row changed or it was not yet published, then refreshes the county rates.

Only one load runs at a time (a Postgres advisory lock); a second waits.
Products: ``return_a_violent_crime`` (offense ``V``) and
``return_a_property_crime`` (``P``), each with reported offenses and
offenses cleared by arrest, measure ids as the CDE products spell them.
"""

from __future__ import annotations

import csv
import dataclasses
import hashlib
import io
import json
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any
from uuid import UUID, uuid4

from data_ingestion_toolbox.capture import (
    CaptureControl,
    load_captured_payload,
    ResponseCapture,
    persist_response_capture,
)

from ..registry import STATE_CODE_CONTRACT
from .crosswalk import CountyRef, CrosswalkRow, build_crosswalk, contract_state
from data_ingestion_toolbox.fbi_ucr.gold_fbi.publisher import refresh_county_agency_rate

from .fetch import (
    NOT_PUBLISHED_STATUSES,
    FetchedFile,
    ReturnAFetchError,
    fetch_year,
    object_key,
    unzip_text,
)
from . import identity
from .layout import ReturnARecord, iter_records
from .registry import RETURN_A_PRODUCTS

logger = logging.getLogger(__name__)

SOURCE_CODE = "FBI_UCR"
# Bump the crosswalk revision on every change to agency_codes.csv.
PARSER_VERSION = "fbi-return-a-v4-owners-3"
UCR_PROGRAM = "SRS_RETURN_A"
LOCK_KEY = 0x46424952  # "FBIR": one Return A load at a time.
DOCUMENTATION_URL = "https://cde.ucr.cjis.gov/LATEST/webapp/#/pages/downloads"
METHODOLOGY_URL = (
    "https://www.fbi.gov/how-we-can-help-you/more-fbi-services-and-information/ucr"
)
COUNTED_ENTITY_NOTE = (
    "Offense series count actual offenses (reported less unfounded); clearance "
    "series count offenses cleared by arrest. NIBRS agencies' submissions are "
    "converted to these summary counts by the FBI."
)


PRODUCTS = RETURN_A_PRODUCTS
#: (counted entity basis, which month card) for each product's two measures.
MEASURES: tuple[tuple[str, str], ...] = (
    ("offense", "actual"),
    ("clearance", "cleared"),
)


@dataclass
class YearResult:
    data_year: int
    status: str
    records: int = 0
    observations: int = 0
    participation: int = 0
    unresolved_county_codes: int = 0
    #: Fact rows this load wrote: inserted, updated, deleted (CHURN RULE:
    #: an identical row is none of these).
    inserted: int = 0
    updated: int = 0
    deleted: int = 0
    error: str | None = None
    #: The year's per-state totals, recorded with its ledger row; not part
    #: of the run summary.
    state_totals: dict[tuple[str, str], _StateTotal] = dataclasses.field(
        default_factory=dict, repr=False
    )


class YearsFailed(RuntimeError):
    """Some requested years could not be fetched or loaded; the rest were."""


class YearNotPublished(RuntimeError):
    """The newest registered year's file is not on the CDE yet."""


def parse_years(text: str) -> list[int]:
    """``2025-2015`` or ``2023,2024`` -> years in the order given."""
    years: list[int] = []
    for part in text.split(","):
        part = part.strip()
        if "-" in part:
            first, last = (int(value) for value in part.split("-", 1))
            step = -1 if last < first else 1
            years.extend(range(first, last + step, step))
        elif part:
            years.append(int(part))
    return years


def _period(year: int, month: int) -> tuple[str, date, date]:
    start = date(year, month, 1)
    end = date(year + (month == 12), month % 12 + 1, 1)
    return f"{month:02d}-{year}", start, date.fromordinal(end.toordinal() - 1)


def _record_id(*parts: object) -> str:
    return hashlib.sha256("|".join(str(part) for part in parts).encode()).hexdigest()


def _agency_type(record: ReturnARecord) -> str:
    group = record.population_group
    if not group or group == "0":
        return "Other"
    if group[0] in "89":
        return "State Police" if group.endswith("E") else "County"
    return "City"


def _copy(
    cursor: Any, table: str, columns: Sequence[str], rows: Iterable[Sequence[Any]]
) -> int:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    count = 0
    for row in rows:
        writer.writerow(["\\N" if value is None else value for value in row])
        count += 1
    buffer.seek(0)
    cursor.copy_expert(
        f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')",
        buffer,
    )
    return count


class ReturnAConflictingLines(ValueError):
    """The distinct records require human review before this year can load."""


@dataclass(frozen=True)
class _Decision:
    kept: ReturnARecord
    dropped: ReturnARecord
    reason: str


def _self_covered(record: ReturnARecord) -> bool:
    """The line names its own seven characters as the agency reporting for it."""
    return record.covered_by == record.ori7


def _resolve_pair(a: ReturnARecord, b: ReturnARecord) -> _Decision | None:
    """Keep one of two different lines with one exact name and prefix, or None.

    Only a line whose five cards hold nothing may be dropped (``can_discard``).
    In order:

    * ``reporting``: one line has a months header above zero, the other zero.
    * ``population``: both headers zero, only one line has residents.
    * ``covered_by_sibling``: both lines hold no figures and exactly one names
      its own code as covering agency, so it says "the other line reports for
      me"; that one is dropped. (The months header is the last month
      reported, not a count, so 12 against 10 proves nothing by itself.)

    Anything else, or a kept line that is itself self-covered, returns None
    and the year stops for a person. Never a hash, never a sum.
    """
    if a.data_year != b.data_year or a.numeric_state != b.numeric_state:
        return None
    if b.months_reported > a.months_reported:
        a, b = b, a
    if not b.can_discard or a.months_reported > 12:
        return None
    decision: _Decision | None = None
    if a.months_reported and not b.months_reported:
        decision = _Decision(a, b, "reporting")
    elif not a.can_discard:
        return None
    elif not a.months_reported and bool(a.population) != bool(b.population):
        decision = (
            _Decision(a, b, "population")
            if a.population
            else _Decision(b, a, "population")
        )
    else:
        covered = [r for r in (a, b) if _self_covered(r)]
        if len(covered) == 1:
            dropped = covered[0]
            decision = _Decision(
                b if dropped is a else a, dropped, "covered_by_sibling"
            )
    if decision is None or _self_covered(decision.kept):
        return None
    return decision


@dataclass(frozen=True)
class _Lines:
    kept: tuple[ReturnARecord, ...]
    repeats: tuple[ReturnARecord, ...]
    dropped: tuple[_Decision, ...]


def _distinct_lines(records: Iterable[ReturnARecord]) -> _Lines:
    """Collapse exact copies first, then decide only audited two-line cases."""
    groups: dict[tuple[str, str], dict[str, ReturnARecord]] = {}
    repeats: list[ReturnARecord] = []
    for record in records:
        versions = groups.setdefault((record.ori7, record.agency_name), {})
        if copy := versions.get(record.line_sha256):
            if copy.line_number > record.line_number:
                record, copy = copy, record
            repeats.append(copy)
            logger.warning(
                "Return A %s line %s repeats line %s (%s %s) exactly: counted once",
                record.data_year,
                record.line_number,
                copy.line_number,
                record.ori7,
                record.agency_name,
            )
        versions[record.line_sha256] = record

    kept: list[ReturnARecord] = []
    dropped: list[_Decision] = []
    conflicts: list[str] = []
    for (prefix, name), versions in groups.items():
        if len(versions) == 1:
            kept.append(next(iter(versions.values())))
            continue
        rows = sorted(versions.values(), key=lambda r: r.line_number)
        if len(rows) == 2 and (decision := _resolve_pair(rows[0], rows[1])):
            kept.append(decision.kept)
            dropped.append(decision)
            continue
        evidence = " and ".join(f"line {r.line_number} ({r.line_sha256})" for r in rows)
        conflicts.append(f"{prefix} {name!r}: {evidence}")
    if conflicts:
        raise ReturnAConflictingLines(
            f"Return A {record.data_year}: {len(conflicts)} agencies appear twice with"
            f" different figures or require review: {'; '.join(conflicts)}."
            f" {_STOPPED} What to do: compare the lines in the stored file"
            " (analyse_return_a_files.py lists both); if one is right, change the"
            " pair rule in return_a/load.py (_resolve_pair) with a parser-contract"
            " bump, then rerun this year with --from-stored."
        )
    _check_self_covered(kept)
    return _Lines(
        tuple(sorted(kept, key=lambda r: r.line_number)),
        tuple(sorted(repeats, key=lambda r: r.line_number)),
        tuple(sorted(dropped, key=lambda d: d.dropped.line_number)),
    )


def _check_self_covered(kept: Sequence[ReturnARecord]) -> None:
    """A kept line naming its own seven characters as the agency reporting for it.

    Such a line is loaded as covered: its figures are not published, so they
    cannot count twice. That is only believable when another agency in the
    year's file has the same seven characters and could be the one reporting
    (the real files hold 355 such lines a year or fewer, 354 with empty
    cards). With no other agency on the code, nobody could be reporting for
    it, so the year stops. Where another agency shares the code and the line
    carries figures, each one is logged as a warning: the figures stay
    unpublished, but a person should check that a sibling reports them (in
    2023 Castro Valley, CA00199ZM, carries 22 property offenses while the
    code's own CA0019900 line reports nothing that year).
    """
    names: dict[str, set[str]] = {}
    for record in kept:
        names.setdefault(record.ori7, set()).add(record.agency_name)
    alone = []
    for record in kept:
        if not _self_covered(record):
            continue
        if len(names[record.ori7]) == 1:
            alone.append(record)
        elif not record.can_discard:
            logger.warning(
                "Return A %s line %s (%s) %s %r names its own code as the agency"
                " reporting for it; %s other agencies share the code. Its figures"
                " are not published (covered), so nothing counts twice; check that"
                " one of them reports these months.",
                record.data_year,
                record.line_number,
                record.line_sha256,
                record.ori7,
                record.agency_name,
                len(names[record.ori7]) - 1,
            )
    if alone:
        evidence = "; ".join(
            f"{r.ori7} {r.agency_name!r}: line {r.line_number} ({r.line_sha256})"
            for r in alone
        )
        raise ReturnAConflictingLines(
            f"Return A {alone[0].data_year}: {len(alone)} lines name their own"
            " seven characters as the agency reporting for them, and no other"
            f" agency in the file has that code: {evidence}. {_STOPPED} What to"
            " do: look at the line in the stored file and decide whether its"
            " figures count; then add a rule for it in return_a/load.py"
            " (_check_self_covered) with a parser-contract bump, and rerun this"
            " year with --from-stored."
        )


_STOPPED = (
    "This year stopped and keeps the rows it had; the other years load and publish."
)
_ADD_TO_LIST = (
    "What to do: add the agency to fbi_ucr/return_a/agency_codes.csv (a new row"
    " for a new agency, or the name in `aliases` if it is a respelling of an"
    " owner already listed), change PARSER_VERSION in return_a/load.py, merge,"
    " then rerun this year with --from-stored. The weekly run fails on this year"
    " until then."
)


def _agencies(
    records: Iterable[ReturnARecord] | _Lines,
    owners: Sequence[identity.Owner] | None = None,
) -> list[ReturnARecord]:
    """Resolve even a lone sibling against the complete, permanent crosswalk."""
    lines = (
        records.kept if isinstance(records, _Lines) else _distinct_lines(records).kept
    )
    if owners is None:
        owners = identity.allocate(identity.seed())
    aliases = {
        (o.ori7, identity.normalize(name)): o.ori
        for o in owners
        for name in o.source_names
    }
    shared = {o.ori7 for o in owners}
    agencies: dict[str, ReturnARecord] = {}
    for record in lines:
        prefix = record.ori7
        if prefix in shared:
            ori = aliases.get((prefix, identity.normalize(record.agency_name)))
            if ori is None:
                raise ValueError(
                    f"unreviewed Return A name {prefix} {record.agency_name!r} on line"
                    f" {record.line_number} ({record.line_sha256}) of"
                    f" {record.data_year}: a name the shared-code list does not know."
                    f" {_STOPPED} {_ADD_TO_LIST}"
                )
        else:
            ori = prefix + "00"
        if earlier := agencies.get(ori):
            raise ReturnAConflictingLines(
                f"Return A {record.data_year} {ori}: {earlier.agency_name!r} line "
                f"{earlier.line_number} ({earlier.line_sha256}) and {record.agency_name!r} "
                f"line {record.line_number} ({record.line_sha256}) share a code the"
                f" shared-code list does not hold. {_STOPPED} {_ADD_TO_LIST}"
            )
        agencies[ori] = dataclasses.replace(record, ori_suffix=ori[7:])
    present = {r.ori7 for r in lines}
    for owner in owners:
        if (
            owner.ori.endswith("00")
            and owner.ori7 in present
            and owner.ori not in agencies
        ):
            logger.warning(
                "Return A %s: owner of %s absent", lines[0].data_year, owner.ori
            )
    return [agencies[ori] for ori in sorted(agencies)]


def _write_dropped_lines(
    cursor: Any, capture_id: UUID, decisions: Sequence[_Decision]
) -> None:
    """Keep one immutable decision per capture, interpretation and dropped index.

    The loader lock serializes these writes. A replay may fill missing rows,
    but a new interpretation must use a new parser contract.
    """
    key = (str(capture_id), PARSER_VERSION)
    cursor.execute(
        """
        SELECT source_row_index, data_year, state_code, ori7, agency_name,
               line_checksum, covered_by, kept_row_index, kept_checksum,
               kept_covered_by, reason
          FROM control.fbi_return_a_dropped_line
         WHERE capture_id = %s AND parser_contract = %s
        """,
        key,
    )
    stored = set(cursor.fetchall())
    expected = set()
    for decision in decisions:
        line, kept = decision.dropped, decision.kept
        expected.add(
            (
                line.line_number,
                line.data_year,
                line.postal_state,
                line.ori7,
                line.agency_name,
                line.line_sha256,
                line.covered_by,
                kept.line_number,
                kept.line_sha256,
                kept.covered_by,
                decision.reason,
            )
        )
    if stored - expected:
        raise ValueError(f"Return A capture {capture_id} changed dropped-line evidence")
    if missing := expected - stored:
        cursor.executemany(
            """
            INSERT INTO control.fbi_return_a_dropped_line (
                capture_id, parser_contract, source_row_index, data_year,
                state_code, ori7, agency_name, line_checksum, covered_by,
                kept_row_index, kept_checksum, kept_covered_by, reason
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            [(*key, *row) for row in sorted(missing)],
        )


def _write_source_rows(
    cursor: Any,
    *,
    release_key: str,
    year: int,
    capture_id: UUID,
    agencies: Sequence[ReturnARecord],
    only_written: bool = False,
) -> int:
    """Record the line every fact of these agencies was built from.

    Inserts only lines not already recorded, so a rerun writes nothing. With
    ``only_written``, only the lines a fact written in this transaction names
    (``return_a_written_line``): an unchanged fact keeps naming its earlier
    line, so recording the new file's copy of that line would store a row
    nothing reads.
    """
    cursor.execute(
        """
        CREATE TEMP TABLE return_a_source_row_stage (
            source_row_index BIGINT, ori7 TEXT, line_checksum TEXT
        ) ON COMMIT DROP
        """
    )
    _copy(
        cursor,
        "return_a_source_row_stage",
        ("source_row_index", "ori7", "line_checksum"),
        ((r.line_number, r.ori7, r.line_sha256) for r in agencies),
    )
    # On a replay the transformation run belongs on the facts. The run
    # that captured the bytes is stable through replay and backfill alike.
    cursor.execute(
        """
        INSERT INTO silver_fbi.return_a_source_row (
            capture_id, source_row_index, run_id, release_key, data_year, ori7, line_checksum
        )
        SELECT %(capture)s::uuid, stage.source_row_index,
               (SELECT run_id FROM raw_capture.response_capture WHERE capture_id = %(capture)s),
               %(release)s, %(year)s, stage.ori7, stage.line_checksum
          FROM return_a_source_row_stage AS stage
        """
        + (
            """
        WHERE stage.source_row_index IN (
            SELECT source_row_index FROM return_a_written_line)
        """
            if only_written
            else ""
        )
        + """
        ORDER BY stage.source_row_index
        ON CONFLICT (capture_id, source_row_index) DO NOTHING
        """,
        {"capture": str(capture_id), "release": release_key, "year": year},
    )
    inserted = cursor.rowcount
    cursor.execute(
        """
        SELECT stage.source_row_index
          FROM return_a_source_row_stage AS stage
          JOIN silver_fbi.return_a_source_row AS stored USING (source_row_index)
         WHERE stored.capture_id = %s
           AND (stage.ori7, stage.line_checksum, %s)
            IS DISTINCT FROM (stored.ori7, stored.line_checksum, stored.data_year)
         LIMIT 1
        """,
        (str(capture_id), year),
    )
    if mismatch := cursor.fetchone():
        raise ValueError(
            f"Return A capture {capture_id} line {mismatch[0]} changed evidence"
        )
    cursor.execute("DROP TABLE return_a_source_row_stage")
    return inserted


def _county_reference(cursor: Any) -> list[CountyRef]:
    cursor.execute(
        """
        SELECT state_fips, county_fips, county_name, geo_id, geo_sk
        FROM silver_ref.dim_geo_current
        WHERE geo_type = 'county' AND is_active
          AND state_fips IS NOT NULL AND county_fips IS NOT NULL
        """
    )
    return [CountyRef(*row) for row in cursor.fetchall()]


def _capture_year(
    connection_factory: Callable[[], Any],
    control: CaptureControl,
    run_id: UUID,
    year: int,
    fetch: Callable[[int], FetchedFile],
    *,
    unpublished_ok: bool = False,
) -> tuple[FetchedFile, UUID, str]:
    fetched_key = f"master_files/reta/reta-{year}.zip"
    request = control.start_request(
        run_id=run_id, endpoint=fetched_key, parameters={"key": fetched_key}
    )
    try:
        fetched = fetch(year)
        capture = ResponseCapture(
            capture_id=uuid4(),
            request_id=request.request_id,
            run_id=run_id,
            source_code=SOURCE_CODE,
            endpoint=fetched.object_key,
            request_parameters={"key": fetched.object_key},
            retrieved_at=datetime.now(UTC),
            http_status=fetched.http_status,
            response_headers=fetched.response_headers,
            media_type="application/zip",
            payload=fetched.payload,
            payload_schema_version=PARSER_VERSION,
            source_revision=(
                fetched.last_modified.isoformat() if fetched.last_modified else None
            ),
        )
        receipt = persist_response_capture(connection_factory, capture)
    except ReturnAFetchError as error:
        if unpublished_ok and error.status_code in NOT_PUBLISHED_STATUSES:
            # Not on the CDE yet: answered, empty, and asked again next week.
            control.finish_request(request.request_id, status="empty", error=error)
            raise YearNotPublished(fetched_key) from error
        control.finish_request(request.request_id, status="failed", error=error)
        raise
    except BaseException as error:
        control.finish_request(request.request_id, status="failed", error=error)
        raise
    control.finish_request(request.request_id, status="captured")
    return fetched, receipt.capture_id, receipt.payload_checksum


def _ensure_release(
    cursor: Any, release_key: str, capture_id: UUID, run_id: UUID
) -> None:
    for product in PRODUCTS:
        cursor.execute(
            """
            INSERT INTO silver_fbi.dim_ucr_dataset_release (
                product_id, release_key, refresh_date, max_data_month,
                ucr_program, offense_code, offense_label, period_start,
                period_end, documentation_url, methodology_url,
                parser_contract_version, reported_status, counted_entity_note,
                release_capture_id, source_run_id, source_record_count,
                quarantine_count, status
            ) VALUES (%s, %s, %s, '01/1960', %s, %s, %s, '01-1960', '01-1960',
                      %s, %s, %s, 'reported', %s, %s, %s, 0, 0, 'replaying')
            ON CONFLICT (product_id, release_key) DO NOTHING
            """,
            (
                product.product_id,
                release_key,
                release_key,
                UCR_PROGRAM,
                product.offense_code,
                product.offense_label,
                DOCUMENTATION_URL,
                METHODOLOGY_URL,
                PARSER_VERSION,
                COUNTED_ENTITY_NOTE,
                str(capture_id),
                str(run_id),
            ),
        )
        for basis, _ in MEASURES:
            cursor.execute(
                """
                INSERT INTO silver_fbi.dim_offense_measure (
                    product_id, measure_id, ucr_program, offense_code,
                    offense_label, measure_form, counted_entity_basis, unit,
                    reported_status
                ) VALUES (%s, %s, %s, %s, %s, 'absolute_total', %s, 'count',
                          'reported')
                ON CONFLICT (product_id, measure_id) DO NOTHING
                """,
                (
                    product.product_id,
                    f"{product.offense_code}:{basis}:absolute_total",
                    UCR_PROGRAM,
                    product.offense_code,
                    product.offense_label,
                    basis,
                ),
            )


@dataclass(frozen=True)
class _Table:
    """How one silver table's rows for a year are diffed against staging.

    ``key`` identifies a row; ``compare`` are its values (an update happens
    only when one of them differs); ``lineage`` names what the row was read
    from and is rewritten only together with a changed value, so an
    identical row keeps naming the line it was first read from.
    """

    name: str
    stage: str
    key: tuple[str, ...]
    compare: tuple[str, ...]
    lineage: tuple[str, ...] = ()
    #: Extra ``SET`` text for an update, e.g. ``updated_at = NOW()``.
    touch: str = ""
    #: Record each written row's ``source_row_index`` in
    #: ``return_a_written_line`` (facts only).
    names_line: bool = False

    @property
    def columns(self) -> tuple[str, ...]:
        seen = dict.fromkeys(self.key + self.compare + self.lineage)
        return tuple(seen)


_LINEAGE = ("source_run_id", "capture_id", "source_row_index", "transformation_version")

CROSSWALK = _Table(
    "silver_fbi.return_a_county_crosswalk",
    "return_a_crosswalk_stage",
    key=("release_key", "data_year", "state_code", "fbi_county_code"),
    compare=("geo_id", "geo_sk", "method", "status", "reason_code", "evidence"),
)
RELATIONSHIP = _Table(
    "silver_fbi.agency_geography_relationship",
    "return_a_relationship_stage",
    # The table's own unique key, which has no release_key.
    key=(
        "product_id",
        "ori",
        "relationship_type",
        "source_label",
        "geography_vintage",
        "effective_start",
    ),
    compare=(
        "release_key",
        "geo_id",
        "geo_sk",
        "resolution_method",
        "resolution_status",
        "confidence_class",
        "reason_code",
        "effective_end",
        "evidence_source",
    ),
    lineage=("evidence_capture_id",),
    touch="updated_at = NOW()",
)
PARTICIPATION = _Table(
    "silver_fbi.fact_reporting_participation",
    "return_a_participation_stage",
    key=("product_id", "release_key", "subject_type", "subject_code", "period"),
    compare=(
        "ucr_program",
        "subject_label",
        "source_geo_level",
        "period_start",
        "period_end",
        "geo_id",
        "geo_sk",
        "geography_status",
        "population",
        "participated_population",
        "coverage_percent",
        "coverage_basis",
        "participation_status",
    ),
    lineage=_LINEAGE,
    names_line=True,
)
OBSERVATION = _Table(
    "silver_fbi.fact_crime_observation",
    "return_a_observation_stage",
    key=("product_id", "release_key", "source_record_id"),
    compare=(
        "measure_id",
        "subject_type",
        "subject_code",
        "subject_label",
        "source_geo_level",
        "period",
        "period_start",
        "period_end",
        "geo_id",
        "geo_sk",
        "geography_status",
        "value_source",
        "value",
        "value_status",
        "population_denominator",
    ),
    lineage=_LINEAGE,
    names_line=True,
)


def _stage(
    cursor: Any,
    table: _Table,
    columns: Sequence[str],
    rows: Iterable[Sequence[Any]],
) -> int:
    """Copy a year's rows for ``table`` into an empty temp table of its shape.

    ``columns`` orders the values of each row and must name exactly the
    table's diffed columns. Built from the column list, not ``LIKE``, so a
    serial key's default is not copied and staging draws no sequence value.
    """
    if sorted(columns) != sorted(table.columns):
        raise ValueError(f"{table.name}: staged columns differ from the diffed ones")
    cursor.execute(
        f"CREATE TEMP TABLE {table.stage} ON COMMIT DROP AS "
        f"SELECT {', '.join(columns)} FROM {table.name} WITH NO DATA"
    )
    count = _copy(cursor, table.stage, columns, rows)
    cursor.execute(f"ANALYZE {table.stage}")
    return count


def _matches(table: _Table, left: str, right: str) -> str:
    return " AND ".join(f"{left}.{column} = {right}.{column}" for column in table.key)


def _delete_missing(
    cursor: Any, table: _Table, scope: str, parameters: Sequence[Any]
) -> int:
    """Delete the year's stored rows the staged file no longer holds."""
    cursor.execute(
        f"""
        DELETE FROM {table.name} AS stored
        WHERE {scope}
          AND NOT EXISTS (
              SELECT 1 FROM {table.stage} AS staged
              WHERE {_matches(table, "staged", "stored")})
        """,
        tuple(parameters),
    )
    return int(cursor.rowcount)


def _written(table: _Table, statement: str, returning: str) -> str:
    """Wrap a write so each row's line lands in ``return_a_written_line``."""
    if not table.names_line:
        return statement
    return (
        f"WITH written AS ({statement} RETURNING {returning}) "
        "INSERT INTO return_a_written_line SELECT source_row_index FROM written"
    )


def _update_changed(
    cursor: Any, table: _Table, scope: str, parameters: Sequence[Any]
) -> int:
    """Update only stored rows whose values differ from the staged file's."""
    assignments = [f"{column} = staged.{column}" for column in table.compare]
    assignments += [f"{column} = staged.{column}" for column in table.lineage]
    if table.touch:
        assignments.append(table.touch)
    stored_values = ", ".join(f"stored.{column}" for column in table.compare)
    staged_values = ", ".join(f"staged.{column}" for column in table.compare)
    cursor.execute(
        _written(
            table,
            f"""
            UPDATE {table.name} AS stored
               SET {", ".join(assignments)}
              FROM {table.stage} AS staged
             WHERE {_matches(table, "staged", "stored")}
               AND {scope}
               AND ({stored_values}) IS DISTINCT FROM ({staged_values})
            """,
            "staged.source_row_index",
        ),
        tuple(parameters),
    )
    return int(cursor.rowcount)


def _insert_new(cursor: Any, table: _Table) -> int:
    """Insert staged rows with no stored row of the same key."""
    columns = ", ".join(table.columns)
    cursor.execute(
        _written(
            table,
            f"""
            INSERT INTO {table.name} ({columns})
            SELECT {", ".join(f"staged.{column}" for column in table.columns)}
            FROM {table.stage} AS staged
            WHERE NOT EXISTS (
                SELECT 1 FROM {table.name} AS stored
                WHERE {_matches(table, "stored", "staged")})
            ORDER BY {", ".join(f"staged.{column}" for column in table.key)}
            """,
            "source_row_index",
        )
    )
    return int(cursor.rowcount)


def _remove_unnamed_source_rows(cursor: Any, release_key: str, year: int) -> int:
    """Remove the year's source rows no fact names any more.

    A changed or removed agency's earlier line is left behind by the diff.
    Matched by release and year, not by capture, so a row some fact of any
    capture still names stays.
    """
    cursor.execute(
        """
        DELETE FROM silver_fbi.return_a_source_row AS source_row
        WHERE source_row.release_key = %s AND source_row.data_year = %s
          AND NOT EXISTS (
              SELECT 1 FROM silver_fbi.fact_crime_observation AS fact
              WHERE fact.capture_id = source_row.capture_id
                AND fact.source_row_index = source_row.source_row_index)
          AND NOT EXISTS (
              SELECT 1 FROM silver_fbi.fact_reporting_participation AS fact
              WHERE fact.capture_id = source_row.capture_id
                AND fact.source_row_index = source_row.source_row_index)
        """,
        (release_key, year),
    )
    return int(cursor.rowcount)


def _fact_rows(
    agencies: Sequence[ReturnARecord],
    geography: Mapping[str, tuple[Any, str]],
    *,
    year: int,
    release_key: str,
    run_id: UUID,
    capture_id: UUID,
) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    """The year's participation and offense rows, one per agency-month-measure."""
    participation_rows: list[tuple[Any, ...]] = []
    observation_rows: list[tuple[Any, ...]] = []
    for record in agencies:
        status = geography[record.ori][1]
        population = record.population
        for product in PRODUCTS:
            for month in record.months:
                period, period_start, period_end = _period(year, month.month)
                reported = month.is_reported and not record.covered_by
                participation_rows.append(
                    (
                        product.product_id,
                        release_key,
                        UCR_PROGRAM,
                        "agency",
                        record.ori,
                        record.agency_name,
                        f"fbi_agency:{record.ori}",
                        period,
                        period_start,
                        period_end,
                        f"agency:{record.ori}",
                        None,
                        status,
                        population,
                        population if reported else 0,
                        None,
                        "return_a_agency_population",
                        "full_participation" if reported else "no_participation",
                        str(run_id),
                        str(capture_id),
                        record.line_number,
                        PARSER_VERSION,
                    )
                )
                for basis, card in MEASURES:
                    measure_id = f"{product.offense_code}:{basis}:absolute_total"
                    has_value = reported and (
                        month.is_reported
                        if card == "actual"
                        else month.clearances_reported
                    )
                    value = (
                        product.total(
                            month.actual if card == "actual" else month.cleared
                        )
                        if has_value
                        else None
                    )
                    observation_rows.append(
                        (
                            product.product_id,
                            release_key,
                            _record_id(
                                product.product_id,
                                release_key,
                                record.ori,
                                measure_id,
                                period,
                            ),
                            measure_id,
                            "agency",
                            record.ori,
                            record.agency_name,
                            f"fbi_agency:{record.ori}",
                            period,
                            period_start,
                            period_end,
                            f"agency:{record.ori}",
                            None,
                            status,
                            "return_a_card_" + card if has_value else None,
                            value,
                            "reported" if has_value else "not_reported",
                            population,
                            str(run_id),
                            str(capture_id),
                            record.line_number,
                            PARSER_VERSION,
                        )
                    )
    return participation_rows, observation_rows


def _load_year(
    cursor: Any,
    *,
    run_id: UUID,
    release_key: str,
    year: int,
    capture_id: UUID,
    records: list[ReturnARecord],
    counties: list[CountyRef],
) -> YearResult:
    cursor.execute(
        "CREATE TEMP TABLE return_a_written_line (source_row_index BIGINT) "
        "ON COMMIT DROP"
    )
    lines = _distinct_lines(records)
    owners = identity.reserve(cursor)
    agencies = _agencies(lines, owners)
    _write_dropped_lines(cursor, capture_id, lines.dropped)
    canonical = {o.ori: o.canonical_name for o in owners}
    crosswalk = build_crosswalk(agencies, counties)
    _stage(
        cursor,
        CROSSWALK,
        (
            "release_key",
            "data_year",
            "state_code",
            "fbi_county_code",
            "geo_id",
            "geo_sk",
            "method",
            "status",
            "reason_code",
            "evidence",
        ),
        (
            (
                release_key,
                year,
                row.state_code,
                row.fbi_county_code,
                row.geo_id,
                row.geo_sk,
                row.method,
                row.status,
                row.reason_code,
                row.evidence,
            )
            for row in crosswalk
        ),
    )
    by_code: dict[tuple[str, int], CrosswalkRow] = {
        (row.state_code, row.fbi_county_code): row for row in crosswalk
    }

    marked = [record.ori for record in agencies if record.ori_suffix != "00"]
    if marked:
        logger.info(
            "Return A %s: %s lines share a code and load under a marked one: %s",
            year,
            len(marked),
            ", ".join(marked),
        )
    cursor.execute(
        "CREATE TEMP TABLE return_a_agency (ori TEXT, state_code TEXT) ON COMMIT DROP"
    )
    _copy(
        cursor,
        "return_a_agency",
        ("ori", "state_code"),
        ((record.ori, contract_state(record)) for record in agencies),
    )
    cursor.execute(
        """
        INSERT INTO silver_fbi.dim_agency (ori, state_code, first_seen_release,
                                           last_seen_release)
        SELECT ori, state_code, %s, %s FROM return_a_agency ORDER BY ori
        ON CONFLICT (ori) DO UPDATE
           SET last_seen_release = GREATEST(
                   silver_fbi.dim_agency.last_seen_release,
                   EXCLUDED.last_seen_release),
               state_code = EXCLUDED.state_code,
               updated_at = NOW()
         WHERE silver_fbi.dim_agency.last_seen_release < EXCLUDED.last_seen_release
            OR silver_fbi.dim_agency.state_code IS DISTINCT FROM EXCLUDED.state_code
        """,
        (release_key, release_key),
    )
    # Shared identities use their canonical label. Facts retain the source spelling.
    cursor.execute(
        """
        CREATE TEMP TABLE return_a_agency_version
            (LIKE silver_fbi.dim_agency_version INCLUDING DEFAULTS) ON COMMIT DROP
        """
    )
    _copy(
        cursor,
        "return_a_agency_version",
        (
            "ori",
            "release_key",
            "agency_name",
            "agency_type",
            "state_name",
            "county_labels",
            "attribute_checksum",
            "evidence_capture_id",
        ),
        (
            (
                record.ori,
                release_key,
                canonical.get(record.ori, record.agency_name),
                _agency_type(record),
                (STATE_CODE_CONTRACT.get(contract_state(record)) or (None,))[0],
                "{"
                + ",".join(f'"FBI county {code:03d}"' for code in record.county_codes)
                + "}",
                # Every attribute the row holds, so a corrected type alone
                # (a new population group) or a corrected state alone
                # (Nebraska's NB lines, which had none) is a change too.
                _record_id(
                    record.ori,
                    canonical.get(record.ori, record.agency_name),
                    _agency_type(record),
                    record.county_codes,
                    contract_state(record),
                    (STATE_CODE_CONTRACT.get(contract_state(record)) or (None,))[0],
                ),
                str(capture_id),
            )
            for record in agencies
        ),
    )
    # A same-year revision can repair all attributes. On a shared prefix
    # also repair a legacy Return A label from another year. Never replace
    # a CDE directory version merely because the crosswalk has a label.
    cursor.execute(
        """
        INSERT INTO silver_fbi.dim_agency_version AS version
        SELECT * FROM return_a_agency_version ORDER BY ori
        ON CONFLICT (ori, release_key) DO UPDATE
           SET agency_name = EXCLUDED.agency_name,
               agency_type = EXCLUDED.agency_type,
               state_name = EXCLUDED.state_name,
               county_labels = EXCLUDED.county_labels,
               attribute_checksum = EXCLUDED.attribute_checksum,
               evidence_capture_id = EXCLUDED.evidence_capture_id
         WHERE version.attribute_checksum <> EXCLUDED.attribute_checksum
           AND EXISTS (
               SELECT 1 FROM raw_capture.response_capture AS prior
               JOIN raw_capture.response_capture AS incoming
                 ON incoming.capture_id = EXCLUDED.evidence_capture_id
               WHERE prior.capture_id = version.evidence_capture_id
                 AND (prior.endpoint = incoming.endpoint OR (
                     prior.endpoint LIKE 'master_files/reta/reta-%.zip'
                     AND version.agency_name <> EXCLUDED.agency_name
                     AND EXISTS (SELECT 1 FROM control.fbi_return_a_agency_code AS owner
                                  WHERE owner.ori = version.ori)
                 ))
           )
        """
    )

    start, end = date(year, 1, 1), date(year, 12, 31)
    geography: dict[str, tuple[str | None, str]] = {}
    relationships: list[tuple[Any, ...]] = []
    for record in agencies:
        state = STATE_CODE_CONTRACT.get(contract_state(record))
        resolved = [
            by_code.get((contract_state(record), code)) for code in record.county_codes
        ]
        # An agency in two counties with one unresolved must not read as a
        # single-county agency of the other: none of its counties resolve.
        every_county = all(
            row is not None and row.status == "resolved" for row in resolved
        )
        for product in PRODUCTS:
            if state is not None:
                relationships.append(
                    (
                        record.ori,
                        "state",
                        contract_state(record),
                        f"state:{state[1]}",
                        None,
                        "exact_state_code",
                        "resolved",
                        "exact",
                        None,
                        start,
                        end,
                        year,
                        "fbi_return_a_state_code",
                        str(capture_id),
                        product.product_id,
                        release_key,
                    )
                )
            for code, row in zip(record.county_codes, resolved, strict=True):
                label = f"FBI county {code:03d}"
                if record.covered_by:
                    # Its offenses are in the covering agency's return; linking
                    # it as well would count it as a county agency that never
                    # reports.
                    status, method, confidence, reason = (
                        "unsupported",
                        None,
                        "unresolved",
                        f"covered_by:{record.covered_by}",
                    )
                elif every_county:
                    status, method, confidence, reason = (
                        "resolved",
                        "fbi_county_code",
                        "derived",
                        None,
                    )
                elif row is not None and row.status == "resolved":
                    status, method, confidence, reason = (
                        "unresolved",
                        None,
                        "unresolved",
                        "another_county_unresolved",
                    )
                else:
                    status, method, confidence, reason = (
                        "unresolved",
                        None,
                        "unresolved",
                        row.reason_code if row is not None else "county_code_absent",
                    )
                relationships.append(
                    (
                        record.ori,
                        "county",
                        label,
                        row.geo_id
                        if row is not None and row.status == "resolved"
                        else None,
                        row.geo_sk if status == "resolved" else None,
                        method,
                        status,
                        confidence,
                        reason,
                        start,
                        end,
                        year,
                        "fbi_return_a_county_code",
                        str(capture_id),
                        product.product_id,
                        release_key,
                    )
                )
        if record.covered_by:
            geography[record.ori] = (None, "agency_only")
        elif resolved and every_county:
            geography[record.ori] = (None, "agency_county_bridged")
        elif record.county_slices:
            geography[record.ori] = (None, "agency_county_unresolved")
        else:
            geography[record.ori] = (None, "agency_only")
    _stage(
        cursor,
        RELATIONSHIP,
        (
            "ori",
            "relationship_type",
            "source_label",
            "geo_id",
            "geo_sk",
            "resolution_method",
            "resolution_status",
            "confidence_class",
            "reason_code",
            "effective_start",
            "effective_end",
            "geography_vintage",
            "evidence_source",
            "evidence_capture_id",
            "product_id",
            "release_key",
        ),
        relationships,
    )

    participation_rows, observation_rows = _fact_rows(
        agencies,
        geography,
        year=year,
        release_key=release_key,
        run_id=run_id,
        capture_id=capture_id,
    )
    participation = _stage(
        cursor,
        PARTICIPATION,
        (
            "product_id",
            "release_key",
            "ucr_program",
            "subject_type",
            "subject_code",
            "subject_label",
            "source_geo_level",
            "period",
            "period_start",
            "period_end",
            "geo_id",
            "geo_sk",
            "geography_status",
            "population",
            "participated_population",
            "coverage_percent",
            "coverage_basis",
            "participation_status",
            "source_run_id",
            "capture_id",
            "source_row_index",
            "transformation_version",
        ),
        participation_rows,
    )
    observations = _stage(
        cursor,
        OBSERVATION,
        (
            "product_id",
            "release_key",
            "source_record_id",
            "measure_id",
            "subject_type",
            "subject_code",
            "subject_label",
            "source_geo_level",
            "period",
            "period_start",
            "period_end",
            "geo_id",
            "geo_sk",
            "geography_status",
            "value_source",
            "value",
            "value_status",
            "population_denominator",
            "source_run_id",
            "capture_id",
            "source_row_index",
            "transformation_version",
        ),
        observation_rows,
    )

    # Write only the difference (CHURN RULE). Facts that went away first, the
    # offense rows before the participation rows they reference; then each
    # table's changed rows and new rows, participation before offenses.
    products = [product.product_id for product in PRODUCTS]
    fact_scope = (
        "stored.product_id = ANY(%s) AND stored.release_key = %s"
        " AND stored.period_start BETWEEN %s AND %s"
    )
    fact_parameters = (products, release_key, start, end)
    deleted = _delete_missing(cursor, OBSERVATION, fact_scope, fact_parameters)
    deleted += _delete_missing(cursor, PARTICIPATION, fact_scope, fact_parameters)
    relationship_scope = (
        "stored.product_id = ANY(%s) AND stored.release_key = %s"
        " AND stored.effective_start = %s"
    )
    relationship_parameters = (products, release_key, start)
    _delete_missing(cursor, RELATIONSHIP, relationship_scope, relationship_parameters)
    crosswalk_scope = "stored.release_key = %s AND stored.data_year = %s"
    crosswalk_parameters = (release_key, year)
    _delete_missing(cursor, CROSSWALK, crosswalk_scope, crosswalk_parameters)
    _update_changed(cursor, CROSSWALK, crosswalk_scope, crosswalk_parameters)
    _insert_new(cursor, CROSSWALK)
    _update_changed(cursor, RELATIONSHIP, relationship_scope, relationship_parameters)
    _insert_new(cursor, RELATIONSHIP)
    updated = _update_changed(cursor, PARTICIPATION, fact_scope, fact_parameters)
    inserted = _insert_new(cursor, PARTICIPATION)
    updated += _update_changed(cursor, OBSERVATION, fact_scope, fact_parameters)
    inserted += _insert_new(cursor, OBSERVATION)

    # Every line a written fact names, in the same transaction as the facts;
    # then the lines no fact names any more.
    _write_source_rows(
        cursor,
        release_key=release_key,
        year=year,
        capture_id=capture_id,
        agencies=agencies,
        only_written=True,
    )
    if updated or deleted:
        _remove_unnamed_source_rows(cursor, release_key, year)
    unresolved = sum(1 for row in crosswalk if row.status != "resolved")
    return YearResult(
        year,
        "loaded",
        len(records),
        observations,
        participation,
        unresolved,
        inserted=inserted,
        updated=updated,
        deleted=deleted,
        state_totals=_state_totals(
            records,
            participation_rows,
            observation_rows,
            repeats=lines.repeats,
            agencies=agencies,
        ),
    )


@dataclass(frozen=True)
class _LedgerYear:
    payload_checksum: str
    parser_contract: str | None
    loaded_at: datetime


def _standing_release(cursor: Any) -> tuple[str, date, str] | None:
    """The newest Return A release: (release_key, refresh_date, status).

    Every load revises this one release in place. Keyed afresh per changed
    file, each new key would copy all eleven years again as new facts, and
    its agency links would collide with the earlier key's on the link table's
    release-free unique key.
    """
    cursor.execute(
        """
        SELECT release_key, refresh_date,
               CASE WHEN bool_and(status = 'published') THEN 'published'
                    ELSE 'replaying' END
        FROM silver_fbi.dim_ucr_dataset_release
        WHERE product_id = ANY(%s)
        GROUP BY release_key, refresh_date
        ORDER BY refresh_date DESC, release_key DESC
        LIMIT 1
        """,
        ([product.product_id for product in PRODUCTS],),
    )
    row = cursor.fetchone()
    return None if row is None else (str(row[0]), row[1], str(row[2]))


def _ledger(cursor: Any, release_key: str) -> dict[int, _LedgerYear]:
    """Each loaded year's bytes, parser contract and load time."""
    cursor.execute(
        """
        SELECT loaded.data_year, loaded.payload_checksum,
               COALESCE(loaded.parser_contract, capture.payload_schema_version), loaded.loaded_at
        FROM control.fbi_return_a_year AS loaded
        LEFT JOIN raw_capture.response_capture AS capture
          ON capture.capture_id = loaded.capture_id
        WHERE loaded.release_key = %s
        """,
        (release_key,),
    )
    return {
        int(year): _LedgerYear(checksum, contract, loaded_at)
        for year, checksum, contract, loaded_at in cursor.fetchall()
    }


def _newest_county_added(cursor: Any) -> datetime | None:
    cursor.execute(
        "SELECT MAX(created_at) FROM silver_ref.dim_geo_entity WHERE geo_type = 'county'"
    )
    return cursor.fetchone()[0]


def unchanged(
    ledger: _LedgerYear | None,
    payload_checksum: str,
    newest_county_added: datetime | None,
) -> bool:
    """Whether loading these bytes would only repeat the year's stored rows.

    The same bytes under the same parser contract, with no county entering
    the geography reference since the year was loaded (a new county could
    resolve an FBI county code the earlier load left unresolved). The gate of
    ``utility.unchanged.repeats_last_publication``, narrowed to counties
    because Return A resolves no other geography: an agency ORI added for
    another FBI product never forces a re-read.
    """
    if ledger is None:
        return False
    if ledger.payload_checksum != payload_checksum:
        return False
    if ledger.parser_contract != PARSER_VERSION:
        return False
    return newest_county_added is None or newest_county_added <= ledger.loaded_at


def _record_ledger(
    cursor: Any,
    release_key: str,
    year: int,
    capture_id: UUID,
    checksum: str,
    result: YearResult,
) -> None:
    cursor.execute(
        """
        INSERT INTO control.fbi_return_a_year (
            release_key, data_year, capture_id, payload_checksum, record_count,
            observation_count, participation_count, unresolved_county_codes, parser_contract
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (release_key, data_year) DO UPDATE SET
            capture_id = EXCLUDED.capture_id,
            payload_checksum = EXCLUDED.payload_checksum,
            record_count = EXCLUDED.record_count,
            observation_count = EXCLUDED.observation_count,
            participation_count = EXCLUDED.participation_count,
            unresolved_county_codes = EXCLUDED.unresolved_county_codes,
            parser_contract = EXCLUDED.parser_contract,
            loaded_at = NOW()
        """,
        (
            release_key,
            year,
            str(capture_id),
            checksum,
            result.records,
            result.observations,
            result.participation,
            result.unresolved_county_codes,
            PARSER_VERSION,
        ),
    )


@dataclass
class _StateTotal:
    """One product's figures for one state in one year's file."""

    lines: int = 0
    repeated_lines: int = 0
    agencies: set[str] = dataclasses.field(default_factory=set)
    reported_offenses: int = 0


def _state_totals(
    records: Sequence[ReturnARecord],
    participation_rows: Iterable[Sequence[Any]],
    observation_rows: Iterable[Sequence[Any]],
    *,
    repeats: Sequence[ReturnARecord],
    agencies: Sequence[ReturnARecord] | None = None,
) -> dict[tuple[str, str], _StateTotal]:
    """(product, state) -> the file's lines and what the year's rows hold.

    Lines come from the file; agencies and reported offenses from the very
    participation and offense rows the year writes (after the diff, the
    stored rows). DQ counts dropped lines directly from the decisions for
    the ledger capture and parser contract, once for each product.
    """
    totals: dict[tuple[str, str], _StateTotal] = {}
    # States as the CDE spells them, from the file's numeric state code: an
    # ORI's first two characters are the FBI's spelling (Nebraska ``NB``).
    # Keyed by the kept agency's full nine-character ORI: a federal agency
    # (numeric 98, FS) and a local one can share the seven characters, as the
    # Tennessee Valley Authority and Knoxville do in 2025, and each keeps its
    # own state whichever line comes last (Codex, PR 449 review).
    if agencies is None:
        agencies = _agencies(records)
    state_of = {agency.ori: agency.postal_state for agency in agencies}

    def state(subject_code: str) -> str:
        return state_of.get(subject_code, subject_code[:2])

    def total(product_id: str, state: str) -> _StateTotal:
        return totals.setdefault((product_id, state), _StateTotal())

    for product in PRODUCTS:
        for record in records:
            total(product.product_id, record.postal_state).lines += 1
        for record in repeats:
            total(product.product_id, record.postal_state).repeated_lines += 1
    for row in participation_rows:
        product_id, subject_code = row[0], row[4]
        total(product_id, state(subject_code)).agencies.add(subject_code)
    for row in observation_rows:
        product_id, measure_id, subject_code, value = row[0], row[3], row[5], row[15]
        if value is not None and measure_id.endswith(":offense:absolute_total"):
            total(product_id, state(subject_code)).reported_offenses += int(value)
    return totals


def _record_state_totals(
    cursor: Any,
    release_key: str,
    year: int,
    totals: Mapping[tuple[str, str], _StateTotal],
) -> None:
    """Write the year's per-state totals; an unchanged row is not touched."""
    cursor.execute(
        "DELETE FROM control.fbi_return_a_state_total"
        " WHERE release_key = %s AND data_year = %s"
        " AND NOT ((product_id, state_code) IN %s)",
        (release_key, year, tuple(totals) or (("", ""),)),
    )
    for (product_id, state), item in sorted(totals.items()):
        cursor.execute(
            """
            INSERT INTO control.fbi_return_a_state_total AS total (
                release_key, data_year, product_id, state_code, line_count,
                repeated_lines, agency_count, reported_offenses
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (release_key, data_year, product_id, state_code)
            DO UPDATE SET line_count = EXCLUDED.line_count,
                          repeated_lines = EXCLUDED.repeated_lines,
                          agency_count = EXCLUDED.agency_count,
                          reported_offenses = EXCLUDED.reported_offenses
             WHERE (total.line_count, total.repeated_lines,
                    total.agency_count, total.reported_offenses)
                   IS DISTINCT FROM (EXCLUDED.line_count,
                                     EXCLUDED.repeated_lines,
                                     EXCLUDED.agency_count,
                                     EXCLUDED.reported_offenses)
            """,
            (
                release_key,
                year,
                product_id,
                state,
                item.lines,
                item.repeated_lines,
                len(item.agencies),
                item.reported_offenses,
            ),
        )


def _loaded_since_published(cursor: Any, release_key: str) -> bool:
    """Whether a year of the release was loaded after the release was published."""
    cursor.execute(
        """
        SELECT EXISTS (
            SELECT 1 FROM control.fbi_return_a_year AS loaded
             WHERE loaded.release_key = %s
               AND loaded.loaded_at > (
                   SELECT MIN(published_at)
                     FROM silver_fbi.dim_ucr_dataset_release
                    WHERE release_key = %s AND product_id = ANY(%s)))
        """,
        (release_key, release_key, [product.product_id for product in PRODUCTS]),
    )
    return bool(cursor.fetchone()[0])


def publish(cursor: Any, release_key: str, refresh_date: date | None = None) -> None:
    """Mark the release reconciled and published, with its true extent.

    ``refresh_date`` (the newest file's ``Last-Modified``) moves the
    release's refresh date forward, never back.
    """
    # Months far below an agency's usual (ADR-0012 amendment), read by each
    # product's rate refresh below.
    cursor.execute("SELECT gold_fbi.refresh_return_a_low_reports(%s)", (release_key,))
    for product in PRODUCTS:
        cursor.execute(
            """
            WITH extent AS (
                SELECT MIN(period_start) AS first_month,
                       MAX(period_start) FILTER (WHERE value_status = 'reported')
                           AS last_month,
                       COUNT(*) AS rows
                FROM silver_fbi.fact_crime_observation
                WHERE product_id = %(product)s AND release_key = %(release)s
            )
            UPDATE silver_fbi.dim_ucr_dataset_release AS release
               SET period_start = TO_CHAR(extent.first_month, 'MM-YYYY'),
                   period_end = TO_CHAR(extent.last_month, 'MM-YYYY'),
                   max_data_month = TO_CHAR(extent.last_month, 'MM/YYYY'),
                   source_record_count = extent.rows,
                   refresh_date = GREATEST(
                       release.refresh_date,
                       COALESCE(%(refresh)s::date, release.refresh_date)),
                   parser_contract_version = COALESCE((
                       SELECT STRING_AGG(DISTINCT COALESCE(loaded.parser_contract, capture.payload_schema_version),
                                         ',' ORDER BY COALESCE(loaded.parser_contract, capture.payload_schema_version))
                         FROM control.fbi_return_a_year AS loaded
                         JOIN raw_capture.response_capture AS capture
                           ON capture.capture_id = loaded.capture_id
                        WHERE loaded.release_key = %(release)s),
                       release.parser_contract_version),
                   status = 'published', reconciled_at = NOW(),
                   published_at = NOW(), updated_at = NOW()
              FROM extent
             WHERE release.product_id = %(product)s
               AND release.release_key = %(release)s
               AND extent.last_month IS NOT NULL
            """,
            {
                "product": product.product_id,
                "release": release_key,
                "refresh": refresh_date,
            },
        )
        refresh_county_agency_rate(cursor, product.product_id)


@dataclass(frozen=True)
class _AlreadyLoaded:
    data_year: int
    last_modified: date | None


@dataclass(frozen=True)
class _StoredFiles:
    connection_factory: Callable[[], Any]

    def __call__(self, year: int) -> FetchedFile:
        fetched, _, _ = self.read(year, None, None)
        assert isinstance(fetched, FetchedFile)
        return fetched

    def read(
        self, year: int, ledger: _LedgerYear | None, newest_county: datetime | None
    ) -> tuple[FetchedFile | _AlreadyLoaded, UUID, str]:
        """Check standing-release evidence before touching a potentially large blob."""
        connection_factory = self.connection_factory
        database = connection_factory()
        try:
            with database.cursor() as cursor:
                standing = _standing_release(cursor)
                row = None
                if standing is not None:
                    cursor.execute(
                        """
                        SELECT capture.capture_id, capture.endpoint,
                               capture.http_status, capture.response_headers,
                               capture.source_revision, capture.payload_checksum,
                               loaded.payload_checksum
                          FROM control.fbi_return_a_year AS loaded
                          JOIN raw_capture.response_capture AS capture
                            ON capture.capture_id = loaded.capture_id
                         WHERE loaded.release_key = %s AND loaded.data_year = %s
                        """,
                        (standing[0], year),
                    )
                    row = cursor.fetchone()
        finally:
            database.close()
        if row is None:
            raise ReturnAFetchError(f"no stored Return A file for {year}")
        capture_id, endpoint, http_status, headers, revision, checksum, expected = row
        capture_id = UUID(str(capture_id))
        if endpoint != object_key(year):
            raise ReturnAFetchError(f"stored capture for {year} is {endpoint!r}")
        if checksum != expected:
            raise ReturnAFetchError(
                f"stored capture checksum disagrees with ledger for {year}"
            )
        modified = date.fromisoformat(revision[:10]) if revision else None
        if unchanged(ledger, checksum, newest_county):
            return _AlreadyLoaded(year, modified), capture_id, checksum
        if isinstance(headers, str):
            headers = json.loads(headers)
        fetched = FetchedFile(
            data_year=year,
            object_key=endpoint,
            payload=load_captured_payload(connection_factory, capture_id),
            last_modified=modified,
            http_status=int(http_status),
            response_headers=dict(headers or {}),
        )

        return fetched, capture_id, checksum


def stored_files(connection_factory: Callable[[], Any]) -> _StoredFiles:
    """Replay only the ledger's original capture. Never create a provider request."""
    return _StoredFiles(connection_factory)


def load(
    connection_factory: Callable[[], Any],
    years: Sequence[int],
    *,
    fetch: Callable[[int], FetchedFile] | None = None,
    publish_release: bool = True,
    may_be_unpublished: int | None = None,
) -> dict[str, Any]:
    """Capture, load and publish the requested years; resumable and idempotent.

    ``may_be_unpublished`` names the one year (the scheduled run's newest
    registered year) whose "not found" means "not published yet" while it
    has never been loaded: it is recorded ``not_published`` and does not hold
    the release back. Any other year's refusal is a failure.
    """
    # Resolved per call, not bound as a default, so a test boundary stub of
    # ``fetch_year`` reaches the scheduled task too.
    fetch = fetch or fetch_year
    lock = connection_factory()
    try:
        lock.autocommit = True
        with lock.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_lock(%s)", (LOCK_KEY,))
        control = CaptureControl(connection_factory, source_code=SOURCE_CODE)
        run_id = control.start_run(watermark={"return_a_years": list(years)})
    except BaseException:
        lock.close()
        raise
    results: list[YearResult] = []
    failed: list[YearResult] = []
    release_key: str | None = None
    published = False
    try:
        database = connection_factory()
        try:
            with database.cursor() as cursor:
                standing = _standing_release(cursor)
                ledger = _ledger(cursor, standing[0]) if standing else {}
                unpublished_load = standing is not None and _loaded_since_published(
                    cursor, standing[0]
                )
                newest_county = _newest_county_added(cursor)
            database.commit()

            captured = []
            for year in years:
                # A year whose signed URL or download fails is recorded (its
                # request is marked failed in the capture ledger) and the run
                # moves on to the next year; a rerun picks it up.
                try:
                    if isinstance(fetch, _StoredFiles):
                        captured.append(
                            fetch.read(year, ledger.get(year), newest_county)
                        )
                        continue
                    captured.append(
                        _capture_year(
                            connection_factory,
                            control,
                            run_id,
                            year,
                            fetch,
                            unpublished_ok=(
                                year == may_be_unpublished and year not in ledger
                            ),
                        )
                    )
                except YearNotPublished:
                    logger.info("Return A %s is not published yet", year)
                    results.append(YearResult(year, "not_published"))
                except Exception as error:
                    logger.warning("Return A %s could not be fetched: %s", year, error)
                    failed.append(YearResult(year, "fetch_failed", error=repr(error)))
            if not captured and failed:
                raise YearsFailed(f"no Return A year could be fetched: {failed}")
            modified = [
                file.last_modified for file, _, _ in captured if file.last_modified
            ]
            newest_modified = max(modified) if modified else None
            if standing:
                release_key = standing[0]
            elif captured:
                release_key = (newest_modified or datetime.now(UTC).date()).isoformat()

            changed = False
            if captured:
                with database.cursor() as cursor:
                    _ensure_release(cursor, release_key, captured[0][1], run_id)
                    counties = _county_reference(cursor)
                database.commit()
            for fetched, capture_id, checksum in captured:
                if isinstance(fetched, _AlreadyLoaded) or unchanged(
                    ledger.get(fetched.data_year), checksum, newest_county
                ):
                    results.append(YearResult(fetched.data_year, "already_loaded"))
                    continue
                try:
                    text = unzip_text(fetched.payload)
                    records = list(iter_records(text))
                    wrong = sorted({r.data_year for r in records} - {fetched.data_year})
                    if wrong:
                        raise ValueError(
                            f"reta-{fetched.data_year}.zip holds records for {wrong}"
                        )
                    with database.cursor() as cursor:
                        result = _load_year(
                            cursor,
                            run_id=run_id,
                            release_key=release_key,
                            year=fetched.data_year,
                            capture_id=capture_id,
                            records=records,
                            counties=counties,
                        )
                        _record_ledger(
                            cursor,
                            release_key,
                            fetched.data_year,
                            capture_id,
                            checksum,
                            result,
                        )
                        _record_state_totals(
                            cursor, release_key, fetched.data_year, result.state_totals
                        )
                    database.commit()
                except Exception as error:
                    # One bad file never costs the other years: its rows roll
                    # back whole and the run carries on.
                    database.rollback()
                    logger.warning(
                        "Return A %s capture %s could not be loaded: %s",
                        fetched.data_year,
                        capture_id,
                        error,
                    )
                    failed.append(
                        YearResult(fetched.data_year, "load_failed", error=repr(error))
                    )
                    continue
                except BaseException:
                    database.rollback()
                    raise
                logger.info("Return A %s loaded: %s", fetched.data_year, result)
                results.append(result)
                earlier = ledger.get(fetched.data_year)
                # A year read again under a new parser contract changes what
                # the release says it was read with, even with no row changed.
                changed = changed or bool(
                    result.inserted
                    or result.updated
                    or result.deleted
                    or (
                        earlier is not None
                        and earlier.parser_contract != PARSER_VERSION
                    )
                )
            # The release publishes only once every requested year is in, and
            # only when a row changed or it was not published yet: an
            # unchanged week rewrites nothing, not even the release row.
            # A release already serving is revised in place, so a year that
            # failed keeps its earlier rows and the rows that did change must
            # reach the county rates now; a first release waits for every year.
            serving = standing is not None and standing[2] == "published"
            # A run that stopped after loading a year but before publishing
            # left the county rates behind it; this run finds the year
            # already loaded, so it must still publish.
            changed = changed or unpublished_load
            if (
                publish_release
                and captured
                and (changed or not serving)
                and (serving or not failed)
            ):
                with database.cursor() as cursor:
                    publish(cursor, release_key, newest_modified)
                database.commit()
                published = True
        finally:
            database.close()
        if failed:
            control.finish_run(
                run_id,
                status="failed",
                error=YearsFailed(
                    "years not loaded: "
                    + ", ".join(
                        f"{r.data_year} ({r.status}: {(r.error or '')[:2000]})"
                        for r in failed
                    )
                ),
            )
        else:
            control.finish_run(run_id, status="success")
    except BaseException as error:
        control.finish_run(run_id, status="failed", error=error)
        raise
    finally:
        lock.close()
    if published:
        from data_ingestion_toolbox.glossary import emit_latest_publisher_ready

        emit_latest_publisher_ready(connection_factory, publisher_schema="gold_fbi")
    return {
        "run_id": str(run_id),
        "release_key": release_key,
        "published": published,
        "years": [
            {key: value for key, value in vars(result).items() if key != "state_totals"}
            for result in sorted(results + failed, key=_by_year)
        ],
        "failed_years": [result.data_year for result in failed],
    }


def load_registered_years(connection_factory: Callable[[], Any]) -> dict[str, Any]:
    """The scheduled run: every registered year, the newest allowed to be absent."""
    from .registry import registered_years

    years = registered_years()
    return load(connection_factory, years, may_be_unpublished=years[0])


def _by_year(result: YearResult) -> int:
    return -result.data_year


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Load FBI Return A master files.")
    parser.add_argument(
        "--years",
        default="2025-2015",
        help="e.g. 2025-2015 or 2023,2024 (default 2025-2015)",
    )
    parser.add_argument(
        "--no-publish", action="store_true", help="load without publishing the release"
    )
    parser.add_argument("--skip-rollups", action="store_true")
    parser.add_argument(
        "--from-stored",
        action="store_true",
        help="reread each year's file from raw_capture instead of downloading it",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)

    from data_ingestion_toolbox.fbi_ucr.schema import _get_hook, ensure_fbi_schema

    hook = _get_hook()
    ensure_fbi_schema(hook)
    summary = load(
        hook.get_conn,
        parse_years(args.years),
        fetch=stored_files(hook.get_conn) if args.from_stored else None,
        publish_release=not args.no_publish,
    )
    print(json.dumps(summary, indent=2, default=str))
    if summary["failed_years"]:
        # Exit non-zero so the operator reruns; loaded years are skipped then.
        return 1
    if not args.no_publish and not args.skip_rollups:
        from data_ingestion_toolbox.semantics.rollups import refresh_calendar_rollups

        with hook.get_conn() as connection:
            print(
                json.dumps({"rollups": refresh_calendar_rollups(connection, "FBI_UCR")})
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
