"""Export gold relations to immutable Parquet files (ADR-0016).

The export is a read. It writes nothing to the database: its ledger is the
manifest on disk. Rows reach DuckDB as the text Postgres prints (`COPY ... TO
STDOUT`), so a `numeric` is parsed into an exact decimal and never passes
through floating point, and the same code is exercised by unit tests with a
stand-in reader.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import shutil
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from pathlib import Path
from typing import Any, Protocol

from data_ingestion_toolbox.analytics_export.catalog import (
    CATALOG_DIRECTORY,
    CATALOG_NAME,
    alternates,
    build_catalog,
)
from data_ingestion_toolbox.analytics_export.decimals import widest_decimal
from data_ingestion_toolbox.analytics_export.manifest import (
    MANIFEST_DIRECTORY,
    DatasetState,
    Manifest,
    PartitionFile,
    publish_manifest,
    read_current_manifest,
)
from data_ingestion_toolbox.analytics_export.registry import Dataset
from data_ingestion_toolbox.analytics_export.target import (
    DATA_DIRECTORY,
    UNPUBLISHED_DIRECTORY,
    SUPERSEDED_DIRECTORY,
    DirectoryTarget,
    ExportTargetError,
    announce_placing_again,
    open_target,
    sha256_of,
)

LOGGER = logging.getLogger(__name__)

EXPORT_ROOT_SETTING = "ANALYTICS_EXPORT_ROOT"
SCRATCH_SETTING = "ANALYTICS_SCRATCH_DIR"
MEMORY_LIMIT_SETTING = "ANALYTICS_DUCKDB_MEMORY_LIMIT"
THREADS_SETTING = "ANALYTICS_DUCKDB_THREADS"
#: DuckDB's own memory while a partition is staged, hashed and written. The
#: export process peaks at about this much: measured on the FBI history
#: files of 2026-12-21 (0.6 to 7.7 million rows, 0.5 to 2.6 GB of CSV), it
#: peaked at 2.1 to 4.1 GB with 4GB and 4 threads, the old setting, and at
#: 1.07 to 1.12 GB with 1GB and 2 threads, taking 2.1 to 2.4 times as long.
#: Above the limit DuckDB spills to the scratch folder, so a larger
#: partition is slower, not refused. The stack shares the PC with other
#: work (`stack-memory-cap`), so the default is the small one; give a run
#: more with `--memory-limit` or `ANALYTICS_DUCKDB_MEMORY_LIMIT`.
DEFAULT_MEMORY_LIMIT = "1GB"
DEFAULT_THREADS = 2
_MEMORY_LIMIT = re.compile(
    r"^[0-9]+(\.[0-9]+)?\s*(KB|MB|GB|KiB|MiB|GiB)$", re.IGNORECASE
)
#: Per-dataset checkpoints, so a run that stops part way through a large
#: dataset resumes at the next partition instead of reading it all again.
PROGRESS_DIRECTORY = "progress"
_CHECKPOINT_EVERY = 10
#: One verified copy per line: data path, byte count and SHA-256, tab-separated.
WRITTEN_LIST = f"{PROGRESS_DIRECTORY}/files_written.txt"
#: A data file's name: the fingerprint of its rows. Only a file so named,
#: at a path a manifest of this root or the export's list of written files records, is the
#: export's to move (`_recorded`); anything else is left where it is.
_OWN_FILE = re.compile(r"[0-9a-f]{32}\.parquet")
#: The folder name Hive readers (DuckDB, Polars, pyarrow) take as a null key.
NULL_PARTITION = "__HIVE_DEFAULT_PARTITION__"

#: DuckDB types whose exact sum is compared with Postgres after a write.
_EXACT_PREFIXES = ("DECIMAL", "BIGINT", "INTEGER", "SMALLINT")

Column = tuple[str, str]


class AnalyticsExportError(RuntimeError):
    """The export refused to publish: a path, a mismatch, or a held row."""


class GoldReader(Protocol):
    """What the export needs from gold. Implemented over Postgres and, in
    unit tests, over a local stand-in."""

    def begin(self) -> None: ...

    def end(self) -> None: ...

    def publisher_state(self, schema: str) -> tuple[str | None, str | None] | None:
        """(source watermark, publication time) of a source, or `None`."""

    # Optional: `live_publisher_state(schema)`, the same pair from the
    # source's own view, asked for when `publisher_state` goes backwards.

    def columns(
        self, dataset: Dataset, only: Mapping[str, str] | None = None
    ) -> list[Column]:
        """Exported column names with their DuckDB types, in order. `only`
        is the run's partition limit, for a reader that measures values."""

    def partitions(self, dataset: Dataset) -> list[dict[str, Any]]: ...

    def write_csv(
        self,
        dataset: Dataset,
        columns: Sequence[Column],
        keys: Mapping[str, Any],
        path: Path,
    ) -> None:
        """One partition as Postgres CSV with a header: NULL unquoted and
        empty, every other value as Postgres prints it."""

    def figures(
        self,
        dataset: Dataset,
        exact_columns: Sequence[str],
        keys: Mapping[str, Any],
    ) -> tuple[int, dict[str, Decimal | None]]:
        """Row count and the exact sum of each named column, from gold."""


@dataclass
class DatasetOutcome:
    key: str
    status: str  # skipped | unchanged | changed | failed
    files_written: int = 0
    bytes_written: int = 0
    rows: int = 0
    error: str | None = None


@dataclass
class ExportListing:
    """Candidate names for one run, never evidence of presence or ownership."""

    data: set[str]
    unpublished: set[str]

    @classmethod
    def scan(cls, target: DirectoryTarget) -> ExportListing:
        return cls(
            set(target.files(DATA_DIRECTORY)),
            set(target.files(UNPUBLISHED_DIRECTORY)),
        )


@dataclass
class ExportSummary:
    snapshot_id: str | None
    outcomes: list[DatasetOutcome] = field(default_factory=list)
    #: Why the catalog in place does not name the current snapshot, when a
    #: build failed and the run's last try did too. The caller must fail.
    #: `None` when it is in place, or only held open by another program.
    catalog_error: str | None = None
    listing: ExportListing | None = field(default=None, repr=False, compare=False)

    @property
    def files_written(self) -> int:
        return sum(item.files_written for item in self.outcomes)

    @property
    def failures(self) -> list[DatasetOutcome]:
        return [item for item in self.outcomes if item.status == "failed"]


def resolve_export_root(
    variable_reader: Callable[[str], str] | None = None,
    environment: Mapping[str, str] | None = None,
) -> Path:
    """Where this deployment keeps the files, or a refusal to guess.

    No default, for the reason `capture_export.resolve_export_root` gives: a
    default would be a path inside the container.
    """
    source = os.environ if environment is None else environment
    configured = str(source.get(EXPORT_ROOT_SETTING, "")).strip()
    if not configured and variable_reader is not None:
        configured = str(variable_reader(EXPORT_ROOT_SETTING) or "").strip()
    if not configured:
        raise AnalyticsExportError(
            f"{EXPORT_ROOT_SETTING} is not set. Point it at a writable folder "
            "outside the database volume (ADR-0016 rule 8)."
        )
    return Path(configured)


def export_datasets(
    reader: GoldReader,
    root: Path,
    datasets: Sequence[Dataset],
    *,
    full: bool = False,
    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    threads: int | str = DEFAULT_THREADS,
    scratch_directory: str | Path | None = None,
    only: Mapping[str, str] | None = None,
    keep_going: bool = False,
    catalog: Callable[..., Path] = build_catalog,
) -> ExportSummary:
    """Bring the files in line with gold, rewriting nothing that is unchanged.

    The manifest is published after each dataset, so a run that stops keeps
    what it finished and the next run resumes from there.

    `only` limits the run to partitions whose keys have these values (a
    pilot). Files of other partitions are kept as they are, and the dataset
    is recorded as incomplete until a run without `only` has read it all.

    `keep_going`: a dataset that fails (a refused check, a statement past the
    reader's timeout) is recorded as `failed` with its reason and the run
    goes on to the next; nothing of it is published, and its checkpoint is
    kept. Without it, the first failure stops the run.

    A run that stopped is put right by the next one, whatever that run then
    exports (`_settle`): nothing but the files on disk and the current
    manifest says what is left to do. A new file is written to `unpublished/`
    and enters `data/` only as its manifest is published, and a replaced
    file leaves `data/` only once the catalog in place names the snapshot
    that replaced it, so the catalog never names a file that is gone (rule
    10). When the catalog is held open by another program the files wait;
    when its build fails, `catalog_error` says so and the caller must fail.
    """
    import duckdb

    memory_limit = check_memory_limit(memory_limit)
    threads = check_threads(threads)

    target = open_target(root)
    target.root.mkdir(parents=True, exist_ok=True)
    # One whole-root comparison, even on a skip. Share the names with the
    # last install and the unrecorded-file report. Writes below add candidates
    # as they happen. Skip, resume and promotion still inspect the files.
    listing = ExportListing.scan(target)
    target.report_temporaries(
        listing.unpublished, PROGRESS_DIRECTORY, MANIFEST_DIRECTORY, CATALOG_DIRECTORY
    )
    announce_placing_again()
    # Scratch is local and outside the root (rule 8): converting a partition
    # is many small writes, and the root may be a network share.
    scratch = Path(
        tempfile.mkdtemp(prefix="analytics-export-", dir=scratch_directory or None)
    )
    engines: list[Any] = []

    def engine() -> Any:
        """DuckDB, started for the first dataset that is read: a run that
        skips every dataset (an unchanged publication) does not start it."""
        if not engines:
            engines.append(duckdb.connect())
            engines[0].execute(f"SET memory_limit = '{memory_limit}'")
            engines[0].execute(f"SET threads = {int(threads)}")
            engines[0].execute(
                f"SET temp_directory = '{(scratch / 'duckdb').as_posix()}'"
            )
        return engines[0]

    current = read_current_manifest(target)
    started = now()
    snapshot_id = started.strftime("%Y%m%dT%H%M%SZ")
    summary = ExportSummary(snapshot_id=None, listing=listing)
    try:
        settled, summary.catalog_error = _settle(catalog, target, current, listing)
        for dataset in datasets:
            prior = current.datasets.get(dataset.key) if current else None
            try:
                # Inside the try: a database that is gone fails this dataset
                # under keep_going, as a failed query does.
                reader.begin()
                state, outcome = _export_dataset(
                    engine,
                    reader,
                    target,
                    scratch,
                    dataset,
                    prior,
                    listing=listing,
                    full=full,
                    only=dict(only or {}),
                    snapshot_id=snapshot_id,
                    now=now,
                )
            except Exception as error:
                if not keep_going:
                    raise
                LOGGER.error("%s failed: %s", dataset.key, error)
                summary.outcomes.append(
                    DatasetOutcome(
                        dataset.key,
                        "failed",
                        error=f"{type(error).__name__}: {error}".strip()[:500],
                    )
                )
                continue
            finally:
                reader.end()
            summary.outcomes.append(outcome)
            if state is None:
                continue
            try:
                _promote(target, state, listing)
            except ExportTargetError as error:
                if not keep_going:
                    raise
                outcome.status = "failed"
                outcome.error = str(error)
                continue
            datasets_now = dict(current.datasets) if current else {}
            datasets_now[dataset.key] = state
            current = Manifest(
                snapshot_id=snapshot_id,
                created_at=started.isoformat(),
                datasets=datasets_now,
            )
            publish_manifest(target, current)
            _finish_progress(target, dataset.key)
            summary.snapshot_id = snapshot_id
            if _stray_files(target, current, state, listing):
                # The whole root when an earlier dataset's files still wait.
                settled, summary.catalog_error = _settle(
                    catalog, target, current, listing, state if settled else None
                )
        if not settled:  # one more try for what waits
            settled, summary.catalog_error = _settle(catalog, target, current, listing)
    finally:
        for started in engines:
            started.close()
        shutil.rmtree(scratch, ignore_errors=True)
    return summary


def _staged(path: str) -> str:
    """Where a data file waits until a manifest names it."""
    return UNPUBLISHED_DIRECTORY + path[len(DATA_DIRECTORY) :]


def _promote(
    target: DirectoryTarget, state: DatasetState, listing: ExportListing
) -> None:
    """Check the entire dataset before the first move. Never replace a live file."""
    ready = []
    for item in state.files:
        staged = _staged(item.path)
        waiting = target.exists(staged)
        if waiting:
            _verify(target, staged, item)
        if target.exists(item.path):
            _verify(target, item.path, item)
        elif waiting:
            ready.append(staged)
        else:
            raise AnalyticsExportError(
                f"{item.path} is gone; is another export running?"
            )
    for staged in ready:
        # Record each move, even if a later partition fails. An identical
        # destination can leave both names, so keep the staging candidate.
        listing.data.add(target.move(staged, DATA_DIRECTORY))


def _settle(
    catalog: Callable[..., Path],
    target: DirectoryTarget,
    manifest: Manifest | None,
    listing: ExportListing,
    state: DatasetState | None = None,
) -> tuple[bool, str | None]:
    """Bring the catalog and `data/` in line with `manifest`: at the start
    of every run for the whole root, and for one dataset (`state`) after it
    is published. Returns (in line?, the catalog build's error if it failed).

    The catalog comes first. While the one in place does not name
    `manifest` (held open, or its build failed), no file moves: it may
    still name a file this would move. Repeating this is harmless.
    """
    error = None
    # Before the catalog, and whether or not it can be built: a pass that
    # was published must not be resumed by a later one.
    unfinished = set() if state else _unfinished_files(target, manifest)
    try:
        in_place = (
            _catalog_in_place(catalog, target, manifest)
            if manifest is not None
            else not alternates(target.root)
        )
    except Exception as failure:  # the files and manifest stand without it
        LOGGER.error("the catalog could not be built: %s", failure)
        in_place, error = False, f"{type(failure).__name__}: {failure}"
    if in_place:
        _move_replaced_aside(target, manifest, state, unfinished, listing)
    else:
        LOGGER.warning("no file leaves data/ until the catalog is in place")
    return in_place, error


def install_catalog(
    root: str | Path,
    catalog: Callable[..., Path] = build_catalog,
    *,
    listing: ExportListing | None = None,
) -> Any:
    """Ensure the current catalog is installed and settle any deferred moves."""
    target = open_target(root)
    # Read the final pointer even after a successful settle. A later dataset
    # can rewrite the same snapshot without replacing any files. Passing the
    # manifest enables reuse only for its exact digest and reader root.
    manifest = read_current_manifest(target)
    if catalog is build_catalog:
        built = catalog(target.root, manifest=manifest, refresh_definitions=True)
    else:
        # Custom final installers have always received just the root.
        built = catalog(target.root)
    main = target.root / CATALOG_DIRECTORY / CATALOG_NAME
    if built is not None and Path(built) == main and not alternates(target.root):
        # The last try may be the first that succeeded. Reuse names only,
        # with fresh checkpoint, path and byte checks before retirement.
        _move_replaced_aside(
            target,
            manifest,
            None,
            _unfinished_files(target, manifest),
            listing or ExportListing.scan(target),
        )
    return built


def check_memory_limit(value: str) -> str:
    """A DuckDB memory limit such as `1GB`, or a refusal. It is written into
    a `SET` statement, so nothing else is accepted."""
    text = str(value).strip()
    if not _MEMORY_LIMIT.match(text):
        raise AnalyticsExportError(
            f"memory limit {value!r} is not a size such as 512MB or 2GB"
        )
    return text


def check_threads(value: int | str) -> int:
    try:
        count = int(value)
    except (TypeError, ValueError):
        count = 0
    if count < 1:
        raise AnalyticsExportError(f"threads {value!r} is not a whole number from 1")
    return count


def _catalog_in_place(
    catalog: Callable[..., Path], target: DirectoryTarget, manifest: Manifest
) -> bool:
    """Ensure a catalog for `manifest`; True once it is the catalog in
    place, False when the old one is held open and the new one was left
    beside it. A build that fails raises."""
    built = catalog(target.root, manifest=manifest)
    if Path(built) != target.root / CATALOG_DIRECTORY / CATALOG_NAME:
        return False
    # An older catalog a reader still holds open names the replaced files.
    return not alternates(target.root)


def _stray_files(
    target: DirectoryTarget,
    manifest: Manifest | None,
    state: DatasetState | None,
    listing: ExportListing | None = None,
) -> list[str]:
    """Files under `data/` (one dataset's, given `state`) named as the
    export names its files that `manifest` does not name. Windows aliases
    can protect a live file, never establish ownership of a stray."""
    states = manifest.datasets.values() if manifest else ()
    root = target.root.absolute().as_posix().removeprefix("//?/").casefold()

    def live_name(path: str) -> str:
        path = path.replace("\\", "/").removeprefix("//?/").casefold()
        path = path.removeprefix(root.rstrip("/") + "/")
        return "/".join(part.rstrip(". ") for part in path.split("/"))

    named = {live_name(item.path) for each in states for item in each.files}
    folder = f"{DATA_DIRECTORY}/{state.source}/{state.dataset}/" if state else ""
    candidates = listing.data if listing else target.files(DATA_DIRECTORY)
    # Always compare against the latest manifest. A name can outlive its
    # file in this run's listing. Only probe non-live candidates on disk.
    return sorted(
        path
        for path in candidates
        if path.startswith(folder)
        and path.casefold() not in named
        and _OWN_FILE.fullmatch(path.rsplit("/", 1)[-1])
        and target.exists(path)
    )


def unrecorded_files(
    root: str | Path, *, listing: ExportListing | None = None
) -> list[str]:
    """Files under `data/` named like the export's that the snapshot does
    not name and no record of this root says the export wrote. They are
    left where they are, so a reader of the folder (not of the catalog or
    the manifest) counts their rows; the caller reports them."""
    target = open_target(root)
    strays = _stray_files(target, read_current_manifest(target), None, listing)
    unknown = sorted(set(strays) - _recorded(target, strays)) if strays else []
    for path in unknown:
        LOGGER.warning("%s is not a file this export wrote; left in data/", path)
    return unknown


def _recorded(target: DirectoryTarget, paths: Sequence[str]) -> set[str]:
    """Match each physical candidate independently, including staging mirrors.

    Legacy path-only entries prove nothing by themselves. A checkpoint or
    historical manifest can still identify the bytes of an older export.
    """
    wanted = set(paths)
    found: set[str] = set()

    def check(path: str, size: int, digest: str) -> None:
        if not path.startswith(DATA_DIRECTORY + "/"):
            return
        for place in (path, _staged(path)):
            if (
                place in wanted
                and place not in found
                and target.matches(place, size, digest)
            ):
                found.add(place)

    for line in (target.read_text(WRITTEN_LIST) or "").splitlines():
        fields = line.split("\t")
        if len(fields) == 3 and fields[1].isdecimal():
            check(fields[0], int(fields[1]), fields[2])
    for name in target.files(PROGRESS_DIRECTORY):
        if found == wanted:
            return found
        if name.endswith(".json"):
            progress = _unfinished(target, Path(name).stem)
            if progress:
                for item in progress["files"]:
                    check(item["path"], item["bytes"], item["sha256"])
    for name in reversed(target.files(MANIFEST_DIRECTORY)):
        if found == wanted:
            break
        if not name.endswith(".json"):
            continue
        try:
            previous = Manifest.from_json(target.read_text(name) or "{}")
        except (ValueError, KeyError, TypeError, AttributeError):
            continue  # not a manifest
        if name == f"{MANIFEST_DIRECTORY}/{previous.snapshot_id}.json":
            for state in previous.datasets.values():
                for item in state.files:
                    check(item.path, item.bytes, item.sha256)
    return found


def skip_decision(
    reader: GoldReader,
    target: DirectoryTarget,
    dataset: Dataset,
    prior: DatasetState | None,
    *,
    full: bool = False,
    only: Mapping[str, str] | None = None,
) -> tuple[tuple[str | None, str | None] | None, bool]:
    """(publication state, skip?) for one dataset: rule 5, step 1. The
    export and `--dry-run` both ask this, so a dry run reports what a run
    with the same flags would do. Call it inside `reader.begin()`."""
    only = dict(only or {})
    for name in only:
        if name not in dataset.partition_by:
            raise AnalyticsExportError(
                f"{dataset.key} is not partitioned by {name!r}; it cannot be "
                "limited by it."
            )
    published = (
        reader.publisher_state(dataset.publisher_schema)
        if dataset.publisher_schema
        else None
    )
    if published is not None and prior is not None and _older(published, prior):
        # A copy older than what this dataset was exported at (the scheduled
        # run reads the glossary's copy, which can lag a command-line
        # export of the live view). Ask the source's own view; only it may
        # take the state back, as a real correction would.
        live = getattr(reader, "live_publisher_state", None)
        if live is not None:
            published = live(dataset.publisher_schema)
    watermark, published_at = published if published else (None, None)
    skip = (
        not full
        and not only
        and prior is not None
        and prior.complete
        and published is not None
        and prior.registry_version == dataset.version
        and (prior.source_watermark, prior.gold_published_at)
        == (watermark, published_at)
        and all(target.exists(item.path) for item in prior.files)
    )
    return published, skip


def _export_dataset(
    start_engine: Callable[[], Any],
    reader: GoldReader,
    target: DirectoryTarget,
    scratch: Path,
    dataset: Dataset,
    prior: DatasetState | None,
    *,
    listing: ExportListing,
    full: bool,
    only: Mapping[str, str],
    snapshot_id: str,
    now: Callable[[], datetime],
) -> tuple[DatasetState | None, DatasetOutcome]:
    published, skip = skip_decision(
        reader, target, dataset, prior, full=full, only=only
    )
    watermark, published_at = published if published else (None, None)
    if skip:
        assert prior is not None
        # Gold has published nothing since: a pass that stopped part way
        # (a --full, or one the glossary copy has not caught up with) is
        # abandoned, so no later pass resumes from rows read before today.
        if _unfinished(target, dataset.key):
            _finish_progress(target, dataset.key)
        return None, DatasetOutcome(dataset.key, "skipped", rows=prior.rows)

    signature = {
        "registry_version": dataset.version,
        "source_watermark": watermark,
        "gold_published_at": published_at,
        "only": dict(sorted(only.items())),
    }
    engine = start_engine()
    progress = _read_progress(target, dataset, signature)
    if progress is not None:
        # Resuming: the columns were measured when this pass began.
        columns = [tuple(column) for column in progress["columns"]]
        done = {
            _keys_id(item["keys"]): PartitionFile(**item) for item in progress["files"]
        }
        LOGGER.info("%s: resuming after %d partitions", dataset.key, len(done))
    else:
        columns = _never_narrower(reader.columns(dataset, only), prior)
        done = {}
    names = [name for name, _ in columns]
    for required in (*dataset.partition_by, *dataset.sort_by):
        if required not in names:
            raise AnalyticsExportError(
                f"{dataset.key}: {dataset.relation} has no column {required!r}"
            )
    exact = [name for name, kind in columns if kind.startswith(_EXACT_PREFIXES)]
    known = {_keys_id(item.keys): item for item in prior.files} if prior else {}
    same_shape = (
        prior is not None
        and prior.columns == [list(c) for c in columns]
        and prior.partition_by == list(dataset.partition_by)
    )

    if only and prior is not None and prior.files and not same_shape:
        # A limited run keeps the other partitions' files only when they
        # share its columns; otherwise the snapshot would name the chosen
        # partitions alone and every other file would move to superseded/.
        raise AnalyticsExportError(
            f"{dataset.key}: a run limited by {dict(only)} would change the "
            "dataset's columns or partitioning, which would drop every other "
            "partition from the snapshot. Run it without --only."
        )

    def chosen(keys: Mapping[str, Any]) -> bool:
        return all(str(keys[name]) == value for name, value in only.items())

    # A limited run keeps every other partition's file as the snapshot has it.
    files: list[PartitionFile] = (
        [item for item in prior.files if not chosen(item.keys)]
        if only and prior and same_shape
        else []
    )
    outcome = DatasetOutcome(dataset.key, "unchanged")
    newest: str | None = prior.newest_period if only and prior else None
    if progress is not None:
        newest = progress["newest_period"]
    pending = 0

    def checkpoint(force: bool = False) -> None:
        nonlocal pending
        pending += 1
        if force or pending >= _CHECKPOINT_EVERY:
            _write_progress(target, dataset, signature, columns, files, newest)
            pending = 0

    for keys in reader.partitions(dataset):
        if not chosen(keys):
            continue
        resumed = done.get(_keys_id(keys))
        if resumed is not None and _intact(target, resumed):
            files.append(resumed)
            continue
        csv_path = scratch / "partition.csv"
        reader.write_csv(dataset, columns, keys, csv_path)
        _stage(engine, csv_path, columns)
        rows, fingerprint = _fingerprint(engine, columns)
        if rows == 0:
            continue
        if dataset.period_column:
            period = engine.execute(
                f'SELECT max("{dataset.period_column}")::VARCHAR FROM stage'
            ).fetchone()[0]
            newest = max(filter(None, (newest, period)), default=None)

        # Rule 5, step 2: identical rows keep the file they already have.
        existing = known.get(_keys_id(keys))
        if (
            existing is not None
            and same_shape
            and existing.fingerprint == fingerprint
            and target.exists(existing.path)
        ):
            files.append(existing)
            checkpoint()
            continue

        _refuse_held_rows(engine, dataset)
        _reconcile(engine, reader, dataset, exact, keys, rows)
        relative = _partition_path(dataset, keys, fingerprint)
        built = scratch / "partition.parquet"
        order = ", ".join(f'"{name}"' for name in dataset.sort_by)
        engine.execute(
            "COPY (SELECT * FROM stage"
            + (f" ORDER BY {order}" if order else "")
            + f") TO '{built.as_posix()}' (FORMAT parquet, COMPRESSION zstd)"
        )
        checksum = sha256_of(built)
        size = built.stat().st_size
        if _where(target, relative) is None:
            # Not into data/: a reader of the folder would see these rows
            # beside the ones they replace until the manifest is published.
            target.put_file(
                built,
                _staged(relative),
                sha256=checksum,
                on_verified=lambda: target.append_line(
                    WRITTEN_LIST, f"{relative}\t{size}\t{checksum}"
                ),
            )
            listing.unpublished.add(_staged(relative))
            outcome.files_written += 1
            outcome.bytes_written += size
        files.append(
            PartitionFile(
                keys=dict(keys),
                path=relative,
                fingerprint=fingerprint,
                rows=rows,
                bytes=size,
                sha256=checksum,
            )
        )
        checkpoint(force=True)

    # The whole pass, so a run that stops before the manifest is published
    # resumes with nothing to read, and one that stops after it is known
    # as published (`_unfinished_files`).
    _write_progress(target, dataset, signature, columns, files, newest)
    paths_before = sorted(item.path for item in prior.files) if prior else None
    paths_after = sorted(item.path for item in files)
    if paths_before != paths_after:
        outcome.status = "changed"
    outcome.rows = sum(item.rows for item in files)
    state = DatasetState(
        source=dataset.source,
        dataset=dataset.name,
        relation=dataset.relation,
        kind=dataset.kind,
        sharing=dataset.sharing,
        registry_version=dataset.version,
        columns=[list(column) for column in columns],
        partition_by=list(dataset.partition_by),
        source_watermark=watermark,
        gold_published_at=published_at,
        exported_at=now().isoformat(),
        changed_in_snapshot=(
            snapshot_id
            if outcome.status == "changed" or prior is None
            else prior.changed_in_snapshot
        ),
        newest_period=newest,
        reviewed_by=dataset.reviewed_by,
        complete=not only,
        files=files,
    )
    return state, outcome


def _where(target: DirectoryTarget, path: str) -> str | None:
    """Where a data file is: in `data/`, still in `unpublished/`, or nowhere."""
    for place in (path, _staged(path)):
        if target.exists(place):
            return place
    return None


def _verify(target: DirectoryTarget, place: str, item: PartitionFile) -> None:
    if not target.matches(place, item.bytes, item.sha256):
        raise ExportTargetError(
            f"{place} does not match the expected size and SHA-256; left in place"
        )


def _intact(target: DirectoryTarget, item: PartitionFile) -> bool:
    """Resume only verified files. A different occupant is not ours to move."""
    place = _where(target, item.path)
    if place is None:
        return False
    _verify(target, place, item)
    return True


def _older(published: tuple[str | None, str | None], prior: DatasetState) -> bool:
    """True when `published` is a publication time before the one the
    dataset was last exported with, or has no time where that one had."""
    then, now = prior.gold_published_at, published[1]
    if not then or not now:
        return bool(then)
    try:
        return datetime.fromisoformat(now) < datetime.fromisoformat(then)
    except (TypeError, ValueError):
        return False


def _progress_path(key: str) -> str:
    return f"{PROGRESS_DIRECTORY}/{key}.json"


def _unfinished(target: DirectoryTarget, key: str) -> dict[str, Any] | None:
    """The checkpoint of a pass over this dataset that has not finished."""
    progress = json.loads(target.read_text(_progress_path(key)) or "{}")
    return None if progress.get("complete", True) else progress


def _read_progress(
    target: DirectoryTarget, dataset: Dataset, signature: Mapping[str, Any]
) -> dict[str, Any] | None:
    """An unfinished pass over this dataset with the same source state, or
    `None`. A pass started before the source published again is not resumed."""
    progress = _unfinished(target, dataset.key)
    return progress if progress and progress["signature"] == dict(signature) else None


def _write_progress(
    target: DirectoryTarget,
    dataset: Dataset,
    signature: Mapping[str, Any],
    columns: Sequence[Column],
    files: Sequence[PartitionFile],
    newest: str | None,
) -> None:
    target.write_text(
        _progress_path(dataset.key),
        json.dumps(
            {
                "signature": dict(signature),
                "complete": False,
                "columns": [list(column) for column in columns],
                "newest_period": newest,
                "files": [asdict(item) for item in files],
            },
            default=str,
        ),
    )


def _finish_progress(target: DirectoryTarget, key: str) -> None:
    """Mark the pass finished. The file is replaced, not deleted."""
    target.write_text(_progress_path(key), json.dumps({"complete": True}))


def _never_narrower(
    columns: Sequence[Column], prior: DatasetState | None
) -> list[Column]:
    """Keep a decimal column at least as wide as the snapshot has it, so
    measuring a few partitions (a pilot) or newer data never narrows a type
    and rewrites files for nothing. A column that must widen changes the
    dataset's shape, and every file is written again with the wider type."""
    before = {name: kind for name, kind in prior.columns} if prior else {}
    result: list[Column] = []
    for name, kind in columns:
        earlier = before.get(name, "")
        if kind.startswith("DECIMAL(") and earlier.startswith("DECIMAL("):
            kind = widest_decimal(kind, earlier)
        result.append((name, kind))
    return result


def _stage(engine: Any, csv_path: Path, columns: Sequence[Column]) -> None:
    """Load one partition's CSV with declared types. Nothing is inferred.

    Postgres writes NULL as an unquoted empty field and an empty string as
    `""`; `allow_quoted_nulls = false` keeps that difference.
    """
    declared = ", ".join(f"'{name}': '{kind}'" for name, kind in columns)
    engine.execute(
        "CREATE OR REPLACE TEMP TABLE stage AS SELECT * FROM read_csv("
        f"'{csv_path.as_posix()}', header = true, delim = ',', quote = '\"', "
        "escape = '\"', nullstr = '', allow_quoted_nulls = false, "
        f"auto_detect = false, columns = {{{declared}}})"
    )


def _fingerprint(engine: Any, columns: Sequence[Column]) -> tuple[int, str]:
    """Row count and a hash of the rows that does not depend on their order.

    Each row's values are joined and hashed, and the hashes are added, so two
    identical rows count twice (an XOR would cancel them).
    """
    parts = ", ".join(f'coalesce("{name}"::VARCHAR, chr(0))' for name, _ in columns)
    rows, low, high = engine.execute(
        "SELECT count(*), coalesce(sum(md5_number_lower(r)::HUGEINT), 0)::VARCHAR, "
        "coalesce(sum(md5_number_upper(r)::HUGEINT), 0)::VARCHAR "
        f"FROM (SELECT concat_ws(chr(31), {parts}) AS r FROM stage)"
    ).fetchone()
    shape = "|".join(f"{name}:{kind}" for name, kind in columns)
    digest = hashlib.sha256(f"{shape}|{rows}|{low}|{high}".encode()).hexdigest()
    return int(rows), digest[:32]


def _refuse_held_rows(engine: Any, dataset: Dataset) -> None:
    if not dataset.must_be_empty:
        return
    held = engine.execute(
        f"SELECT count(*) FROM stage WHERE {dataset.must_be_empty}"
    ).fetchone()[0]
    if held:
        raise AnalyticsExportError(
            f"{dataset.key}: {held} row(s) meet the held condition "
            f"({dataset.must_be_empty}). Nothing was published for this dataset."
        )


#: Digits for the Python fallback sum: 38 for the value and 40 for the
#: count of rows it could add up, so no sum is ever rounded.
_SUM_DIGITS = 80
_SUM_BATCH = 100_000


def _reconcile(
    engine: Any,
    reader: GoldReader,
    dataset: Dataset,
    exact: Sequence[str],
    keys: Mapping[str, Any],
    rows: int,
) -> None:
    """The staged rows must count and sum exactly as gold does."""
    gold_rows, gold_sums = reader.figures(dataset, exact, keys)
    if gold_rows != rows:
        raise AnalyticsExportError(
            f"{dataset.key} {dict(keys)}: gold has {gold_rows} rows, the "
            f"export read {rows}."
        )
    if not exact:
        return
    for name in exact:
        ours = _exact_sum(engine, name)
        theirs = gold_sums.get(name)
        if ours != theirs:
            raise AnalyticsExportError(
                f"{dataset.key} {dict(keys)}: column {name} sums to {theirs} "
                f"in gold and {ours} in the export. A value did not survive "
                "exactly; nothing was published for this dataset."
            )


def _exact_sum(engine: Any, name: str) -> Decimal | None:
    """The column's sum, exactly, or `None` when every value is null.

    DuckDB sums a DECIMAL(38, s) into the same type, so a column of
    high-scale shares overflows it (`tract_decade_change` on OFFICE_LAB,
    2026-12-12: "Overflow in HUGEINT addition"). Then the values are added
    in Python with enough digits that no sum is rounded.
    """
    import duckdb

    try:
        text = engine.execute(f'SELECT sum("{name}")::VARCHAR FROM stage').fetchone()[0]
        return None if text is None else Decimal(text)
    except duckdb.OutOfRangeException:
        pass
    cursor = engine.execute(
        f'SELECT "{name}"::VARCHAR FROM stage WHERE "{name}" IS NOT NULL'
    )
    total: Decimal | None = None
    with localcontext() as context:
        context.prec = _SUM_DIGITS
        while batch := cursor.fetchmany(_SUM_BATCH):
            for (value,) in batch:
                total = Decimal(value) if total is None else total + Decimal(value)
    return total


def _move_replaced_aside(
    target: DirectoryTarget,
    manifest: Manifest | None,
    state: DatasetState | None,
    unfinished: set[str],
    listing: ExportListing,
) -> None:
    """Make `data/` equal the snapshot. A file the manifest does not name
    goes back to `unpublished/` when an unfinished pass wrote it (a run stopped
    between moving it in and publishing), and to `superseded/` otherwise.
    At the start of a run (`state` is None) the whole root is checked, and
    staged files no unfinished pass names go to `superseded/` too. Only a
    file the root's records name is moved (`_recorded`), and none is deleted."""
    strays = _stray_files(target, manifest, state, listing)
    idle = sorted(
        path
        for path in (() if state else listing.unpublished)
        if _OWN_FILE.fullmatch(path.rsplit("/", 1)[-1])
        and DATA_DIRECTORY + path[len(UNPUBLISHED_DIRECTORY) :] not in unfinished
        and target.exists(path)
    )
    # The snapshot only nominates paths. Check the actual bytes against
    # this root's records again on each attempt, including deferred moves.
    ours = _recorded(target, [*strays, *idle]) if strays or idle else set()
    for path in strays:
        if path in ours:
            to = UNPUBLISHED_DIRECTORY if path in unfinished else SUPERSEDED_DIRECTORY
            moved = target.move(path, to)
            if to == UNPUBLISHED_DIRECTORY:
                listing.unpublished.add(_staged(path))
            LOGGER.info("%s moved to %s", path, moved)
    for path in idle:
        if path in ours:
            target.move(path, SUPERSEDED_DIRECTORY)
    left = len(strays) + len(idle) - len(ours)
    if left:
        LOGGER.warning(
            "%d file(s) under data/ or unpublished/ that this export has no "
            "record of writing were left where they are",
            left,
        )


def _unfinished_files(target: DirectoryTarget, manifest: Manifest | None) -> set[str]:
    """Paths the unfinished passes have written. A checkpoint whose files
    are exactly the snapshot's is a pass that was published (the run
    stopped before marking it) or one that changed nothing: it is marked
    finished here, so no later pass resumes from what it read."""
    paths: set[str] = set()
    for name in target.files(PROGRESS_DIRECTORY):
        key = name[len(PROGRESS_DIRECTORY) + 1 : -len(".json")]
        progress = _unfinished(target, key) if name.endswith(".json") else None
        if progress is None:
            continue
        listed = {item["path"] for item in progress["files"]}
        state = manifest.datasets.get(key) if manifest else None
        if state is not None and listed == {item.path for item in state.files}:
            _finish_progress(target, key)
        else:
            paths |= listed
    return paths


def _partition_path(dataset: Dataset, keys: Mapping[str, Any], fingerprint: str) -> str:
    folders = [
        f"{name}={NULL_PARTITION if keys[name] is None else _folder(dataset, name, keys[name])}"
        for name in dataset.partition_by
    ]
    return "/".join(
        [
            DATA_DIRECTORY,
            dataset.source,
            dataset.name,
            *folders,
            f"{fingerprint}.parquet",
        ]
    )


def _folder(dataset: Dataset, name: str, value: Any) -> str:
    """A partition value as a folder name, unchanged or not at all.

    Readers take the folder name as the value when they skip folders, so a
    name that differs from the value would hide rows from a filter. A value
    that cannot be a folder name on Windows and a share stops the export.
    """
    text = str(value)
    if (
        not text
        or text == NULL_PARTITION
        or any(not (ch.isalnum() or ch in "-_.") for ch in text)
        or text.endswith(".")
    ):
        raise AnalyticsExportError(
            f"{dataset.key}: partition column {name} has the value {text!r}, "
            "which cannot be used as a folder name unchanged. Partition on "
            "another column."
        )
    return text


def _keys_id(keys: Mapping[str, Any]) -> str:
    return "|".join(f"{name}={keys[name]!r}" for name in sorted(keys))
