"""The DuckDB catalog: views over one snapshot's files, `meta.freshness` and
`meta.metric_definitions`.

Rebuilt from the manifest, for wherever the folder now is. The views name the
snapshot's files exactly, so the catalog is right even in the moment a
replaced file is still in its folder (ADR-0016 rule 10). The files stand
without it: any Parquet reader can open `data/<source>/<dataset>`.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import stat
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

from data_ingestion_toolbox.analytics_export.guide import (
    FRESHNESS_DDL,
    METRIC_DEFINITIONS_DDL,
    metric_definition_rows,
)
from data_ingestion_toolbox.analytics_export.manifest import (
    Manifest,
    manifest_digest,
    read_current_manifest,
)
from data_ingestion_toolbox.analytics_export.registry import DATASETS
from data_ingestion_toolbox.analytics_export.status import create_status_views
from data_ingestion_toolbox.analytics_export.target import (
    DirectoryTarget,
    _redirected,
    sha256_of,
)

LOGGER = logging.getLogger(__name__)

CATALOG_DIRECTORY = "catalog"
CATALOG_NAME = "warehouse.duckdb"
#: The export's own names in `catalog/`: the catalog while it is built,
#: and the list of the alternates it left.
BUILDING_NAME = CATALOG_NAME + ".building"
ALTERNATES_LIST = "alternates.json"
#: What a catalog was built from, so a run can tell whether the catalog in
#: place names the current manifest: one row.
BUILD_DDL = (
    "CREATE TABLE meta.catalog_build (snapshot_id VARCHAR, manifest_sha256 VARCHAR, "
    "reader_root VARCHAR, built_at TIMESTAMPTZ)"
)


def _build_record(path: Path) -> tuple[str, str, str] | None:
    """(snapshot, manifest digest, reader root) a catalog file was built
    from, or `None` when it is not there, is not a catalog this export
    built, or cannot be opened."""
    import duckdb

    if not path.is_file():
        return None
    try:
        with duckdb.connect(str(path), read_only=True) as connection:
            row = connection.execute(
                "SELECT snapshot_id, manifest_sha256, reader_root "
                "FROM meta.catalog_build"
            ).fetchone()
    except duckdb.Error:
        return None
    return None if row is None else (row[0], row[1], row[2] or "")


def installed_build(root: Path) -> tuple[str, str] | None:
    """(manifest digest, reader root) of the catalog in place, or `None`."""
    record = _build_record(root / CATALOG_DIRECTORY / CATALOG_NAME)
    return record and record[1:]


def _alternate_list(directory: Path) -> dict[str, str]:
    """{file name: sha256} of the catalogs this export left beside a main
    one that was held open. A file is removed only while it is on this list
    with these bytes, so an analyst's database, a backup or an edited copy
    is never taken for one, whatever its name."""
    target = DirectoryTarget(directory.parent)
    listed = json.loads(
        target.read_text(f"{CATALOG_DIRECTORY}/{ALTERNATES_LIST}") or "{}"
    )
    return {
        name: digest
        for name, digest in listed.items()
        if re.fullmatch(r"warehouse-[0-9]{8}T[0-9]{6}Z\.duckdb", name)
    }


def _write_alternate_list(directory: Path, listed: dict[str, str]) -> None:
    DirectoryTarget(directory.parent).write_text(
        f"{CATALOG_DIRECTORY}/{ALTERNATES_LIST}", json.dumps(listed, sort_keys=True)
    )


def alternates(root: Path) -> list[Path]:
    """The alternates still there. While one is (a reader holds it open),
    it names files of an older snapshot, so those are not moved."""
    directory = root / CATALOG_DIRECTORY
    return [
        directory / name
        for name in _alternate_list(directory)
        if DirectoryTarget(root).exists(f"{CATALOG_DIRECTORY}/{name}")
    ]


def _is_alternate(path: Path, digest: str) -> bool:
    return path.is_file() and not path.is_symlink() and sha256_of(path) == digest


def _log_of(path: Path) -> Path:
    """DuckDB's write-ahead log of a database file: `<name>.wal` beside it."""
    return path.with_name(path.name + ".wal")


def _log_beside(database: Path) -> Path | None:
    """The write-ahead log beside `database`, or `None` when there is none.

    One look, as `target.py` looks at a destination: only "not found" means
    there is no log. Any other failure of the look is raised, because a log
    that is there but was not seen would be left beside a catalog it does not
    belong to. Something with the log's name that is not a plain file (a
    folder, a link, a reparse point) is refused and left as it is.
    """
    log = _log_of(database)
    try:
        info = log.lstat()
    except FileNotFoundError:
        return None
    if _redirected(info) or not stat.S_ISREG(info.st_mode):
        raise FileExistsError(
            f"{log} is not a file, so it is not DuckDB's log of {database}; "
            "it was left as it is and the catalog was not replaced"
        )
    return log


def _kept_name(log: Path) -> Path:
    """Where a displaced log is kept: a new name in the catalog's own folder
    that no DuckDB file answers to, so nothing replays it by accident."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return log.with_name(f"replaced-{stamp}-{uuid.uuid4().hex[:8]}.wal")


def _put_in_place(built: Path, destination: Path) -> None:
    """Replace the catalog at `destination` with `built`, and move the old
    one's write-ahead log out of its way.

    A program that opens a catalog for writing and is killed leaves
    `<catalog>.wal`. That log belongs to the file it was written for: beside
    any other file DuckDB refuses to open the database at all ("WAL does not
    match database file"), for readers too. So the log is first renamed to
    `replaced-<UTC time>-<id>.wal` in the same folder, then the catalog is
    replaced. The renamed log is kept and reported, never deleted: the export
    cannot prove whose bytes it holds. Cut between the two steps, the old
    catalog stands without its log, as it was last checkpointed, and the log
    is beside it under its kept name.

    `PermissionError` (Windows: the catalog or its log is held open) puts
    the log back for the caller's alternate. If it cannot be put back, or
    the swap fails some other way, it stays under its kept name and that
    name is logged and included in the raised error.
    """
    log = _log_beside(destination)
    if log is None:
        os.replace(built, destination)
        return
    kept = _kept_name(log)
    os.rename(log, kept)
    try:
        os.replace(built, destination)
    except BaseException as error:
        restored = False
        if isinstance(error, PermissionError):
            try:
                # Not over a log that arrived meanwhile: that one is live.
                if not os.path.lexists(log):
                    os.rename(kept, log)
                    restored = True
            except OSError as failure:
                LOGGER.error("%s could not be put back: %s", log, failure)
        if not restored:
            LOGGER.error(
                "%s was not replaced, and its write-ahead log is now %s. "
                "To use that log again, rename it back to %s",
                destination,
                kept,
                log.name,
            )
            if isinstance(error, PermissionError):
                # The pair is no longer as it was, so this is not the plain
                # "held open" case the caller answers with an alternate.
                raise OSError(
                    f"{destination} is held open and its log could not be "
                    f"put back; the log is kept as {kept}"
                ) from error
            if isinstance(error, Exception):
                raise OSError(
                    f"Could not replace {destination}: {error}. "
                    f"The log is kept as {kept}"
                ) from error
            # Preserve interrupts and process exits.
            error.add_note(f"The log is kept as {kept}")
        raise
    LOGGER.warning(
        "%s was beside the catalog that was just replaced: a program had "
        "that catalog open for writing and did not close it. The log is "
        "kept as %s; delete it if you do not need what it held",
        log,
        kept,
    )


def _retire_alternates(directory: Path) -> None:
    """Remove the alternates: they name a snapshot whose replaced files are
    about to move. One still open stays, with a warning, and so do those
    files. No other file in the folder is touched."""
    listed = _alternate_list(directory)
    kept = {}
    for name, digest in listed.items():
        path = DirectoryTarget(directory.parent)._resolve(f"{CATALOG_DIRECTORY}/{name}")
        if not path.exists():
            continue
        if not _is_alternate(path, digest):
            kept[name] = digest  # not ours to delete, still a possible reader
            continue
        try:
            os.remove(path)
        except OSError as error:
            kept[name] = digest
            LOGGER.warning(
                "%s is out of date and could not be removed: %s", path, error
            )
            continue
        try:
            log = _log_beside(path)
            if log is not None:
                # Its own log, left by a killed writer. Kept, not deleted.
                moved = _kept_name(log)
                os.rename(log, moved)
                LOGGER.warning("%s of a removed alternate is kept as %s", log, moved)
        except OSError as error:
            LOGGER.warning(
                "%s was left beside a removed alternate: %s", _log_of(path), error
            )
    if kept != listed:
        _write_alternate_list(directory, kept)


def _load_metric_definitions(catalog: object) -> None:
    """`meta.metric_definitions`: the plain-language definitions by metric code.

    Read from `docs/semantics/metric_definitions.json`, the registry the site
    labels its measures from, with each entry's review status. Without that
    file the table is created empty and a warning logged: the definitions
    are a convenience, the files stand without them.
    """
    catalog.execute(METRIC_DEFINITIONS_DDL)  # type: ignore[attr-defined]
    try:
        rows = metric_definition_rows()
    except FileNotFoundError as error:
        LOGGER.warning("no metric definitions for the catalog: %s", error)
        return
    if rows:
        catalog.executemany(  # type: ignore[attr-defined]
            "INSERT INTO meta.metric_definitions VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            rows,
        )


def build_catalog(
    root: Path,
    *,
    reader_root: str | None = None,
    manifest: Manifest | None = None,
    refresh_definitions: bool = False,
) -> Path:
    """Write `catalog/warehouse.duckdb` for the current snapshot.

    By default the views hold paths relative to the export root, so the
    folder can be moved or copied without rebuilding anything. DuckDB
    resolves them against the working directory or `file_search_path`: open
    the catalog from the root folder, or run
    `SET file_search_path = '<root>'` first. Pass `reader_root` to write
    absolute paths instead; that only works where those paths exist, because
    DuckDB checks a view's files when it is created.

    The new catalog is built in a private directory under `catalog/`. If the
    old one is held open (Windows), the new one is left as
    `warehouse-<snapshot>.duckdb` and its path returned. That file is
    temporary: the next build that is put in place removes it, and nothing
    else in the folder (`_alternate_list`).

    A write-ahead log beside a catalog that is replaced or retired is renamed
    to `replaced-<UTC time>-<id>.wal` in the same folder and kept
    (`_put_in_place`): the export deletes no log.

    A catalog records the manifest it was built from (`meta.catalog_build`).
    The export supplies the manifest at startup, after replacements and at
    final install. A matching digest and reader root allow reuse. Only a
    publishing run asks to refresh definitions at final install. The
    standalone `scripts.analytics_catalog` omits the manifest to force a build.
    """

    reuse = manifest is not None
    files = DirectoryTarget(root)
    manifest = manifest or read_current_manifest(files)
    if manifest is None:
        raise FileNotFoundError(f"no snapshot has been published under {root}")
    base = reader_root.replace("\\", "/").rstrip("/") + "/" if reader_root else ""
    # Reject aliases and redirected paths before opening a view or clearing
    # the way for retirement, even for an unselected dataset on a skip.
    files.check_paths(
        item.path for state in manifest.datasets.values() for item in state.files
    )
    target = files._resolve(f"{CATALOG_DIRECTORY}/{CATALOG_NAME}")
    directory = target.parent
    directory.mkdir(parents=True, exist_ok=True)
    digest = manifest_digest(manifest)
    current = reuse and installed_build(root) == (digest, base)
    if current and not refresh_definitions:
        _retire_alternates(directory)
        return target  # already built from exactly this manifest
    # DuckDB creates both the database and its WAL. Reserve their namespace
    # exclusively instead of deleting either name left by another run.
    with tempfile.TemporaryDirectory(dir=directory) as work:
        built = Path(work) / BUILDING_NAME
        if current:
            # Keep the final metric refresh even if the last dataset already
            # installed the right views. Definitions can change independently
            # of gold. Update a private copy so readers see a complete catalog
            # throughout, without recreating views or binding Parquet files.
            import duckdb

            shutil.copyfile(target, built)
            with duckdb.connect(str(built)) as connection:
                connection.execute("DROP TABLE IF EXISTS meta.metric_definitions")
                _load_metric_definitions(connection)
        else:
            _populate(built, root, manifest, digest, base)
        try:
            _put_in_place(built, target)
        except PermissionError:
            name = f"warehouse-{manifest.snapshot_id}.duckdb"
            alternate = files._resolve(f"{CATALOG_DIRECTORY}/{name}")
            listed = _alternate_list(directory)
            known = listed.get(name)
            if alternate.exists() and not (known and _is_alternate(alternate, known)):
                raise FileExistsError(
                    f"{target} is open in another program and {alternate} is "
                    "not a catalog this export built; it was left as it is"
                ) from None
            checksum = sha256_of(built)
            _put_in_place(built, alternate)
            _write_alternate_list(directory, {**listed, name: checksum})
            LOGGER.warning(
                "%s is open in another program; the new catalog is %s. It is "
                "temporary: the next export that puts a catalog in place removes it",
                target,
                alternate,
            )
            return alternate
    _retire_alternates(directory)
    return target


def _populate(
    built: Path, root: Path, manifest: Manifest, digest: str, base: str
) -> None:
    import duckdb

    catalog = duckdb.connect(str(built))
    try:
        if not base:
            catalog.execute("SET file_search_path = ?", [root.as_posix()])
        catalog.execute("CREATE SCHEMA meta")
        # A custom export entirely outside the warehouse registry has its
        # own view inventory. Even a single registered dataset, however,
        # gets status for the whole warehouse, including missing datasets.
        if not manifest.datasets or any(
            entry.key in manifest.datasets for entry in DATASETS
        ):
            create_status_views(catalog, manifest, base)
        catalog.execute(FRESHNESS_DDL)
        catalog.execute(BUILD_DDL)
        catalog.execute(
            "INSERT INTO meta.catalog_build VALUES (?, ?, ?, now())",
            [manifest.snapshot_id, digest, base],
        )
        _load_metric_definitions(catalog)
        for state in sorted(manifest.datasets.values(), key=lambda item: item.key):
            catalog.execute(
                "INSERT INTO meta.freshness VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [
                    state.source,
                    state.dataset,
                    state.kind,
                    state.sharing,
                    state.reviewed_by,
                    state.relation,
                    state.rows,
                    state.bytes,
                    len(state.files),
                    state.newest_period,
                    state.source_watermark,
                    state.gold_published_at,
                    state.exported_at,
                    state.changed_in_snapshot,
                    manifest.snapshot_id,
                ],
            )
            catalog.execute(f'CREATE SCHEMA IF NOT EXISTS "{state.source}"')
            if state.files:
                listed = ", ".join(
                    "'" + f"{base}{item.path}".replace("'", "''") + "'"
                    for item in state.files
                )
                # A filter on a partition key is answered from folder names
                # (rule 9). The key's type is declared, never guessed: a
                # guess reads state '01' as the number 1. The same columns
                # are in the files, so the rows returned are the files' own.
                kinds = {name: kind for name, kind in state.columns}
                typed = ", ".join(
                    f"'{name}': '{kinds[name]}'" for name in state.partition_by
                )
                options = (
                    f"hive_partitioning = true, hive_types = {{{typed}}}"
                    if state.partition_by
                    else "hive_partitioning = false"
                )
                body = f"SELECT * FROM read_parquet([{listed}], {options})"
            else:
                # No rows were published: an empty relation with gold's columns.
                typed = ", ".join(
                    f'NULL::{kind} AS "{name}"' for name, kind in state.columns
                )
                body = f"SELECT {typed} WHERE false"
            catalog.execute(f'CREATE VIEW "{state.source}"."{state.dataset}" AS {body}')
    finally:
        catalog.close()
