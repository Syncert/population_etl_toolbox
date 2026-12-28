"""The DuckDB catalog: views over one snapshot's files, `meta.freshness` and
`meta.metric_definitions`.

Rebuilt from the manifest, for wherever the folder now is. The views name the
snapshot's files exactly, so the catalog is right even in the moment a
replaced file is still in its folder (ADR-0016 rule 10). The files stand
without it: any Parquet reader can open `data/<source>/<dataset>`.
"""

from __future__ import annotations

import logging
import os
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
from data_ingestion_toolbox.analytics_export.target import DirectoryTarget

LOGGER = logging.getLogger(__name__)

CATALOG_DIRECTORY = "catalog"
CATALOG_NAME = "warehouse.duckdb"
#: What a catalog was built from, so a run can tell whether the catalog in
#: place names the current manifest: one row.
BUILD_DDL = (
    "CREATE TABLE meta.catalog_build (snapshot_id VARCHAR, manifest_sha256 VARCHAR, "
    "reader_root VARCHAR, built_at TIMESTAMPTZ)"
)


def installed_build(root: Path) -> tuple[str, str] | None:
    """(manifest digest, reader root) of the catalog in place, or `None`
    when there is none, it predates the record, or it cannot be opened."""
    import duckdb

    path = root / CATALOG_DIRECTORY / CATALOG_NAME
    if not path.is_file():
        return None
    try:
        connection = duckdb.connect(str(path), read_only=True)
    except duckdb.Error:
        return None
    try:
        row = connection.execute(
            "SELECT manifest_sha256, reader_root FROM meta.catalog_build"
        ).fetchone()
    except duckdb.Error:
        return None
    finally:
        connection.close()
    return None if row is None else (row[0], row[1] or "")


def _retire_alternates(directory: Path) -> None:
    """Remove catalogs left beside the main one while it was held open.
    They are this export's own build files, never data, and they name a
    snapshot whose replaced files are about to move. One still open stays,
    with a warning: it may name files that are gone."""
    for path in directory.glob("warehouse-*.duckdb*"):
        try:
            os.remove(path)
        except OSError as error:
            LOGGER.warning(
                "%s is out of date and could not be removed: %s", path, error
            )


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
    root: Path, *, reader_root: str | None = None, manifest: Manifest | None = None
) -> Path:
    """Write `catalog/warehouse.duckdb` for the current snapshot.

    By default the views hold paths relative to the export root, so the
    folder can be moved or copied without rebuilding anything. DuckDB
    resolves them against the working directory or `file_search_path`: open
    the catalog from the root folder, or run
    `SET file_search_path = '<root>'` first. Pass `reader_root` to write
    absolute paths instead; that only works where those paths exist, because
    DuckDB checks a view's files when it is created.

    The new catalog is built beside the old one and swapped in. If the old
    one is held open (Windows), the new one is left as
    `warehouse-<snapshot>.duckdb` and its path returned. That file is
    temporary: the next build that is put in place removes it.

    A catalog records the manifest it was built from (`meta.catalog_build`).
    When a `manifest` is passed (the export does, at the start of every run
    and after each dataset it replaces) and the catalog in place was built
    from it with the same paths, nothing is rebuilt, so an hourly run with
    no changes does not swap a catalog someone has open. Called without one
    (`--rebuild-catalog`, the end of a run) it always rebuilds, which also
    picks up changed metric definitions.
    """
    import duckdb

    reuse = manifest is not None
    manifest = manifest or read_current_manifest(DirectoryTarget(root))
    if manifest is None:
        raise FileNotFoundError(f"no snapshot has been published under {root}")
    base = reader_root.replace("\\", "/").rstrip("/") + "/" if reader_root else ""
    directory = root / CATALOG_DIRECTORY
    directory.mkdir(parents=True, exist_ok=True)
    digest = manifest_digest(manifest)
    target = directory / CATALOG_NAME
    if reuse and installed_build(root) == (digest, base):
        _retire_alternates(directory)
        return target  # already built from exactly this manifest
    built = directory / f"warehouse-{manifest.snapshot_id}.duckdb"
    if built.exists():
        os.remove(built)  # our own half-built catalog from an earlier attempt

    catalog = duckdb.connect(str(built))
    try:
        if not reader_root:
            catalog.execute(f"SET file_search_path = '{root.as_posix()}'")
        catalog.execute("CREATE SCHEMA meta")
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

    try:
        os.replace(built, target)
    except PermissionError:
        LOGGER.warning(
            "%s is open in another program; the new catalog is %s. It is "
            "temporary: the next export that puts a catalog in place removes it",
            target,
            built,
        )
        return built
    _retire_alternates(directory)
    return target
