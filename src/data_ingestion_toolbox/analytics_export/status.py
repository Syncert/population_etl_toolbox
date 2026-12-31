"""One set of DuckDB queries for the portable catalog and offline command."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from data_ingestion_toolbox.analytics_export.manifest import (
    Manifest,
    read_current_manifest,
)
from data_ingestion_toolbox.analytics_export.registry import (
    DATASETS,
    SCHEDULED_EXCLUSIONS,
)
from data_ingestion_toolbox.analytics_export.target import DirectoryTarget

PUBLISHED = "published.json"
FULL_RECORD = "scheduled_full.json"


def write_published(
    target: DirectoryTarget,
    states: dict[str, tuple[str | None, str | None]],
    read_at: datetime,
) -> None:
    document = {
        "read_at": read_at.isoformat(),
        "publishers": {
            schema: {"source_watermark": watermark, "publication_time": published}
            for schema, (watermark, published) in states.items()
        },
    }
    target.write_text(PUBLISHED, json.dumps(document, sort_keys=True) + "\n")


def _literal(path: str) -> str:
    return "'" + path.replace("'", "''") + "'"


def create_status_views(db: Any, manifest: Manifest | None, base: str) -> None:
    """Store only the inputs fixed by this snapshot. The file functions in
    the views bind again on each query, relative to the reader's search path.
    DuckDB projects only filename and size out of read_blob.
    """
    datasets = manifest.datasets if manifest else {}
    registry = []
    for entry in DATASETS:
        state = datasets.get(entry.key)
        registry.append(
            {
                "dataset_key": entry.key,
                "publisher_schema": entry.publisher_schema,
                "exclusion_reason": SCHEDULED_EXCLUSIONS.get(entry.key),
                "complete": state.complete if state else None,
                "source_watermark": state.source_watermark if state else None,
                "gold_published_at": state.gold_published_at if state else None,
                "exported_at": state.exported_at if state else None,
            }
        )
    files = [
        {"dataset_key": state.key, "path": item.path, "bytes": item.bytes}
        for state in datasets.values()
        for item in state.files
    ]
    # Bulk inserts keep the catalog build independent of partition count in
    # round trips. Explicit types also cover a completely empty snapshot.
    db.execute(
        """
        CREATE TABLE meta.export_registry AS SELECT unnest(?::STRUCT(
            dataset_key VARCHAR, publisher_schema VARCHAR, exclusion_reason VARCHAR,
            complete BOOLEAN, source_watermark VARCHAR, gold_published_at VARCHAR,
            exported_at VARCHAR)[], recursive := true)
        """,
        [registry],
    )
    db.execute(
        """
        CREATE TABLE meta.export_files AS SELECT unnest(?::STRUCT(
            dataset_key VARCHAR, path VARCHAR, bytes BIGINT)[], recursive := true)
        """,
        [files],
    )
    # File functions take literal paths. List only owned paths, as for the
    # dataset views, so an unrelated tree or a link is never walked.
    paths = ", ".join(_literal(base + item["path"]) for item in files)
    db.execute(f"""
        CREATE VIEW meta.export_status AS
        WITH publication AS (
            SELECT content::JSON AS doc FROM read_text({_literal(base + PUBLISHED)})
        ), publishers AS (
            SELECT key AS publisher_schema,
                   value ->> 'source_watermark' AS watermark,
                   value ->> 'publication_time' AS published
            FROM publication, json_each(doc, '$.publishers')
        ), actual AS (
            SELECT regexp_replace(replace(filename, chr(92), '/'), '^.*/data/', 'data/') AS path,
                   size
            FROM read_blob([{paths}]::VARCHAR[])
        ), missing AS (
            SELECT DISTINCT dataset_key FROM meta.export_files
            LEFT JOIN actual USING (path)
            WHERE size IS DISTINCT FROM bytes
        ), inputs AS (
            SELECT r.*, p.watermark, p.published, p.publisher_schema IS NOT NULL AS known,
                   (SELECT doc ->> 'read_at' FROM publication) AS read_at,
                   m.dataset_key IS NOT NULL AS missing_file
            FROM meta.export_registry r
            LEFT JOIN publishers p USING (publisher_schema)
            LEFT JOIN missing m USING (dataset_key)
        )
        SELECT dataset_key, split_part(dataset_key, '.', 1) AS source,
               split_part(dataset_key, '.', 2) AS dataset, publisher_schema,
               exclusion_reason IS NOT NULL AS excluded_from_schedule,
               exclusion_reason, source_watermark, gold_published_at, exported_at,
               watermark AS published_watermark, published AS publication_time, read_at,
               CASE
                 WHEN read_at IS NULL OR (publisher_schema IS NOT NULL AND NOT known)
                   THEN 'unknown'
                 WHEN complete IS NULL THEN 'never exported'
                 WHEN missing_file THEN 'file missing'
                 WHEN NOT complete THEN 'behind'
                 -- Shared lookups have no publisher. Each export reads
                 -- them in full, so require a copy since this harvest.
                 WHEN publisher_schema IS NULL THEN
                   CASE WHEN exported_at::TIMESTAMPTZ >= read_at::TIMESTAMPTZ
                        THEN 'current' ELSE 'behind' END
                 WHEN published::TIMESTAMPTZ < gold_published_at::TIMESTAMPTZ
                   OR (published IS NULL AND gold_published_at IS NOT NULL) THEN 'unknown'
                 WHEN watermark IS NOT DISTINCT FROM source_watermark
                  AND published::TIMESTAMPTZ IS NOT DISTINCT FROM gold_published_at::TIMESTAMPTZ
                   THEN 'current'
                 ELSE 'behind'
               END AS status
        FROM inputs
        """)
    db.execute("CREATE VIEW meta.export_status_overall AS " + _overall(base))


def _overall(base: str, *, details: bool = False) -> str:
    return f"""
        SELECT CASE WHEN bool_and(status = 'current') THEN 'current'
                    WHEN bool_and(status = 'current' OR excluded_from_schedule)
                      THEN 'current_except_long_run'
                    ELSE 'behind' END AS status,
               count(*) FILTER (status = 'current') AS current_count,
               count(*) FILTER (status = 'behind') AS behind_count,
               count(*) FILTER (status = 'unknown') AS unknown_count,
               count(*) FILTER (status = 'never exported') AS never_exported_count,
               count(*) FILTER (status = 'file missing') AS file_missing_count,
               first(dataset_key ORDER BY exported_at::TIMESTAMPTZ, dataset_key)
                   FILTER (status = 'behind') AS oldest_behind,
               (SELECT floor(epoch(now() - (content::JSON ->> 'finished_at')::TIMESTAMPTZ)
                             / 86400)::INTEGER
                FROM read_text({_literal(base + FULL_RECORD)})) AS days_since_full_check
               {", list(s ORDER BY dataset_key) AS datasets" if details else ""}
        FROM meta.export_status s
    """


def status_report(root: Path) -> dict[str, Any]:
    """Check the current manifest even before catalog install or after a cut."""
    import duckdb

    manifest = read_current_manifest(root)
    if manifest:
        DirectoryTarget(root).check_paths(
            item.path for state in manifest.datasets.values() for item in state.files
        )
    with duckdb.connect() as db:
        db.execute("SET file_search_path = ?", [root.resolve().as_posix()])
        db.execute("CREATE SCHEMA meta")
        create_status_views(db, manifest, "")
        result = db.execute(_overall("", details=True))
        row = dict(zip([col[0] for col in result.description], result.fetchone()))
        return {"datasets": row.pop("datasets"), "overall": row}
