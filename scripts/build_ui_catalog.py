"""Build workspace/warehouse_catalog.duckdb for the DuckDB UI.

    python -m scripts.build_ui_catalog --root <export folder>

The UI's Add database action cannot set file_search_path. Copy the export
catalog's views with absolute paths and the small metadata tables they
depend on. Detach the UI database and rebuild after each export.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from data_ingestion_toolbox.analytics_export import catalog


def _copy_views(root: Path, built: Path) -> None:
    source = root / catalog.CATALOG_DIRECTORY / catalog.CATALOG_NAME
    base = root.as_posix().rstrip("/").replace("'", "''")
    with duckdb.connect(str(built)) as con:
        con.execute(
            "ATTACH '" + source.as_posix().replace("'", "''") + "' AS src (READ_ONLY)"
        )
        views = con.execute(
            "SELECT schema_name, view_name, sql FROM duckdb_views() "
            "WHERE database_name = 'src' AND NOT internal ORDER BY schema_name, view_name"
        ).fetchall()
        tables = con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = 'src' AND schema_name = 'meta'"
        ).fetchall()
        # Only recreate export views, leaving analyst-created views alone.
        datasets = set(
            con.execute("SELECT source, dataset FROM src.meta.freshness").fetchall()
        )
        exported = datasets | {
            ("meta", "export_status"),
            ("meta", "export_status_overall"),
        }
        views = [row for row in views if row[:2] in exported]
        for schema in sorted({s for s, _, _ in views} | {"meta"}):
            con.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
        for (name,) in tables:
            con.execute(
                f'CREATE TABLE meta."{name}" AS SELECT * FROM src.meta."{name}"'
            )
        # The source may still be held open on an older snapshot. Label
        # what we actually copied, even if current.json already advanced.
        snapshot = con.execute("SELECT snapshot_id FROM meta.catalog_build").fetchone()[
            0
        ]
        for schema, name, ddl in views:
            # Rewrite file literals only. In particular the bare 'data/'
            # in the status view normalizes filenames and must stay relative.
            absolute = re.sub(
                r"'(?=data/[^']|published\.json'|scheduled_full\.json')",
                lambda _: f"'{base}/",
                ddl,
            )
            con.execute(absolute)
        con.execute(
            "CREATE TABLE main.about AS SELECT ? AS snapshot_id, ? AS export_root, now() AS built_at",
            [snapshot, root.as_posix()],
        )
        con.execute("DETACH src")
        available = {f"{schema}.{name}" for schema, name, _ in views}
        for view in ("meta.freshness", "bls.observations", "census_acs.observations"):
            if view == "meta.freshness" or view in available:
                n = con.execute(
                    f"SELECT COUNT(*) FROM (SELECT * FROM {view} LIMIT 5)"
                ).fetchone()[0]
                print(f"{view}: {n} rows read")
    print(f"{len(views)} views, {len(tables)} meta tables, snapshot {snapshot}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=os.environ.get("ANALYTICS_EXPORT_ROOT"))
    args = parser.parse_args(argv)
    if not args.root:
        parser.error("Pass --root or set ANALYTICS_EXPORT_ROOT")
    root = Path(args.root).resolve()
    target = root / "workspace" / "warehouse_catalog.duckdb"
    target.parent.mkdir(exist_ok=True)
    # Reserve a private namespace for both the build and DuckDB's own log.
    with tempfile.TemporaryDirectory(dir=target.parent) as work:
        built = Path(work) / target.name
        _copy_views(root, built)
        try:
            catalog._put_in_place(built, target)
        except PermissionError:
            print(
                f"{target.name} is open in another program. DETACH it there and run this again."
            )
            return 1
    print(target)
    return 0


if __name__ == "__main__":
    sys.exit(main())
