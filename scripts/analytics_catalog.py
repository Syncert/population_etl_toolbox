#!/usr/bin/env python3
"""Rebuild the DuckDB catalog for the current snapshot (ADR-0016 rule 9).

    python -m scripts.analytics_catalog --root H:\\warehouse_analytics

Reads only the manifest and the Parquet files; it needs no database. The
views hold paths relative to the root, so a moved folder does not need this.
Run it after the catalog file is lost, or with `--absolute` to write full
paths for a client that cannot set a working directory.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

# Runs from a checkout without the package installed (the host has no venv).
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from data_ingestion_toolbox.analytics_export.catalog import build_catalog


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", required=True)
    parser.add_argument("--absolute", action="store_true")
    args = parser.parse_args()
    root = Path(args.root)
    path = build_catalog(
        root, reader_root=str(root.resolve()) if args.absolute else None
    )
    print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
