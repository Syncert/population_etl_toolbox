#!/usr/bin/env python3
"""Export gold to Parquet for analysis off the warehouse (ADR-0016).

    python -m scripts.analytics_export --env-file infra/docker/stack.env --dry-run
    python -m scripts.analytics_export --env-file infra/docker/stack.env --dataset bls.observations

Connects as the gold-only login (`ANALYTICS_EXPORT_DB_USER`, falling back to
the serving login `ANALYTICS_API_DB_USER`), never as the warehouse owner. It
writes nothing to the database.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

# Runs from a checkout without the package installed (the host has no venv).
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import psycopg2

from data_ingestion_toolbox.analytics_export import (
    DATASETS,
    build_catalog,
    export_datasets,
    read_current_manifest,
    resolve_export_root,
)
from data_ingestion_toolbox.analytics_export.reader import PostgresGoldReader
from data_ingestion_toolbox.analytics_export.registry import dataset
from scripts.provision_api_readonly import load_env_file, value


def connection_factory(values: dict[str, str]):
    user = value(values, "ANALYTICS_EXPORT_DB_USER") or value(
        values, "ANALYTICS_API_DB_USER"
    )
    password = value(values, "ANALYTICS_EXPORT_DB_PASSWORD") or value(
        values, "ANALYTICS_API_DB_PASSWORD"
    )
    if not user:
        raise SystemExit(
            "Set ANALYTICS_EXPORT_DB_USER or ANALYTICS_API_DB_USER: the export "
            "reads through a gold-only login, not the warehouse owner."
        )

    def connect():
        return psycopg2.connect(
            host=value(values, "ANALYTICS_DB_HOST", "localhost"),
            port=int(value(values, "ANALYTICS_DB_PORT", "5432")),
            user=user,
            password=password,
            dbname=value(values, "ANALYTICS_DB_NAME", "population_etl"),
        )

    return connect


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--env-file", default="infra/docker/stack.env")
    parser.add_argument("--root", help="overrides ANALYTICS_EXPORT_ROOT")
    parser.add_argument(
        "--scratch",
        help="local folder for work files, outside the root; overrides "
        "ANALYTICS_SCRATCH_DIR. Default: the system temporary folder",
    )
    parser.add_argument(
        "--dataset", action="append", help="source.dataset; repeat for several"
    )
    parser.add_argument(
        "--except-dataset",
        action="append",
        default=[],
        metavar="SOURCE.DATASET",
        help="leave this dataset out of the run; repeat for several",
    )
    parser.add_argument(
        "--source",
        action="append",
        help="every dataset of a source, for example bls; repeat for several. "
        "With neither --dataset nor --source, every registered dataset",
    )
    parser.add_argument(
        "--only",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="export only partitions with this key value, for example "
        "--only dataset_code=dec1980stf3 or --only vintage_year=2023 --only "
        "state_fips=55; every other partition keeps its file. The dataset stays "
        "marked incomplete until a run without --only, which only means that "
        "run reads it in full instead of skipping it. Refused when it would "
        "change the dataset's columns",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="read every dataset even where its source has not published; "
        "an unchanged partition still keeps its file",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="read only each source's publication state and say what would be read",
    )
    args = parser.parse_args()
    if any("=" not in item for item in args.only):
        parser.error("--only takes KEY=VALUE")

    values = load_env_file(Path(args.env_file))
    environment = {**values, **os.environ}
    root = (
        Path(args.root) if args.root else resolve_export_root(environment=environment)
    )
    chosen = [dataset(key) for key in args.dataset or []]
    if args.source:
        unknown = set(args.source) - {entry.source for entry in DATASETS}
        if unknown:
            parser.error(f"no registered source named {', '.join(sorted(unknown))}")
        chosen += [entry for entry in DATASETS if entry.source in args.source]
    if not args.dataset and not args.source:
        chosen = list(DATASETS)
    for key in args.except_dataset:
        dataset(key)  # an unknown name is an error, not a silent no-op
    chosen = [entry for entry in chosen if entry.key not in args.except_dataset]
    timeout = str(environment.get("ANALYTICS_STATEMENT_TIMEOUT_MS") or "").strip()
    reader = PostgresGoldReader(
        connection_factory(values),
        **({"statement_timeout_ms": int(timeout)} if timeout else {}),
    )

    if args.dry_run:
        current = read_current_manifest(root) if root.exists() else None
        for entry in chosen:
            prior = current.datasets.get(entry.key) if current else None
            state = None
            if entry.publisher_schema:
                reader.begin()
                try:
                    state = reader.publisher_state(entry.publisher_schema)
                finally:
                    reader.end()
            unchanged = (
                prior is not None
                and state is not None
                and prior.registry_version == entry.version
                and (prior.source_watermark, prior.gold_published_at) == state
            )
            print(
                f"{entry.key:40} {'skip (not published since)' if unchanged else 'read'}"
                f"  gold published: {state[1] if state else 'n/a'}"
            )
        return 0

    summary = export_datasets(
        reader,
        root,
        chosen,
        full=args.full,
        only=dict(item.split("=", 1) for item in args.only),
        scratch_directory=args.scratch
        or environment.get("ANALYTICS_SCRATCH_DIR")
        or None,
        # A dataset that fails is reported below; the others still run.
        keep_going=True,
    )
    for outcome in summary.outcomes:
        print(
            f"{outcome.key:40} {outcome.status:10} rows={outcome.rows:,} "
            f"new files={outcome.files_written} new bytes={outcome.bytes_written:,}"
            + (f"  {outcome.error}" if outcome.error else "")
        )
    if summary.snapshot_id:
        print(f"snapshot {summary.snapshot_id}; catalog {build_catalog(root)}")
    else:
        print("nothing had been published since the current snapshot")
    if summary.failures:
        print(
            f"{len(summary.failures)} dataset(s) failed: "
            + ", ".join(item.key for item in summary.failures)
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
