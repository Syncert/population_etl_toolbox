#!/usr/bin/env python3
"""Export gold to Parquet for analysis off the warehouse (ADR-0016).

    python -m scripts.analytics_export --env-file infra/docker/stack.env --dry-run
    python -m scripts.analytics_export --env-file infra/docker/stack.env --dataset bls.observations

    python -m scripts.analytics_export --root <folder> --status
    python -m scripts.analytics_export --wait-current --timeout 900

--status is offline. --wait-current observes event and DAG state through
the existing dictionary and metadata logins in read-only sessions.

The export connects as the gold-only login (`ANALYTICS_EXPORT_DB_USER`, falling back to
the serving login `ANALYTICS_API_DB_USER`), never as the warehouse owner. It
writes nothing to the database.
"""

from __future__ import annotations

import argparse
import json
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
from data_ingestion_toolbox.analytics_export.export import (
    DEFAULT_MEMORY_LIMIT,
    DEFAULT_THREADS,
    MEMORY_LIMIT_SETTING,
    THREADS_SETTING,
    install_catalog,
    skip_decision,
    unrecorded_files,
)
from data_ingestion_toolbox.analytics_export.status import status_report
from data_ingestion_toolbox.analytics_export.target import DirectoryTarget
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


def build_reader(
    values: dict[str, str],
    environment: dict[str, str],
    *,
    glossary_states: bool = False,
) -> PostgresGoldReader:
    """The reader a command-line run uses. It reads each source's own
    `metric_publisher` view: a load moves it in the same transaction as its
    rows, while the glossary's copy follows only after a harvest. On
    2026-12-28 a normal run skipped an FBI reread as "nothing published"
    because it read the copy."""
    timeout = str(environment.get("ANALYTICS_STATEMENT_TIMEOUT_MS") or "").strip()
    return PostgresGoldReader(
        connection_factory(values),
        live_publication_state=not glossary_states,
        **({"statement_timeout_ms": int(timeout)} if timeout else {}),
    )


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
        "--glossary-states",
        action="store_true",
        help="read each source's publication state from the glossary's copy "
        "(one query) instead of its own metric_publisher view. Cheaper, but "
        "the copy lags a load until glossary_harvest runs, and a load it has "
        "not seen is skipped as unpublished",
    )
    parser.add_argument(
        "--memory-limit",
        help="DuckDB's memory for staging a partition, for example 512MB or "
        f"2GB; overrides {MEMORY_LIMIT_SETTING}. Default {DEFAULT_MEMORY_LIMIT}. "
        "The process peaks near this; more is faster on large partitions",
    )
    parser.add_argument(
        "--threads",
        help=f"DuckDB threads; overrides {THREADS_SETTING}. Default {DEFAULT_THREADS}",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="read only each source's publication state and say what would be read",
    )
    checks = parser.add_mutually_exclusive_group()
    checks.add_argument(
        "--wait-current",
        action="store_true",
        help="wait for events, both export DAGs and file freshness",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        metavar="SECONDS",
        help="shutdown wait limit (default 900 seconds)",
    )
    checks.add_argument(
        "--status", action="store_true", help="check every dataset offline"
    )
    args = parser.parse_args()
    if any("=" not in item for item in args.only):
        parser.error("--only takes KEY=VALUE")

    values = load_env_file(Path(args.env_file))
    environment = {**values, **os.environ}
    root = (
        Path(args.root) if args.root else resolve_export_root(environment=environment)
    )
    if args.timeout is not None and (args.timeout < 0 or not args.wait_current):
        parser.error(
            "--timeout requires --wait-current and a non-negative number of seconds"
        )
    if args.wait_current:
        from data_ingestion_toolbox.analytics_export.readiness import wait_current

        try:
            return wait_current(
                root, environment, 900 if args.timeout is None else args.timeout
            )
        except ValueError as error:
            parser.error(str(error))
    if args.status:
        report = status_report(root)
        print(json.dumps(report, indent=2))
        return int(report["overall"]["status"] == "behind")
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
    reader = build_reader(values, environment, glossary_states=args.glossary_states)
    memory_limit = (
        args.memory_limit
        or str(environment.get(MEMORY_LIMIT_SETTING) or "").strip()
        or DEFAULT_MEMORY_LIMIT
    )
    threads = (
        args.threads
        or str(environment.get(THREADS_SETTING) or "").strip()
        or DEFAULT_THREADS
    )

    if args.dry_run:
        # The same decision the export makes (rule 5, step 1), with the
        # same --full and --only, completeness and missing files.
        target = DirectoryTarget(root)
        current = read_current_manifest(target) if root.exists() else None
        only = dict(item.split("=", 1) for item in args.only)
        for entry in chosen:
            prior = current.datasets.get(entry.key) if current else None
            reader.begin()
            try:
                state, skip = skip_decision(
                    reader, target, entry, prior, full=args.full, only=only
                )
            finally:
                reader.end()
            print(
                f"{entry.key:40} {'skip (not published since)' if skip else 'read'}"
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
        memory_limit=memory_limit,
        threads=threads,
        # A dataset that fails is reported below; the others still run.
        keep_going=True,
    )
    for outcome in summary.outcomes:
        print(
            f"{outcome.key:40} {outcome.status:10} rows={outcome.rows:,} "
            f"new files={outcome.files_written} new bytes={outcome.bytes_written:,}"
            + (f"  {outcome.error}" if outcome.error else "")
        )
    failed = False
    if summary.snapshot_id:
        built = install_catalog(root, build_catalog, listing=summary.listing)
        print(f"snapshot {summary.snapshot_id}; catalog {built}")
    else:
        print("nothing had been published since the current snapshot")
        if summary.catalog_error:
            # Not "skipped, all is well": the catalog in place does not
            # name the current snapshot and could not be rebuilt.
            print(f"the catalog is out of date: {summary.catalog_error}")
            failed = True
    unknown = unrecorded_files(root, listing=summary.listing)
    if unknown:
        # Left alone on purpose; said every run, because a read of the
        # folder (not of the catalog) counts these rows.
        print(
            f"{len(unknown)} file(s) under data/ that this export did not "
            "write were left there:\n  " + "\n  ".join(unknown)
        )
    if summary.failures:
        print(
            f"{len(summary.failures)} dataset(s) failed: "
            + ", ".join(item.key for item in summary.failures)
        )
    return 1 if failed or summary.failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
