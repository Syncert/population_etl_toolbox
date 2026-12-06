---
id: gold-exports-to-parquet-for-analysis
depends_on: []
parallel_safe: true
complexity: high
verify:
  - python -m pytest tests/unit/analytics_export -q
  - ruff format --check . ; ruff check .
  - RUN_INTEGRATION_TESTS=1 python -m pytest -m "integration and database" tests/integration/database -k "analytics_export" -q
  - python -m pytest tests/dags -m dag -q
---

# Custom analysis runs on Parquet files in DuckDB, not on the live warehouse

## Status

To do. Requested by Nick on 2026-12-06: a long-term way to run custom
analytics without risking the live Postgres warehouse. He chose exporting
gold to Parquet and querying it with DuckDB ("Designing for 2 is best. I'd
rather start the long term approach"). The design is
[ADR-0016](../../decisions/0016-gold-is-exported-to-parquet-for-analysis-off-the-warehouse.md),
**proposed, not yet accepted**.

**Planning only (Nick, 2026-12-06).** Nothing is built or deployed from this
plan until he says so. The first thing he wants is the real storage figure;
see "Getting the real storage figure". A first cut of slice 1 was written
before that instruction and is parked as a patch outside the repository
(`/mnt/project-files/analytics_export/slice1_wip.patch`), unmerged.

This is stage 1 of
[`THE_WEBSITE_READS_A_SERVING_LAYER_NOT_THE_WAREHOUSE_PLAN.md`](THE_WEBSITE_READS_A_SERVING_LAYER_NOT_THE_WAREHOUSE_PLAN.md).
Its trigger ("a question needs an ad-hoc scan and cannot become a gold
table") has fired.

## The shape

```mermaid
flowchart LR
  subgraph PG["Postgres warehouse (often switched off)"]
    G["gold_&lt;source&gt; views"]
    MP["gold_&lt;source&gt;.metric_publisher<br/>watermark + publication time"]
  end
  subgraph JOB["analytics_export DAG (hourly check)"]
    C1{"source published<br/>since last export?"}
    R["read changed source<br/>partition by partition<br/>(gold-only, read-only login)"]
    C2{"partition rows<br/>differ?"}
    V["verify: row count,<br/>exact sums, held-study lock"]
  end
  subgraph DISK["ANALYTICS_EXPORT_ROOT (local, drive H)"]
    F["data/&lt;source&gt;/&lt;dataset&gt;/.../&lt;fingerprint&gt;.parquet<br/>written once, never changed"]
    M["manifests/&lt;snapshot&gt;.json + current.json"]
    K["catalog/warehouse.duckdb<br/>views + meta.freshness"]
  end
  subgraph NET["ANALYTICS_PUBLISH_ROOT (network server, 2 TB SSD)"]
    P["same folder, copied by a host task:<br/>data files, manifests, catalog,<br/>current.json last"]
  end
  U["Analyst: DuckDB CLI, Python, notebook<br/>(works with the stack off)"]
  MP --> C1
  C1 -- no --> SKIP["skip, no scan"]
  C1 -- yes --> R
  G --> R --> C2
  C2 -- no --> KEEP["keep existing file"]
  C2 -- yes --> V --> F
  F --> M --> K --> U
  K -- publish --> P --> U
```

## What is exported and how it is partitioned

The rules are in ADR-0016 (rules 2 and 4). In short:

| Dataset | Partition keys | Sorted by | Rows (measured where stated) |
|---|---|---|---|
| `census_acs.observations` at place and tract | `dataset_code`, `vintage_year`, `geo_level`, `state_fips` | `metric_code`, `geo_id` | about 2.35 billion (measured 2026-11-10) |
| `census_acs.observations` at nation, state, county, metro | `dataset_code`, `vintage_year`, `geo_level` | `metric_code`, `geo_id` | about 280 million (measured 2026-11-10) |
| Other facts over about 20 million rows | the source's year column, plus `geo_level` where there is more than one | measure, `geo_id`, period | not measured; slice 2 records each |
| Every other dataset (most sources) | none, one file | measure, `geo_id`, period | not measured |
| Definitions, coverage notes, glossary lookups | none, one file | key | small |

The measure is a sort key, not a folder, so a query for one measure skips
the row groups that cannot hold it without creating millions of small files.

Not in the first version: `*_revision` history, boundary geometry, map-tile
views, `app_api`. Never: silver, raw, control.

## Size and time

**Estimate: about 45 GB for ACS, under 60 GB for all of gold. Budget 100 GB.**
Drive H has about 4 TB free.

| Part | Value | How it is known |
|---|---|---|
| ACS rows by level | place 1.41 billion, tract 0.93 billion, county 198 million, metro 75 million, state and nation 6 million: 2.63 billion | Measured 2026-11-10 |
| ACS rows after the tract backfill | about 2.85 billion | Projected from the same measurement; the backfill finished 2026-11-16 and has not been re-counted |
| ACS in Postgres with indexes | 1,755 GiB (about 717 bytes a row) | Measured 2026-11-10 |
| Parquet bytes per ACS row | 6.7 to 8.4 | Measured, but on made-up rows with the table's 39 columns (DuckDB 2.0.1, zstd). Not real data |
| Planning bytes per row | 15 | Assumption: twice the test |
| Everything except ACS | under 10 GB | Inference from Postgres sizes on 2026-11-01; newer sources not measured |

Against the 2 TB network drive (Nick, 2026-12-06):

| Case | Size | Share of 2 TB |
|---|---|---|
| Estimate, all of gold | 60 GB | 3% |
| Budget, with superseded files | 100 GB | 5% |
| Pessimistic (50 bytes a row) | about 150 GB | 8% |

The drive is not a constraint at any of these. The same space is used on
drive H for the local root.

How wrong can it be? The unknown is bytes per row. At the test's 8 it is
23 GB. At 15 it is 43 GB. At 50, which would mean Parquet compresses this
table worse than any reported case of repeated labelled rows, it is 143 GB.
None of these changes where the files can live. The number matters for the
budget line and for how long the first export takes, not for whether it fits.

Not known at all: how long the first full export takes.

## Getting the real storage figure

This needs real rows, and real rows are only in the warehouse, which is off.
The cloud session cannot reach it and holds no real ACS extract.

Prepared, read-only, in `/mnt/project-files/analytics_export/`:

1. `SIZING_PROBE.sql` (seconds): rows, heap and index bytes for every gold
   table and partition and for the silver facts behind gold views; the level
   and release names; the decimal precision values actually use.
2. `SIZING_SAMPLE.md` (minutes): three `\copy` exports of one ACS release
   (Wisconsin tracts, Wisconsin places, every county) to gzipped CSV, timed.

The samples are converted to Parquet in the design thread and give real
bytes per row at the three levels that hold 97% of the rows, a total for all
of gold, and the read speed that sets the first export's duration. This
section is then rewritten with measured figures only.

When: the next time the stack is up for a load. It does not need its own
start. It writes nothing and needs no deploy.

## The network share

Nick wants the Parquet files on his network server (a 2 TB enterprise SSD).
ADR-0016 rule 12 has the reasoning; this is the working shape.

| | Local root (drive H) | Published copy (network share) |
|---|---|---|
| Setting | `ANALYTICS_EXPORT_ROOT` | `ANALYTICS_PUBLISH_ROOT`, a UNC path |
| Written by | The export, in Docker | A host task, as the signed-in Windows user |
| Needs a stored password | No | No (the Windows user already reaches the share) |
| If the server is down | Unaffected | Publish fails and retries next run; loads and the export carry on |
| Query speed | NVMe | Limited by the link (about 110 MB a second on gigabit) |
| Who reads it | Analysis on the warehouse machine | Any other machine on the network |

`scripts/analytics_publish.py --from <root> --to <root>` (standard library
only, so the host's bare Python runs it):

1. Read `current.json` and its manifest at the source.
2. For each data file the manifest lists: skip it if the target has it at
   the manifest's size; otherwise copy to `<name>.copying`, check the size,
   rename.
3. Copy the manifest and the catalog the same way.
4. Replace the target's `current.json` last. Retry briefly if a reader has
   it open; if it stays open, exit non-zero having changed nothing a reader
   can see.
5. `--verify` re-reads every listed file and compares SHA-256 with the
   manifest. `--dataset` limits the copy, for a small mirror on a laptop.

It deletes nothing. The prune report (slice 3) covers both roots.

Stated plainly, the costs:

- **Queries over the network are slower.** On gigabit, a query that needs
  2 GB of column data takes about 20 seconds against about a second on the
  local NVMe. Filter on release, year, level or state and only those folders
  are opened; leave them out and every file of the dataset is opened first.
- **Two copies** of about 60 GB.
- **Two moving parts** (export, then publish) instead of one, and the share
  can be one publish behind.
- **Not measured.** The speeds above are arithmetic from link speeds, not
  timings. The pilot runs the same three queries against both roots.

Not known, and needed before slice 2: what the server runs (Windows, a NAS
system, Linux), whether the share is SMB or NFS, and the link speed between
it and OFFICE_LAB.

## Slices

One PR each. Each is usable when it merges.

### Slice 1. The exporter, by hand, on a few datasets

- `data_ingestion_toolbox/analytics_export/`: `registry.py` (dataset
  entries), `export.py` (source check, partition read, fingerprint, verify,
  write), `manifest.py` (read, write, atomic publish of `current.json`),
  `catalog.py` (builds `catalog/warehouse.duckdb` from a manifest),
  `paths.py` (`resolve_export_root`, modelled on `capture_export`).
- Registry entries for: ACS observations, BLS observations, religion
  (`observation_latest`, `study_coverage`, with `must_be_empty:
  study_year >= 2000`), and the glossary lookups.
- `scripts/analytics_export.py`: `--dataset`, `--full`, `--dry-run` (prints
  what would be read and written, reads only `metric_publisher`).
- `scripts/analytics_catalog.py --root <path>`: rebuild the catalog for
  wherever the folder now is.
- `duckdb` pinned in the `airflow` and `dev` extras. Rows are read with
  Postgres `COPY ... TO STDOUT` over psycopg2, so no DuckDB extension is
  needed.
- The export connects as a gold-only login: the serving login by default, or
  its own (`provision_api_readonly.py --role-name analytics_exporter`, which
  joins the same policy role) so its sessions are attributable.
- Partition folders in Hive naming, the manifest records each file's
  SHA-256, and the catalog prunes on folder names (ADR-0016 rules 9 and 12).

Tests:

- Unit (DuckDB only, no Postgres): fingerprint is order-independent and
  changes when any value, null or status changes; an unchanged partition
  keeps its file (same path, same modified time); a changed partition gets
  a new file and the old one stays on disk; an interrupted export leaves
  `current.json` on the previous snapshot; `must_be_empty` fails the
  dataset; a decimal that would not fit its declared scale fails the
  dataset; the catalog built for a moved root reads the same rows; unset
  root raises and writes nothing.
- Database tier: export from the disposable warehouse, then compare row
  counts and exact sums per dataset with Postgres; null stays null; a
  religion fixture with a held study produces no held row; the export login
  cannot select from a silver table.

Ends with the pilot on OFFICE_LAB (see "Live steps").

### Slice 2. Every source, on a schedule

- Registry entries for every publisher schema, or a written exclusion. Unit
  test: a schema with `metric_publisher` and neither fails the build.
- `dags/analytics_export_dag.py`: hourly, `max_active_runs=1`, its own pool
  of one slot. A run that finds no source has published since the manifest
  ends in seconds without scanning. New DAGs arrive paused.
- Compose: `ANALYTICS_EXPORT_HOST_DIR` bind mount and
  `ANALYTICS_EXPORT_ROOT`, unset by default.
- `scripts/analytics_publish.py` and `scripts/register_analytics_publish_task.ps1`
  (modelled on `register_backup_task.ps1`): hourly, a no-op when the target's
  `current.json` already names the local snapshot. Unit tests on a temporary
  folder: an interrupted copy leaves the target's previous snapshot current;
  a truncated file is recopied; nothing is deleted; `current.json` moves
  last; a name Windows forbids is refused at export time.
- DuckDB limits for the task: 4 GB memory, 4 threads, scratch under the
  export root. The WSL VM is capped at 48 GB and Postgres holds 20 GB of it.
- Data-quality rules (WARN, daily): `DQ-EXPORT-001` the manifest's row count
  per dataset equals gold's; `DQ-EXPORT-002` a source whose gold publication
  is more than a day newer than its export; `DQ-EXPORT-003` any row matching
  a `must_be_empty` condition (FAIL). The publish task writes its own log;
  a lagging share shows as an older `snapshot_id` in the share's
  `meta.freshness`.
- `docs/user-guides/ANALYTICS_EXPORT_OPERATIONS.md`: run, resume, move the
  folder, read a failure. Adds one line to the shutdown routine: confirm the
  export has caught up before the stack goes down.

### Slice 3. The analyst's guide and housekeeping

- `docs/user-guides/ANALYSING_THE_WAREHOUSE_WITH_DUCKDB.md` (short): install
  DuckDB, open the catalog read-only, `meta.freshness`, the data rules below,
  the example queries, what is not in the files.
- `scripts/analytics_export_prune.py`: lists files no retained snapshot
  uses, with sizes. Dry run only by default; deleting is Nick's step.
- `docs/warehouse/data-sources.md` gains the dataset name beside each source.

### Slice 4 (optional, independent). A guardrailed analyst login on Postgres

For the questions the files cannot answer (revision history, geometry) and
for quick looks while the stack is up. Not a substitute for slices 1 to 3: it
stops a runaway query, it does not make a scan fast.

`analyst_reader`, defined beside `api_reader` in the bootstrap policy:

| Setting | Value | Stops |
|---|---|---|
| Grants | `SELECT` on gold schemas only | reading silver, raw, control |
| `default_transaction_read_only` | `on` | any write |
| `statement_timeout` | `5min` | a query that runs away |
| `idle_in_transaction_session_timeout` | `10min` | a forgotten GUI tab holding back vacuum |
| `lock_timeout` | `5s` | queueing behind, and in front of, a load's lock |
| `work_mem` | `64MB` | one sort or hash taking the machine's memory |
| `temp_file_limit` | `20GB` | a spill filling the disk |
| `max_parallel_workers_per_gather` | `2` | one query taking every core |
| `CONNECTION LIMIT` | `3` | a client opening a pool |

These are role defaults. A session can raise the timeouts and `work_mem`
with `SET`; the grants, the read-only default and the connection limit it
cannot escape. That is accepted: the role guards against accidents, not
against its own user. The values are
proposals; Nick may change them. Database-tier test: each setting is present
on the role, a write fails, a silver select fails, a `pg_sleep` past the
timeout is cancelled.

## Opening it (what slice 3's guide will say)

```text
cd /d H:\warehouse_analytics
duckdb -readonly catalog\warehouse.duckdb
```

From another machine, the published copy opens the same way
(`pushd \\server\share\warehouse_analytics`). The views hold paths
relative to the folder, so open it from there, or run
`SET file_search_path = '<folder>'` first. Keep DuckDB's scratch space
local: `SET temp_directory = 'C:/temp/duckdb'`.

```sql
-- How fresh is each source's copy?
SELECT source, dataset, newest_period, gold_published_at, exported_at
FROM meta.freshness ORDER BY source;

-- One measure, every county, every 5-year release.
SELECT geo_id, county_name, state_name, vintage_year, value, margin_of_error
FROM census_acs.observations
WHERE metric_code = 'acs:B19013_001E'
  AND dataset_code = 'acs5' AND geo_level = 'county';

-- Change between two releases, with both figures and both margins shown.
SELECT a.geo_id, a.county_name, a.value AS v2012, a.margin_of_error AS moe2012,
       b.value AS v2022, b.margin_of_error AS moe2022, b.value - a.value AS change
FROM census_acs.observations a
JOIN census_acs.observations b USING (geo_id, metric_code, dataset_code, geo_level)
WHERE metric_code = 'acs:B19013_001E' AND dataset_code = 'acs5'
  AND geo_level = 'county' AND a.vintage_year = 2012 AND b.vintage_year = 2022
  AND a.value IS NOT NULL AND b.value IS NOT NULL;
```

From Python: `duckdb.connect(path, read_only=True).sql(query).pl()` returns a
Polars frame.

The metric codes and column names above are illustrative until slice 1 runs
against real gold; the guide's queries are executed as tests.

## Data rules an analyst inherits

The files carry gold as it is, so the site's rules arrive with the data. The
guide states them where the analyst will read them:

- **Null is missing.** Not zero. Filter or count nulls on purpose. A sum over
  a column with nulls is a sum of what was published.
- **True to source.** A figure is what the publisher printed, including
  known discrepancies the site flags. Status, annotation and coverage-note
  columns are in the same row; read them.
- **No extrapolation in the data.** Nothing is estimated down to a finer
  level, scaled forward, or rolled from monthly to annual. An analysis that
  does any of these is the analyst's derived figure and should say so.
- **Derived is labelled.** `meta.freshness.kind` is `published` or
  `derived`.
- **Not everything is here.** The 2000, 2010 and 2020 religion studies are
  held for ASARB's permission and are absent. Revision history and geometry
  are absent.
- **Sharing.** `meta.freshness.sharing` says whether a dataset's files may
  be passed on. Local analysis is always fine.

## Live steps (OFFICE_LAB, each needs Nick's go-ahead)

The stack is off by default. Nothing here runs until Nick asks for the stack
to come up, and the catch-up plan comes first as usual.

1. **Read-only sizing probe** (seconds): `reltuples` and sizes for gold
   relations, and one `SELECT` of each `metric_publisher`. Fills in the
   "not measured" rows above.
2. **Pilot** (slice 1, after merge and deploy): one ACS year, tract and
   place, one state. Records real bytes per row and rows per second.
3. **First full export** (after slice 2): reads all of gold once. Heavy
   read; resumable per partition. Proposed with the pilot's time estimate.
4. **Share check** (with the pilot): publish the pilot snapshot to the
   share, then time the same three queries against the share and the local
   root. Writes only inside the folder Nick names on the share.
5. After that the hourly check does the work, and only when a source
   publishes.

## Acceptance criteria

- An export of unchanged gold writes no data file and publishes no new
  snapshot.
- A change to one state's ACS tract rows replaces that state's file for
  that year and no other file.
- Row counts and exact numeric sums match gold for every exported dataset.
- No file contains a row from a held study; a test proves the lock fails
  the export when one is introduced.
- The export login cannot read outside gold.
- `meta.freshness` shows, per dataset, when gold published and when the
  copy was taken.
- Moving either folder needs no re-export and no rebuild.
- With the server off, an export still completes locally; when the server
  returns, one publish run brings the share to the current snapshot.
- A publish interrupted at any point leaves the share's previous snapshot
  current and readable.
- A user can follow the guide from nothing to the first query result with
  the stack off.

## Open questions for Nick

1. Accept ADR-0016 as proposed (plain Parquet with our own manifest, newest
   figures only, files never overwritten)?
2. Local root `H:\warehouse_analytics`, published to the network server.
   Which share path, what does the server run, and what is the link speed?
3. Build slice 4 (the analyst login) or leave it?
