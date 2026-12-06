# ADR-0016: Gold is exported to Parquet files, and custom analysis runs in DuckDB off the warehouse

- **Status:** Proposed 2026-12-06. The direction (export gold to Parquet and
  query it with DuckDB, away from the live database) was chosen by the
  repository owner (Nick) on 2026-12-06. This record fixes how. It is not
  accepted until he says so. Amended the same day for his request to keep
  the files on a network server (rules 8, 9 and 12).
- **Date:** 2026-12-06
- **Decision owners:** Repository owner and data-product maintainers
- **Related work:** [`GOLD_EXPORTS_TO_PARQUET_FOR_ANALYSIS_PLAN.md`](../plans/to_do/GOLD_EXPORTS_TO_PARQUET_FOR_ANALYSIS_PLAN.md)
  (the build plan); stage 1 of
  [`THE_WEBSITE_READS_A_SERVING_LAYER_NOT_THE_WAREHOUSE_PLAN.md`](../plans/to_do/THE_WEBSITE_READS_A_SERVING_LAYER_NOT_THE_WAREHOUSE_PLAN.md),
  which named this option and left it waiting for a trigger.
- **Builds on:** [ADR-0001](0001-data-layer-boundaries.md) (gold is the
  published layer; derived copies are rebuildable and never a second source
  of truth) and [ADR-0006](0006-capture-history-survives-a-reset.md) (an
  export is a read, written outside the database volume, with a manifest).
- **Constraints it respects:** gold only, never silver or raw; no
  extrapolation; true-to-source values; null means missing; a refresh never
  rewrites unchanged data; studies held for a publisher's permission stay
  held; deletes are the owner's.

## Context

The trigger the serving-layer plan set for this stage has fired. Dashboards
cannot cover every story the owner wants to tell, and a heavy ad-hoc query on
the one Postgres competes with loads and with the site for the same cache,
disk and locks. The warehouse is also switched off most of the time to leave
the machine's compute free, which makes "connect and query" unavailable
exactly when analysis is wanted.

What an analysis needs is different from what the site needs. The site reads
one place at a time through indexes. An analysis reads one measure across
every place and many years. Postgres stores the ACS reporting table at about
717 bytes a row with its indexes (1,755 GiB for 2.63 billion rows, measured
2026-11-10), and scans it row by row. A columnar file stores the same rows in
a small fraction of that and reads only the columns a query names.

Gold is not one table. Each source owns a schema (`gold_bea`, `gold_census`,
`gold_elections`, ...), most with an `observation_latest` and an
`observation_revision` view whose columns are that source's own. Each also
exposes `metric_publisher`, which states the source's watermark and the time
of its last publication. There are about 45 such schemas.

## Decision

### 1. A derived copy of gold, read through a gold-only role

Postgres stays the only source of truth. The Parquet files are a rebuildable
copy of gold, like gold is of silver. The export connects as a read-only
login that holds the same gold-only grants as `api_reader`
(`default_transaction_read_only = on`, `SELECT` on gold schemas, nothing
else), so reading silver, raw or control tables is not a rule to remember but
a permission the export does not have. The export writes nothing to the
database. Its ledger is the manifest on disk (rule 5).

### 2. A registry names what is exported; anything not named is not exported

`data_ingestion_toolbox/analytics_export/registry.py` lists each dataset: the
gold relation it reads, its partition and sort columns, its numeric column
types, and how it may be shared. A unit test fails when a publisher schema
has neither an entry nor a written exclusion, so a new source is a decision
and not a default.

The first version exports, per source:

| Kind | Relations | Why |
|---|---|---|
| Newest published figures | `observation_latest`, `*_latest`, `rpt_*`, and the source's own named fact views (`contest_result`, `flow_latest`, `event_detail`, `facility_latest`, ...) | What every analysis starts from |
| Definitions | `measure_definition`, `measure_export`, `dim_*`, coverage and era views (`study_coverage`, `recording_era`, `state_coverage`, `coverage_gap`) | The notes that say what a figure means and what is missing |
| Shared lookups | `gold_glossary.dim_metric_catalog`, `dim_source_system`, `dim_geography`, `geo_relationship` (no geometry) | Names, grains, parents |
| Reviewed derived views | `tax_burden`, `spending_mix`, `county_rollup`, `age_structure_summary`, lean groups, calendar rollups | Already-reviewed derivations. Marked `derived: true` in the manifest so a provider figure and a derived one are never confused |

Not exported in the first version: revision history (`*_revision`), which
multiplies the size and is needed only for "what did the source say then"
questions; boundary geometry; the map-tile views; anything in `app_api`.
Each can be added later as a registry entry.

### 3. Immutable files, one manifest per snapshot, one pointer

```text
<ANALYTICS_EXPORT_ROOT>/
  data/<source>/<dataset>/<partition keys>/<fingerprint>.parquet
  manifests/<snapshot_id>.json
  current.json                 -> names the current snapshot's manifest
  catalog/warehouse.duckdb     -> views over the current snapshot's files
  README.txt
```

- A data file is written once and never changed. Its name is the fingerprint
  of its rows.
- A **snapshot** is a manifest: the list of files that together are gold as
  of that export. A new snapshot reuses every file whose partition did not
  change and adds files only for partitions that did.
- `current.json` is replaced last, by an atomic rename. A failed or
  interrupted export leaves the previous snapshot current and intact. A
  reader in the middle of a query is never handed half of a new snapshot.
- The manifest stores paths relative to the root, so the folder can be moved
  or copied whole (rule 8).

### 4. Partition by what changes together; sort by what queries filter on

The partition is the unit of change. If one row in a partition changes, that
partition's file is replaced, so partitions follow how sources publish:

| Dataset size | Partition keys | Sort order inside a file |
|---|---|---|
| ACS at place and tract grain (about 2.3 billion of the 2.63 billion rows) | `dataset_code`, `vintage_year`, `geo_level`, `state_fips` | `metric_code`, `geo_id` |
| ACS at nation, state, county, metro | `dataset_code`, `vintage_year`, `geo_level` | `metric_code`, `geo_id` |
| Other large facts (over about 20 million rows: LODES, USAspending, storm events, QCEW, IRS flows) | the source's own year column, and `geo_level` where the view has more than one | measure, then `geo_id`, then period |
| Everything else | none: one file per dataset | measure, then `geo_id`, then period |

The measure is deliberately **not** a partition key. ACS alone has thousands
of measures; a folder per measure would mean millions of small files. Sorting
by measure gives the same pruning, because Parquet records each row group's
minimum and maximum and DuckDB skips row groups that cannot match.

The ACS partitions mirror the serving refresh, which already republishes one
state at a time and skips unchanged states (#306). A revision to one state's
tracts replaces one file of a few tens of megabytes, not a year of the
country.

Files are written with zstd compression and DuckDB's default row-group size.

### 5. Nothing unchanged is rewritten (the churn rule), checked twice

1. **Source level, before reading any rows.** The export reads each
   `gold_<source>.metric_publisher` and compares the watermark, the
   publication time and the registry entry's version with what the current
   manifest recorded. A source that has published nothing since is skipped
   without a scan. On a normal day almost every source stops here.
2. **Partition level, before publishing a file.** For a source that did
   change, each partition is read, written to a temporary file, and
   fingerprinted (row count plus an order-independent hash of every row's
   values). If the fingerprint equals the one in the manifest, the temporary
   file is discarded and the existing file stays. Only a partition whose rows
   differ gets a new file.

A `--full` run skips step 1 (for use after a view's definition changes) and
still cannot rewrite an unchanged partition, because step 2 always applies.

### 6. Figures are carried as gold holds them

- **No arithmetic.** The export selects columns. It does not sum, average,
  fill, rank, interpolate or convert. Nothing is rolled from monthly to
  annual. No figure is produced for a level a source did not publish.
- **Null stays null.** A missing value is a Parquet null, not zero or an
  empty string. Every status, annotation, coverage-note and margin-of-error
  column the gold view has is exported beside the value.
- **Exact numbers.** Postgres `numeric` columns are written as Parquet
  decimals at a scale the registry declares, never as floating point. After
  writing a partition the export compares its row count and the exact sum of
  each numeric column with the same figures from Postgres, inside one
  read-only transaction. A mismatch fails that dataset and publishes nothing
  for it.
- **Held studies stay held.** The export reads only gold, and gold already
  leaves out the 2000, 2010 and 2020 religion studies until ASARB's
  permission is recorded. As a second lock, a registry entry may carry a
  `must_be_empty` condition (for religion: `study_year >= 2000`). If a
  written file contains a matching row the dataset fails. The condition is
  removed in the same change that marks the study served.
- **Derived is labelled.** The manifest marks each dataset `published` or
  `derived`, and names the ADR that reviewed a derived one.

The catalog's views are plain `SELECT *` over the files. Convenience views
that join or reshape belong to the analyst's own session, not to the export.

### 7. The manifest is the freshness statement

For every dataset the manifest records: source, gold relation, `published` or
`derived`, row count, bytes, the newest period in the data, the source
watermark, **when gold last published it** (`gold_published_at`), **when this
copy was taken** (`exported_at`), the snapshot that last changed it, and the
sharing terms. The catalog exposes this as a table:

```sql
SELECT source, dataset, newest_period, gold_published_at, exported_at
FROM meta.freshness ORDER BY gold_published_at;
```

An analysis can state "as of" from the data itself, and a stale copy is
visible before it is used.

### 8. Where the files live is configuration: a local root, and a published copy

Two settings, both plain paths, neither with a default:

- `ANALYTICS_EXPORT_ROOT`: where the export writes. A folder on a local
  drive of the warehouse machine, bind-mounted into the scheduler, outside
  the database volume. Unset means the export task fails with "path is not
  set" and writes nothing.
- `ANALYTICS_PUBLISH_ROOT` (optional): where the finished snapshot is
  copied. Any path the Windows host can write, including a network share
  (`\\server\share\warehouse_analytics`). This is the copy analysts on
  other machines open. Rule 12 says how it is written.

Every stored path is relative to its root. Moving either folder is: copy it
and change the setting. No re-export and no rebuild.

### 9. Opening it

`catalog/warehouse.duckdb` holds one schema per source and one view per
dataset, each naming exactly the current snapshot's files. A user opens that
file read-only with the DuckDB CLI, Python, or any DuckDB client, and queries
`census_acs.observations`, `bls.observations`, `meta.freshness`. The views
hold paths relative to the root, so the catalog is opened from the root
folder (or after `SET file_search_path`), and the same catalog works on the
local root, the published copy, and any mirror of either. It is small (views
only) and can be rebuilt from the manifest at any time.

A filter on a partition key (release, year, level, state) must be answered
from folder names, without opening the files it rules out. Partition folders
therefore use Hive naming, with DuckDB's `__HIVE_DEFAULT_PARTITION__` for a
null key, and the views declare each key's type. This matters most on a
network share, where opening a file costs a round trip.

### 10. Superseded files are listed, not deleted

A file no snapshot in the retention window refers to is reported by
`python -m scripts.analytics_export_prune` (a dry run by default). Deleting
is the owner's step. Because of rule 5 the superseded set grows only by what
sources actually revised.

### 11. What this is not

- Not what the website reads. The API keeps reading Postgres.
- Not a public download. Each registry entry records sharing terms
  (`public_domain`, `attribution`, `local_only`); publishing files needs its
  own decision and reads that field.
- Not a backup. It holds gold only and cannot rebuild the warehouse.

### 12. The network copy is published from the local root, never written first

The owner wants the files on a network server (a 2 TB enterprise SSD,
2026-12-06). The export does not write there directly. It finishes a
snapshot on the local root, and a publish step copies it:

```text
Postgres --export (in Docker)--> local root (drive H) --publish (Windows host)--> network share
                                   scratch, sort space        new data files
                                   atomic renames             manifests, catalog
                                   always reachable           current.json last
```

Why two steps:

- **Docker on Windows cannot bind-mount a network share.** A UNC path or a
  mapped drive letter is not visible inside Docker Desktop's Linux VM. The
  documented route is a named volume the VM mounts itself over CIFS, with
  the share's user name and password in the compose environment. If that
  mount fails, every container that uses the volume fails to start. Mounted
  on the scheduler, a server reboot would stop every load. That is too much
  to hang on an analytics copy.
- **The publish step runs on the host as the signed-in Windows user**, the
  way the weekly backup task does. That user already reaches the share, so
  no share password is stored anywhere.
- **The warehouse never waits on the network.** The export holds a database
  snapshot open while it reads. With local writes that time does not depend
  on the server or the link.
- **The local root is a fast copy on the warehouse machine**, on NVMe, for
  heavy analysis there.

How the publish step stays correct on SMB. It uses only operations SMB does
reliably, and relies on none it does not:

| It does | It never relies on |
|---|---|
| Create a new file under a temporary name, then rename it within the same folder | File locks, hard links or symlinks |
| Copy data files first, then manifests, then the catalog, then replace `current.json` last | Timestamps to detect change (it compares the manifest's size and SHA-256) |
| Skip a file already present with the manifest's size | Overwriting a data file: names are fingerprints, so a name is written once |
| Check each copied file's size, and its SHA-256 on `--verify` | Case-sensitive names, characters Windows forbids, or paths over 240 characters |
| Retry the `current.json` replace when a reader has it open, then give up cleanly | Deleting anything on the share |

Until `current.json` is replaced the share shows the previous snapshot,
whole. If the share is unreachable the publish step fails and says so; the
local snapshot is unaffected and the next run copies what is missing. A
data-quality rule warns when the published snapshot is behind the local one.

The same step, pointed the other way, mirrors the share (or part of it) onto
any machine's local disk for faster queries.

**Reading over the network: what it costs.** DuckDB reads the share like any
folder. Nothing breaks, but it is slower than a local disk:

- Throughput is capped by the link. Gigabit Ethernet moves about 110 MB a
  second; the warehouse machine's NVMe moves several thousand. A query that
  needs 2 GB of column data waits about 20 seconds on gigabit and about a
  second locally. A 2.5 or 10 gigabit link narrows this in proportion.
- Each file opened costs round trips. A query that filters on release, year,
  level or state opens only the matching folders (rule 9). One that does
  not, such as a single measure across every year and level, opens every
  file of the dataset before reading any data.
- DuckDB's own scratch space must stay on a local disk
  (`SET temp_directory`), never on the share.

So: small and filtered queries are fine from the share. For heavy or
repeated work, query the local root on the warehouse machine, or mirror the
datasets needed onto the machine in use. None of this is measured yet; the
pilot times the same three queries against the share and the local root.

The direct alternative (a CIFS volume mounted only in a separate export
container, so the scheduler does not depend on it) stays possible and is
recorded under "Alternatives considered".

## Size

| Figure | Value | Basis |
|---|---|---|
| ACS reporting rows | 2.63 billion, about 8% more after the tract backfill that finished 2026-11-16 | **Measured** 2026-11-10 (`acs_measure_20261110`), projection from the same file |
| ACS in Postgres, with indexes | 1,755 GiB | **Measured** 2026-11-10 |
| Parquet bytes per ACS row | 6.7 to 8.4 | **Measured on made-up rows** with the table's 39 columns and real cardinalities (4.2 million rows, zstd, DuckDB 2.0.1, 2026-12-06). Not real data |
| Planning figure | 15 bytes a row | **Assumption:** twice the test, because real labels and names are longer and more varied than the test's |
| ACS as Parquet | about 45 GB | 2.85 billion × 15 bytes |
| Everything else in gold | under 10 GB | **Inference.** Non-ACS gold was under 10 GB in Postgres on 2026-11-01; sources added since have not been measured |
| Folder budget | 100 GB | Above, plus superseded files and sort scratch space |

Against the 2 TB network drive: 60 GB is 3% of it and the 100 GB budget is
5%. At a deliberately pessimistic 50 bytes a row the ACS files would be
about 143 GB, 7%. Revision history, if it is ever exported, would be several
times the newest-figures size and is not sized here; even at ten times the
budget it fits. The local root needs the same space on drive H, which has
about 4 TB free.

The first build slice replaces the assumption with a measurement: one ACS
year at tract and place grain for one state is exported and its bytes per row
recorded before the full export runs. The time the first full export takes
is **not known** and is measured the same way.

## Alternatives considered

| Option | Why not |
|---|---|
| **DuckLake** (DuckDB's lakehouse format, 1.0 in April 2026) | It provides snapshots and file tracking natively and is the closest alternative. Not chosen now: its catalog is a database file with one writer, so an analyst's open session and the export can block each other; it would not remove the need for our own change detection or freshness record; and it is one more format to keep in step. The Parquet files written here can be registered in a DuckLake later without copying, so this choice is cheap to revisit. **Revisit if** time travel across snapshots becomes a real need or the hand-kept manifest grows awkward. |
| Write straight to the share from Docker (CIFS volume) | One copy instead of two, but a share password in the compose environment, a container that will not start when the server is down, and the database snapshot held open at network speed. Acceptable only in its own export container. **Revisit if** the 60 GB local copy is unwanted. |
| Overwrite one file per partition in place | Simpler globs for other tools, but a reader can see half of an export, a crash leaves a mix, and replacing an open file fails on Windows. |
| A full dated folder per export | Rewrites everything each run. Breaks the churn rule and multiplies the size by the number of snapshots kept. |
| `pg_duckdb` inside the warehouse | Adds an extension and a crash risk to the source of truth, and still needs the stack running. |
| A read replica | Copies raw and silver the analysis never reads, and needs a second server running. |
| Only a guardrailed analyst role on Postgres | Stops a runaway query but does not make a scan fast, and needs the stack running. Kept as a small optional companion (see the plan), not as the answer. |

## Consequences

- One new scheduled job, one mounted local folder, one host task that
  publishes to the share, and one new Python dependency (`duckdb`, pinned).
  Rows reach DuckDB as the text Postgres prints (`COPY ... TO STDOUT`), so no
  DuckDB extension is downloaded and a `numeric` never passes through
  floating point.
- The files exist twice: on the warehouse machine and on the share. About
  60 GB each.
- The first full export reads all of gold once. That is a heavy read on a
  machine whose warehouse is normally off. It needs the owner's go-ahead and
  runs per partition, so it can stop and resume.
- Analysis can run with the stack off. The copy is as fresh as the last
  export, and says so.
- A new source needs a registry entry. The test in rule 2 makes forgetting
  one a failed build.
- An analyst who needs revision history, geometry, silver or raw still needs
  Postgres. Those are named exclusions, not oversights.
