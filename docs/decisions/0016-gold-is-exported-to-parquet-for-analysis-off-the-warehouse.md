# ADR-0016: Gold is exported to Parquet files, and custom analysis runs in DuckDB off the warehouse

- **Status:** Proposed 2026-12-06. The direction (export gold to Parquet and
  query it with DuckDB, away from the live database) was chosen by the
  repository owner (Nick) on 2026-12-06. This record fixes how. It is not
  accepted until he says so. Amended the same day for his request to keep
  the files on a network server (rules 8, 9 and 12), and on 2026-12-07 for
  his choice that the network share is their only home and local disk is
  used only for scratch, with the export writing to the share from its own
  container. Amended 2026-12-11 for his request to prototype on a folder
  on a local drive first and to keep the files usable under many setups
  (rules 3, 8, 9, 10; rule 12 becomes the second phase).
- **Date:** 2026-12-06
- **Decision owners:** Repository owner and data-product maintainers
- **Related work:** [`GOLD_EXPORTS_TO_PARQUET_FOR_ANALYSIS_PLAN.md`](../plans/in_progress/GOLD_EXPORTS_TO_PARQUET_FOR_ANALYSIS_PLAN.md)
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

History is exported too (owner, 2026-12-12: "I'd incorporate as history as
well. It's intended to cover everything"): each source's `*_revision` view
and the every-release views (`crime_observation`, `crop_observation`,
`facility_history`, ...), beside the newest view and cut the same way, as
`<dataset>_history`. Not exported: boundary geometry, the map-tile views,
anything in `app_api`, and derived views with no accepted review. The
registry's written exclusions give the reason for each gold relation left
out.

### 3. Immutable files, one manifest per snapshot, one pointer

```text
<ANALYTICS_EXPORT_ROOT>/
  data/<source>/<dataset>/<key>=<value>/.../<fingerprint>.parquet
  unpublished/<same relative path>         (rule 10: written, in no manifest yet)
  superseded/<same relative path>          (rule 10)
  progress/<source>.<dataset>.json         (checkpoint of an unfinished pass)
  progress/files_written.txt               (rule 10: every data file the export wrote)
  manifests/<snapshot_id>.json
  current.json                 -> names the current snapshot's manifest
  catalog/warehouse.duckdb     -> views over the current snapshot's files
  catalog/warehouse.duckdb.building -> the catalog while it is being built
  catalog/alternates.json      -> rule 10: catalogs left beside one held open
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
- The manifest stores paths relative to the root, with forward slashes, so
  the folder can be moved or copied whole (rule 8).

**The files are ordinary Parquet, so that the setup around them can change
(owner, 2026-12-11).** Nothing below depends on DuckDB to be read.

| Rule | Why |
|---|---|
| One dataset per gold relation, zstd compression, no types newer readers alone understand (no geometry, no variant) | Any Parquet reader opens it |
| Money and counts as `DECIMAL`, dates as `DATE`, times as UTC microsecond timestamps, codes as text | A code such as state `01` keeps its zero; a figure keeps its digits |
| Partition folders use Hive naming (`vintage_year=2023/state_fips=55`), with `__HIVE_DEFAULT_PARTITION__` for a null key | Readers that understand it skip folders a filter rules out |
| **The partition columns are also stored inside every file** | A file read on its own is complete, and a reader never has to guess a type from a folder name. Tested 2026-12-11: with the columns only in folder names, DuckDB 2.0.1, pyarrow 26, pandas 3.0 and Polars 2.2 all read state `01` as the number 1 unless told each type. With the columns in the file, DuckDB and Polars return the text and still skip folders; pyarrow and pandas refuse a Hive read with a type error and read correctly with folder parsing off. A wrong read fails loudly or cannot happen. The cost is a few bytes per file, since a constant column compresses to almost nothing (inference, not measured) |
| The manifest carries, per dataset, the column names and types, the partition keys, and per file its relative path, row count, size and SHA-256 | A reader in any language can list exactly the current files and check them, with a JSON parser and nothing else |
| `data/` holds the current snapshot's files and no others (rule 10) | A plain folder read in any tool returns current gold, without reading the manifest |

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

Use `python -m scripts.analytics_export --root <folder> --status` with the
stack off. It reads the current manifest, even before the first catalog
install. In the catalog, set `file_search_path` as in rule 9 and query
`meta.export_status` and `meta.export_status_overall`. These views check
the catalog's snapshot. A held or alternate catalog can be older than
`current.json`. Rebuild an old-format catalog once to get the views.
Even one registered dataset enables both views for the whole registry.
Custom exports containing only unregistered datasets retain their own
view inventory.

The publisher-ready event retains its release identity. A newer
publication time at the same watermark makes it pending again, even if
the metric definitions are unchanged. An older delivery cannot turn back
the clock. An explicit requeue remains available for a content change.

The ten-minute `glossary_harvest` DAG commits its events first. When it
processes any, a separate task reads all publisher states with one query
using the same glossary connection settings and replaces `published.json`
atomically. Only success emits `warehouse://gold-glossary/published.json`.
A failed write retries that task alone. Zero events or an unset root skip
the outlet. An inaccessible configured folder fails. The dataset replaces
the hourly schedule for `analytics_export`, paused on creation with one
active run allowed. Verify coalescing on Airflow 2.9.3 before enabling.

The registry and expected paths and sizes are catalog tables. Each query
reads `published.json` (the dictionary's latest list by publisher schema)
and checks the named files. A missing list makes every row unknown. A
missing publisher or a list demonstrably older than the exported
publication is unknown too. Otherwise an absent manifest entry is never
exported, a missing or wrong-size file is file missing, and a partial
copy or a changed publication is behind. A complete, matching copy is
current. The four shared glossary lookups have no publisher. The exporter
reads them on every pass, so they must have been copied since the list
was read. The overall row counts all five states, names the oldest export
among the behind rows, and gives whole days since `scheduled_full.json`
(null until recorded). Only current and current_except_long_run (only
excluded datasets outstanding) exit zero.

Size checks do not re-hash contents. A same-size edit is invisible. A
corrected gold view without a publication needs a full check. A list
older than the last load can still agree with an old export. Check
`read_at` before relying on it.

### 8. Where the files live is configuration, and the layout is the same everywhere

`ANALYTICS_EXPORT_ROOT` names the home of the files as the export sees it.
No default: unset means the export fails with "path is not set" and writes
nothing. Every stored path is relative to the root, so moving the home is:
copy the folder and change the setting. No re-export and no rebuild.

The home changes in phases; the files do not (owner, 2026-12-11):

| Phase | Home | How the export reaches it | Status |
|---|---|---|---|
| 0. Prototype | A folder on a local drive of the warehouse machine (drive G, a SATA SSD) | A bind mount of that folder into the export's container, the way `BACKUP_HOST_DIR` is mounted today | Next. Needs no network setup, no account, no stored password |
| 1. Network share | The owner's SMB share (his choice of 2026-12-07 for the lasting home) | Rule 12: the share mounted in a dedicated container | After the prototype. The mount test and server setup wait until then |
| 2. Object storage | An S3-compatible bucket | Not designed in detail, not built | Only if asked. Kept possible, see below |

The export writes through one small interface with four operations: put a
finished file at a relative path, read a small text file, replace the
pointer, move a file between the root's top folders. One implementation is built: a
directory. A local folder, a bind mount and a mounted share are all a
directory, so phase 0 to phase 1 is configuration only. Object storage
would be a second implementation of the same four operations; an `s3://`
root is refused with a plain message until someone builds it. Nothing in
the layout needs a rename (other than the pointer, which an object store
replaces in one write), a lock, a link or a directory listing, so the
second implementation changes no file.

Local disk outside the root holds only scratch for the partition being
converted.

### 9. Opening it

`catalog/warehouse.duckdb` holds one schema per source and one view per
dataset, each naming exactly the current snapshot's files. A user opens that
file read-only with the DuckDB CLI, Python, or any DuckDB client, and queries
`census_acs.observations`, `bls.observations`, `meta.freshness`. The views
hold paths relative to the root, so the catalog is opened from the root
folder (or after `SET file_search_path`), and the same catalog works on the
share and on any mirror of it. It holds views and small metadata tables
and can be rebuilt from the manifest at any time.

**Catalog reuse (2026-12-29).** At startup, after a replacement and at
final install, the command and the after-load export compare the manifest's
SHA-256 and the reader root with `meta.catalog_build`. Both must match.
Several datasets can publish under one snapshot ID, so the final install
reads the current manifest again. A mismatch or a missing catalog requires
a full build. Each check, even before reuse, checks each distinct existing
parent folder once and each file path for links and junctions. A missing
parent earns no trust. These checks apply only to that batch of paths.

Every full build loads `meta.metric_definitions` from
`docs/semantics/metric_definitions.json`. If the last replacement already
installed the current views, final installation reuses them and refreshes
only that table in a private copy. The same atomic swap keeps readers
safe if the refresh stops. This preserves the final update for definitions
that changed during the export without binding every Parquet file again.
A run that skips all datasets leaves a matching catalog alone. To pick up
definitions immediately without a publication, run
`python -m scripts.analytics_catalog --root <root>` for a full rebuild.

The catalog is a convenience and never the only way in. Without it, any
tool reads `data/<source>/<dataset>` as a Parquet dataset (rule 3), and
`current.json` and the manifest are plain JSON. pyarrow, pandas and R's
arrow package read with Hive folder parsing switched off, because the
columns are already in the files; they then filter on the columns but open
each file's footer to do it, which is slower on a share. DuckDB and Polars
skip folders. Tested on a small made-up dataset, 2026-12-11; R not tested.

A filter on a partition key (release, year, level, state) must be answered
from folder names, without opening the files it rules out. Partition folders
therefore use Hive naming, with DuckDB's `__HIVE_DEFAULT_PARTITION__` for a
null key, and the views declare each key's type. This matters most on a
network share, where opening a file costs a round trip.

### 10. Superseded files are moved aside and listed, not deleted

`data/` equals the current snapshot, which is what lets tools that know
nothing of the manifest read a folder and get the right rows. Two rules
keep it so:

- **A new file is written to `unpublished/<same relative path>`** and moves
  into `data/` only as the manifest that names it is published.
- **A replaced file moves to `superseded/<same relative path>`** only once
  the catalog in place names the snapshot that replaced it, so no view of
  the catalog ever names a file that is gone. While the catalog is held
  open by another program, the replaced files wait in `data/`.

A folder read is exact only between exports. From the moment a changed
dataset's first new file moves into `data/` until its replaced files have
moved out, a folder read sees both files of a changed partition. That is
seconds in a run that finishes, and lasts until the next run when one is
stopped in between. A run over several datasets publishes them one at a
time, so readers also see some datasets new and others not yet. A reader
that needs exactness at every moment uses the catalog or the manifest's
file list.

**Every run starts by putting the folder right, whatever it then exports.**
It needs no record of what an earlier run was doing: it compares the files
on disk with the current manifest. It rebuilds the catalog if the one in
place was not built from that manifest. Then every file of its own under
`data/` that the manifest does not name moves out: back to `unpublished/`
if an unfinished pass wrote it (the run stopped between moving it in and
publishing), otherwise to `superseded/`. A checkpoint whose files are
exactly the snapshot's belongs to a pass that was published. It is marked
finished first, whether or not the catalog can be built, so that no later
pass resumes from it. A missing checkpointed file is rebuilt. A different
occupant stays in place and fails the dataset. If the catalog cannot be
built, no file moves and the run exits non-zero, even when it skipped every
dataset. The command and the after-load run end with the same step, so a
catalog that could only be put in place at the last try still leaves the
folder settled.

**One listing per run (2026-12-29).** Both entry points still walk all of
`data/` and `unpublished/` at startup, including on a skip. The temporary
file warnings, startup recovery, each dataset's cleanup, retries, final
install and report of unrecorded files share those names. The writer adds
new staged and promoted names as it goes, including files moved back to
staging. This list lasts only for the run. It supplies candidates, never
proof that a file exists, is absent or belongs to the export.

Each cleanup compares the candidates with the then-current manifest,
checks the actual paths and verifies ownership and bytes before moving
anything. Checkpoints are read afresh. A missing candidate is ignored.
Resume, adoption and no-replace installation still inspect the actual
files, so a later arrival cannot be overwritten on the strength of the
listing. An unrelated file added after the walk may first be reported
on the next run. The one-writer rule below still applies.

**The export moves only files it can verify.** After checking a temporary
copy and before staging it, the writer appends the data path, byte count
and SHA-256 separated by tabs to `progress/files_written.txt`. Old path-only
lines can stay. Retirement requires an exact path and matching bytes from
a verified entry, an unfinished checkpoint or a snapshot manifest. Live
paths are protected even in another case (Windows preserves spelling). A
file with a name like the export's that no record names is left where it
is, and every run prints its path, because a read of the folder counts its
rows. Under `catalog/` the export removes only an alternate catalog whose
name and SHA-256 are on its own list, `catalog/alternates.json`; while one
cannot be removed (a reader holds it open), the files it names wait in
`data/`. Anything else (an analyst's database, a backup, an edited copy, a
note, a link) is left where it is. Nothing is deleted except those
alternates. Older manifests remain as a record of what was
exported when; only the current one is promised to be readable.

**A catalog's write-ahead log is moved out of the way and kept.** A program
that opens `catalog/warehouse.duckdb` for writing and is killed leaves
`warehouse.duckdb.wal` beside it. DuckDB replays that log only into the file
it was written for; beside any other file it refuses to open the database,
for readers too ("WAL does not match database file"). So when the export
replaces a catalog it first renames that log to
`catalog/replaced-<UTC time>-<id>.wal`, then swaps the catalog in. The
renamed log is never deleted by the export and every move is logged with
both names: the export cannot prove whose bytes a file with that name holds,
so a person removes it. The same is done with the log of an alternate that is
retired. A cut between the two steps leaves the old catalog without its log,
as it was last checkpointed, and the log under its kept name. If the catalog
or the log is held open (Windows), the log is put back and the new catalog is
an alternate, as above; if it cannot be put back, or a log of the same name
has appeared meanwhile, the build fails and names the kept file. A run that
replaces no catalog leaves the log where it is: it matches the catalog in
place and readers replay it. What the log held is no longer in the catalog
after the swap; the catalog is the export's file and is replaced whole, so
tables an analyst adds to it never survived a publishing run. The look for
the log treats only "not found" as no log: any other failure stops the
build before the swap. Something with the log's name that is not a plain
file (a folder, a link, a reparse point) is never moved: the build stops and
says so. Not covered: a writer killed in the instant between the export's
look for a log and its swap, and a writer that is alive on Windows while its
log is renamed and is killed before the log is put back (its changes since
the last checkpoint are then in the kept file, not in the catalog).

Scans skip symlinks and junctions. Do not move folders by hand. Each copy
or JSON update uses a fresh, exclusively created `.writing` file. A retry
reports matching leftovers and leaves them in place: every run logs one
warning line per `*.<32 hex>.writing` file under `unpublished/`, the root,
`progress/`, `manifests/` and `catalog/`. A name never proves who wrote a
file, so the export never deletes one; a person removes them after looking,
while no export is running. No reader sees them. One left by a cut
between a hard link and the removal of the old name is a second name for
the bytes of the staged or published file: it may be deleted, and must
never be edited, because an edit would change that file too. Only metadata uses
atomic replacement. Staging and publishing refuse to overwrite a file,
adopt identical bytes and fail the dataset on a mismatch.

**One export at a time per root.** The after-load DAG always passes
`full=False`. A week passing changes nothing. For the weekly check an
operator triggers `analytics_export_full` in the UI or CLI. It has no
schedule, passes `full=True` and applies the same exclusions and configured
source filter. Both leave `census_acs.observations` to the command line.
Its status stays behind when gold advances until its own complete export.
A finished full pass records its time even if a dataset failed after
all were attempted. The task still fails. A stopped pass leaves no new
record. Check the task result as well as the age.

Compose init creates the one-slot `analytics_export_writer` pool shared
by both tasks. A per-DAG limit alone cannot serialize them. The command
line remains unguarded. Two writers can move each other's unpublished files
or lose a publication. Pause both DAGs and wait for both to finish before
a command-line export. See the [operations guide](../user-guides/ANALYTICS_EXPORT_OPERATIONS.md)
for setup and the read-only shutdown check. A lock
file was considered and left out: a run that is killed leaves it behind, so
every later run would refuse until a person removed it, and an
operating-system lock is not shared between the export's container and the
host.

A `--full` run resumes an unfinished pass of the same publication, so a
long pass survives a stop. The cost: rows that pass read before the stop
are not read again. If a view's definition changes a second time while a
`--full` pass is unfinished, run the export once without `--full` first (a
run that skips the dataset abandons the unfinished pass), then `--full`.

`python -m scripts.analytics_export_prune` reports what `superseded/` holds
(a dry run by default). Deleting is the owner's step. Because of rule 5 the
superseded set grows only by what sources actually revised.

### 11. What this is not

- Not what the website reads. The API keeps reading Postgres.
- Not a public download. Each registry entry records sharing terms
  (`public_domain`, `attribution`, `local_only`); publishing files needs its
  own decision and reads that field.
- Not a backup. It holds gold only and cannot rebuild the warehouse.

### 12. Phase 1: the export writes to the share from its own container

This rule applies from phase 1 (rule 8). The phase 0 prototype on a local
drive needs none of it: no share, no account, no stored password, no mount
test. The write order and temporary-name rules below hold in every phase.

The owner wants the files on his network server (a 2 TB enterprise SSD) and
no lasting copy on the warehouse machine (2026-12-07), and asked whether
Docker can be opened to the network drive. It can. Containers already reach
other machines on the network; what Docker Desktop on Windows cannot do is
show a Windows network path (a UNC path or mapped drive letter) inside a
container. The share has to be mounted by Docker itself, or written to by a
program that speaks SMB.

Three ways were compared:

| | A. Share mounted as a Docker volume, in a dedicated export container (**chosen, subject to the test below**) | B. Local staging, then a Windows host task copies to the share (**fallback**) | C. The export speaks SMB itself, no mount |
|---|---|---|---|
| How | Compose volume, `driver: local`, `type: cifs`, mounted only into an `analytics-export` service | Export writes to a local folder; a scheduled task on the host copies, verifies, then removes the staged file | A Python SMB client library uploads each finished file |
| Lasting local copy | None | None (staging is emptied after each verified copy) | None |
| Share password stored | Yes, in `stack.env` | No. The host task runs as the signed-in Windows user | Yes, in `stack.env` |
| If the server is down | Only the export container fails to start, and retries. Loads, scheduler and site are unaffected | Staging fills to its cap, the export pauses | The export fails with an ordinary error |
| Moving parts | One container | A container, a host task, and a delete step | One container, one new library |
| Catalog built where | In the export container (it sees the files as a folder) | On the host | On an analyst's machine (the container cannot open the files as a folder) |

**Chosen: A.** It is the direct answer to the question, it has the fewest
parts, and it needs no deletion step. What made a mounted share dangerous in
the first version of this rule was mounting it on the scheduler, where a
server reboot would stop every load. A separate container removes that: the
export is the only thing that depends on the share.

The proposed `analytics-export` service would need the same after-load signal,
rather than a separate timer. It
restarts itself when the share comes back, and mounts nothing but the share
and a scratch volume. Use an account on the server that can write only that
folder; its password sits in `stack.env` beside the database passwords and
never in the repository.

**The transport is SMB** (owner, 2026-12-07: he will create the share as a
Samba share). NFS was the other candidate and is not used: Windows reads SMB
natively, so the owner opens the same files from his own machine with no
extra client. What the owner creates on the server:

| Thing | Value |
|---|---|
| Share | `warehouse_analytics`, holding this export and nothing else |
| Export account | `analytics_export`: read and write on this share only, no other share, no shell login |
| The owner's own account | Read only on this share |
| Protocol | SMB 3.0 or newer; SMB 1 and guest access off |

The export mounts with `vers=3.0`, `uid=50000` (the image's user), and the
account above. The password must not contain a comma, because mount options
are comma separated. Docker keeps mount options, password included, in the
volume's definition on the warehouse machine, so the password is exactly as
exposed as the database passwords in `stack.env` and no more.

**What is verified and what is assumed.**

| Claim | Status |
|---|---|
| A UNC path or mapped drive cannot be bind-mounted on Docker Desktop for Windows | Read in Docker's forum and documentation, 2026-12-06. Not tested on OFFICE_LAB |
| Docker's `local` volume driver takes CIFS (SMB) mount options | Documented by Docker |
| Docker Desktop's Linux VM on OFFICE_LAB can actually mount this server's share | **Assumed. Not tested.** Depends on the VM's kernel and the server's SMB version |
| A container on OFFICE_LAB can reach the server | **Assumed** (standard Docker behaviour). Not tested |
| Rename-into-place and replacing `current.json` behave on this server as the table below requires | **Assumed. Not tested** |
| The share's protocol | SMB, served by Samba (owner, 2026-12-07) |
| What the server runs, the share path, and the link speed | **Not known** |

**The test that settles it** (five minutes, needs Docker Desktop running but
not the warehouse): start a throwaway container with the share mounted,
write a 1 MB file under a temporary name, rename it, read it back, replace a
small pointer file twice, and time a 1 GB write and read. It writes only
inside the folder the owner names and leaves two small test files there. If
any step fails, B is built instead. B is fully specified in the plan and
needs nothing from Docker.

**Local space while an export runs** (scratch volume, emptied after each
partition):

| Holds | Size | Basis |
|---|---|---|
| Text of one partition being converted | about 5 GB at most | Inference: the largest ACS slice is 128.5 million rows (5-year 2023, places; measured 2026-11-10); the largest state is assumed to be 8% of it, at about 450 bytes of text a row |
| DuckDB sort space for that partition | 1 to 2 GB | Inference |
| The finished Parquet file before it is copied to the share | about 150 MB | Planning figure of 15 bytes a row |

Peak under about 7 GB, for minutes; nothing after a run. Not measured; the
pilot records the peak. Scratch stays local because converting a partition
is many small writes, which a share does slowly, and so that the database
is never read at network speed.

Before phase 1, verify no-replace installation on the mount
(`scripts/probe_export_mount.py`, which writes only inside a scratch folder
it creates and removes). Windows uses rename. Elsewhere the writer uses the
first of these the filesystem supports: a hard link, removing the old name
only after the new one exists; `renameat2(RENAME_NOREPLACE)`; a check
followed by a rename. The last is not one step and relies on one writer per
root; a root that needs it says so once in the log of every run.

| It does | It never relies on |
|---|---|
| Create a new file under a unique temporary name and install it within the same folder | File locks or symlinks |
| Write data files to `unpublished/`, move them into `data/`, then write the manifest and replace `current.json`; build the catalog after it, and move replaced files aside only once that catalog is in place (rule 10) | Timestamps to detect change (it compares the manifest's size and SHA-256) |
| Skip a file already present with the manifest's size and hash | Overwriting a data file: names are fingerprints, so a name is written once |
| Verify every copy (size and SHA-256) before it is listed in a manifest | Case-sensitive names, characters Windows forbids, or paths over 240 characters |
| Retry the `current.json` replace when a reader has it open, then give up cleanly | Deleting anything on the share |

Until `current.json` is replaced the share shows the previous snapshot,
whole. A data file that no published manifest names is invisible to
readers, because the catalog lists files exactly.

**Analysis reads the share directly.** There is no local copy to fall back
on, so query speed is network speed, and this is the real cost of the
choice:

| Link | Throughput | A query that needs 2 GB of column data |
|---|---|---|
| Gigabit | about 110 MB a second | about 20 seconds |
| 2.5 gigabit | about 280 MB a second | about 7 seconds |
| 10 gigabit | up to about 1,100 MB a second, or the server's SSD and SMB speed if lower | about 2 seconds |
| Local NVMe, for comparison | several thousand MB a second | about a second |

These are arithmetic from link speeds, not timings. The owner describes the
network as fast; its actual speed is not recorded yet.

- Each file opened costs round trips. A query that filters on release, year,
  level or state opens only the matching folders (rule 9). One that does
  not, such as a single measure across every year and level, opens every
  file of the dataset (about 3,000 for ACS) before reading any data.
- DuckDB's own scratch space must be on a local disk
  (`SET temp_directory`), never on the share. A large sort or join uses
  local space while it runs.
- With the server off there is no analysis. The warehouse and the site are
  unaffected.

If a piece of work proves too slow over the link, a copy tool can mirror
chosen datasets onto a local disk for that work. That
is an opt-in for one job, not part of the standing design.

## Size

**Measured 2026-12-12** by the pilot on real rows (ACS 5-year 2023,
Wisconsin, every level): 6.02 bytes a row, against the 15 assumed below.
That puts ACS at about 20 GB and all of gold under 30 GB. The plan's "Size
and time" section holds the measurement; the figures below are the
planning estimate this record was written with.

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
budget it fits. The warehouse machine holds no lasting copy (rule 12).

The first build slice replaces the assumption with a measurement: one ACS
year at tract and place grain for one state is exported and its bytes per row
recorded before the full export runs. The time the first full export takes
is **not known** and is measured the same way.

## Alternatives considered

| Option | Why not |
|---|---|
| **DuckLake** (DuckDB's lakehouse format, 1.0 in April 2026) | It provides snapshots and file tracking natively and is the closest alternative. Not chosen now: its catalog is a database file with one writer, so an analyst's open session and the export can block each other; it would not remove the need for our own change detection or freshness record; and it is one more format to keep in step. The Parquet files written here can be registered in a DuckLake later without copying, so this choice is cheap to revisit. **Revisit if** time travel across snapshots becomes a real need or the hand-kept manifest grows awkward. |
| Mount the share on the scheduler container | A server reboot would stop every load. Rule 12 mounts it only in the export's own container. |
| Keep a lasting local copy and publish a second one to the share | Faster analysis on the warehouse machine, at 60 GB of local disk. Offered and declined by the owner (2026-12-07): the network is fast and the server's SSD is enterprise grade. |
| Overwrite one file per partition in place | Simpler globs for other tools, but a reader can see half of an export, a crash leaves a mix, and replacing an open file fails on Windows. |
| A full dated folder per export | Rewrites everything each run. Breaks the churn rule and multiplies the size by the number of snapshots kept. |
| `pg_duckdb` inside the warehouse | Adds an extension and a crash risk to the source of truth, and still needs the stack running. |
| A read replica | Copies raw and silver the analysis never reads, and needs a second server running. |
| Only a guardrailed analyst role on Postgres | Stops a runaway query but does not make a scan fast, and needs the stack running. Kept as a small optional companion (see the plan), not as the answer. |

## Consequences

- One new Python dependency (`duckdb`, pinned).
  Rows reach DuckDB as the text Postgres prints (`COPY ... TO STDOUT`), so no
  DuckDB extension is downloaded and a `numeric` never passes through
  floating point.
- The files exist once, on the share. The warehouse machine uses under
  about 7 GB of scratch while an export runs and nothing afterwards.
- One more container (`analytics-export`) and, for an SMB share, one more
  secret in `stack.env`.
- Analysis speed is the network's, and analysis needs the server on.
- The current local deployment runs the export in Airflow. See its task
  log and the live status views in rule 7.
- The first full export reads all of gold once. That is a heavy read on a
  machine whose warehouse is normally off. It needs the owner's go-ahead and
  runs per partition, so it can stop and resume.
- Analysis can run with the stack off. The copy is as fresh as the last
  export, and says so.
- A new source needs a registry entry. The test in rule 2 makes forgetting
  one a failed build.
- An analyst who needs revision history, geometry, silver or raw still needs
  Postgres. Those are named exclusions, not oversights.
