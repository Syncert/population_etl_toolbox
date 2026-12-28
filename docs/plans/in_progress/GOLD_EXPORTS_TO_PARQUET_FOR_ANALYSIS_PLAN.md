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

In progress. Slice 1, the prototype on drive G, is done and its pilot passed
(2026-12-12). Slice 2a, every source and its history (Nick, 2026-12-12:
"ideally this would get the gold layer for every source for full analytics
capabilities"), is merged. Slice 2b, the hourly export with a weekly full
pass, is built; none of it is deployed yet.
Requested by Nick on 2026-12-06: a long-term way to run custom
analytics without risking the live Postgres warehouse. He chose exporting
gold to Parquet and querying it with DuckDB ("Designing for 2 is best. I'd
rather start the long term approach"). The design is
[ADR-0016](../../decisions/0016-gold-is-exported-to-parquet-for-analysis-off-the-warehouse.md),
**proposed, not yet accepted**.

**Planning only until 2026-12-11.** Nick asked for planning first
(2026-12-06); the first cut of slice 1 written before that was parked and
has now been reworked as listed under "Phase 0". Slices 2 to 4 and phase 1
are not started. The real storage figure comes from the pilot.

**Prototype first, on drive G (Nick, 2026-12-11).** He asked to prototype
on a folder on OFFICE_LAB's drive G (SATA SSD) before any network setup, and
for the export to suit many setups. See "Phase 0". The share becomes phase
1. He gave the go for the prototype (slice 1) the same day.

**First pilot, 2026-12-12: failed, fixed.** The small tables exported
(glossary and religion study coverage, 3 files, 286,233 bytes). Every
dataset with a `numeric` column stopped before writing: Postgres describes
`numeric` with no precision as precision 65535, and that was passed to
DuckDB as a decimal size. No test had a real unsized `numeric`. The fix
measures the digits such a column's values use, in one scan of the
partitions being read, and sizes the decimal to them. A second fault was
found by reading the code before it could fail the rerun: ACS
`margin_of_error_pct` is divided in floating point upstream, has no fixed
scale, and is now carried as a float. The fix was run end to end against a
local Postgres 16. The rerun passed the same day; its
figures are under "Size and time".

This is stage 1 of
[`THE_WEBSITE_READS_A_SERVING_LAYER_NOT_THE_WAREHOUSE_PLAN.md`](../to_do/THE_WEBSITE_READS_A_SERVING_LAYER_NOT_THE_WAREHOUSE_PLAN.md).
Its trigger ("a question needs an ad-hoc scan and cannot become a gold
table") has fired.

## The shape

```mermaid
flowchart LR
  subgraph PG["Postgres warehouse (often switched off)"]
    G["gold_&lt;source&gt; views"]
    MP["gold_&lt;source&gt;.metric_publisher<br/>watermark + publication time"]
  end
  subgraph JOB["analytics-export container (hourly check)"]
    C1{"source published<br/>since last export?"}
    R["read changed source<br/>partition by partition<br/>(gold-only, read-only login)"]
    C2{"partition rows<br/>differ?"}
    V["verify: row count,<br/>exact sums, held-study lock"]
  end
  subgraph DISK["ANALYTICS_EXPORT_ROOT: one folder. Phase 0 drive G, phase 1 the network share"]
    F["data/&lt;source&gt;/&lt;dataset&gt;/key=value/.../&lt;fingerprint&gt;.parquet<br/>written once, never changed"]
    M["manifests/&lt;snapshot&gt;.json + current.json"]
    K["catalog/warehouse.duckdb<br/>views + meta.freshness"]
  end
  U["Analyst: DuckDB CLI, Python, notebook<br/>(works with the stack off)"]
  MP --> C1
  C1 -- no --> SKIP["skip, no scan"]
  C1 -- yes --> R
  G --> R --> C2
  C2 -- no --> KEEP["keep existing file"]
  C2 -- yes --> V --> F
  F --> M --> K --> U
```

## What is exported and how it is partitioned

The rules are in ADR-0016 (rules 2 and 4). In short:

| Dataset | Partition keys | Sorted by | Rows (measured where stated) |
|---|---|---|---|
| `census_acs.observations` at place and tract | `dataset_code`, `vintage_year`, `geo_level`, `state_fips` | `metric_code`, `geo_id` | about 2.35 billion (measured 2026-11-10) |
| `census_acs.observations` at nation, state, county, metro | `dataset_code`, `vintage_year`, `geo_level` | `metric_code`, `geo_id` | about 280 million (measured 2026-11-10) |
| Other facts over about 20 million rows | the source's year column, plus `geo_level` where there is more than one | measure, `geo_id`, period | not measured; slice 2 records each |
| Weekly, monthly and quarterly series (BLS, FRED, CDC ILINet and COVID, HHS, EIA, FBI, Census permits, FHFA, Treasury MTS, BEA, and their history) | the source's year column, or `period_year` computed from the period date where there is none, after any existing key (BLS `program_code`, FBI `product_id`) | measure, `geo_id`, period | not measured |
| Every other dataset (most sources) | none, one file | measure, `geo_id`, period | not measured |
| Definitions, coverage notes, glossary lookups | none, one file | key | small |

Why series are cut by year (Nick, 2026-12-12: a new BLS week must not
rewrite the whole source): only changed partitions are rewritten, so with a
year in the key a new period rewrites that year's file, and a revision that
reaches back (LAUS re-benchmarks about five years each spring) rewrites only
the years it touched. Appending only the new period was not chosen, because
it would keep revised figures stale. Unchanged partitions are still read
from Postgres and hashed on each publication of their source; only their
files are left alone. `period_year` is the calendar year of `period_end` (or
`observation_date`) and is stored in the files like every partition key.

The measure is a sort key, not a folder, so a query for one measure skips
the row groups that cannot hold it without creating millions of small files.

Not in the first version: boundary geometry, map-tile views, `app_api`
(`*_revision` history was added on 2026-12-12). Never: silver, raw, control.

## Size and time

**Estimate: about 20 GB for ACS, under 30 GB for all of gold. Budget 50 GB.**
Drive G had 1.85 TB free on 2026-12-12, so the budget is under 3% of it.

Measured by the pilot on OFFICE_LAB, 2026-12-12 (PR 410, real rows, written
to `G:\warehouse_analytics`): ACS 5-year 2023, Wisconsin, every level.

| Level | Rows | Bytes | Bytes a row |
|---|---|---|---|
| Place | 1,627,719 | 7,525,073 | 4.62 |
| Tract | 578,740 | 5,278,511 | 9.12 |
| County | 145,224 | 1,280,793 | 8.82 |
| State | 2,017 | 88,956 | 44.1 |
| All four files | 2,353,700 | 14,173,333 | 6.02 |

The planning figure was 15 bytes a row; the made-up test rows gave 6.7 to
8.4. Religion (1952 to 1990, the held studies excluded): 570,509 rows,
14,794,067 bytes, 25.9 bytes a row.

| Part | Value | How it is known |
|---|---|---|
| ACS rows by level | place 1.41 billion, tract 0.93 billion, county 198 million, metro 75 million, state and nation 6 million: 2.63 billion | Measured 2026-11-10 |
| ACS at the pilot's bytes a row for each level | 17.7 GB | Arithmetic: each level's rows times its measured bytes a row. Metro uses the county figure, nation the state figure; neither was in the pilot |
| Rows the tract backfill added since that count | about 0.22 billion, about 2 GB | Projected; the backfill finished 2026-11-16 and has not been re-counted |
| ACS estimate | about 20 GB | The two rows above |
| ACS in Postgres with indexes | 1,755 GiB | Measured 2026-11-10. The Parquet copy is roughly one ninetieth of it |
| Everything except ACS, newest figures | under 10 GB | Inference from Postgres sizes on 2026-11-01; only religion and the glossary are measured |
| History of the other sources (`_history`) | not known | Added 2026-12-12. Each holds every release's rows, so it is at least its newest dataset's size. ACS needs no history dataset: its observations already hold every release |

How wrong can it be? The pilot is one state and one release. Other states
and years hold the same tables and measures, so bytes a row should be close,
but that is an inference. Small states pay a fixed cost per file (the state
level file shows it: 44 bytes a row for 2,017 rows), which the estimate
ignores for place and tract files in small states. A doubling would be
40 GB and changes nothing about where the files can live.

**First full export: about 19 hours for ACS.** Extrapolated from one run:
2,353,700 rows in 57 seconds including container start, which is about
41,000 rows a second, applied to 2.85 billion rows. It leaves out the one
scan that measures the decimal columns and the queries for combinations of
release, level and state that hold no rows, and it assumes other states
read at Wisconsin's speed. It is resumable per partition. The unchanged
rerun took 37 seconds, and a `GROUP BY` over the pilot's ACS rows in the
catalog took 0.08 seconds.

Decimal types the pilot measured: ACS `value`, `estimate_value` and
`margin_of_error` are `DECIMAL(18,4)`; religion `value` is `DECIMAL(18,0)`.

## Phase 0: prototype on a folder on drive G

| | Phase 0, drive G | Phase 1, network share | Phase 2, object storage |
|---|---|---|---|
| Home | `G:\warehouse_analytics` (name is a proposal) | `\\server\warehouse_analytics` | An S3-compatible bucket |
| Export reaches it by | Bind mount, like `BACKUP_HOST_DIR` | Share mounted in its own container | Not built |
| Needs from Nick | A folder name | Share, account, mount test | A decision to build it |
| Stored password | None | One | Keys |
| Files and layout | Identical | Identical | Identical |
| Switching to it | | Copy the folder, change two settings | Second writer implementation |

- No change to the running stack. The export is run by hand in a one-off
  container of the scheduler image with the folder mounted for that run:
  `docker compose ... run --rm -v G:\warehouse_analytics:/opt/analytics
  airflow-scheduler python -m scripts.analytics_export --root /opt/analytics
  --dataset ...`. No hourly service, no Airflow DAG, no new setting in
  `stack.env` in phase 0. The image needs rebuilding once, for `duckdb`.
- Work files go to the container's temporary folder (`--scratch` or
  `ANALYTICS_SCRATCH_DIR` to move them) and are removed after each run.
- Nick reads it from Windows directly, at SATA speed: 2 GB of column data
  in about 4 seconds at 500 MB/s (arithmetic, not timed).
- Confirmed by the pilot, 2026-12-12: Docker Desktop on OFFICE_LAB
  bind-mounts a folder on G. The stack already bind-mounts the repository from drive H, so this is
  the same mechanism on another drive.
- Drive G had 1.85 TB free on 2026-12-12 (read during the pilot). The
  budget is 50 GB.

**What makes it portable** (ADR-0016 rules 3, 8, 9, 10):

| Choice | Effect |
|---|---|
| Plain Parquet, zstd, Hive folder names, one dataset per gold relation | Any Parquet tool reads it |
| Partition columns stored in the files as well as in folder names | Types never guessed from folder names; a single file is complete |
| `data/` holds only current files; replaced files move to `superseded/` | Reading a folder returns current gold, no manifest needed |
| Manifest JSON: columns and types, partition keys, per file path, rows, size, SHA-256 | Exact file list and checks in any language |
| `current.json` written last | A reader never sees half an export |
| `catalog/warehouse.duckdb` | Convenience only. Rebuilt from the manifest for wherever the folder is |
| Writer has four operations, one implementation (a directory) | Local folder, bind mount and mounted share are the same code |

**Tested 2026-12-11** on a small made-up dataset in the cloud session
(DuckDB 2.0.1, pyarrow 26.0.1, pandas 3.0.5, Polars 2.2.0). R was not tested.

| Layout | DuckDB | Polars | pyarrow and pandas |
|---|---|---|---|
| Keys only in folder names (usual Hive) | State `01` read as number 1 unless each type is declared | Same | Same, and pandas fails on a null key |
| Keys in the files too (**chosen**) | Correct text, folders skipped | Correct text | Hive read refused with a type error; correct with folder parsing off, no folder skipping |

**The share's mount test in phase 0:** none of it is needed. No share, no
`analytics_export` account, no password, no `SHARE_MOUNT_TEST.ps1`. The
write order and temporary-name rules are kept, so phase 1 changes no code.
The setup list and the test stay in the Library for phase 1.

**Rework done to the parked slice-1 patch (2026-12-11):**

1. Folder names: Hive `key=value`, and `__HIVE_DEFAULT_PARTITION__` for a
   null key in place of `_none`.
2. Keep the partition columns in the files; catalog views read with
   `hive_partitioning = true` and declared key types.
3. Manifest: add SHA-256, column types and partition keys.
4. Move replaced files to `superseded/` after the pointer changes, and
   finish an interrupted move at the next start.
5. Write through the four-operation directory writer.
6. Scratch moved out of the root to a local temporary folder.
7. A partition value that cannot be a folder name unchanged stops the
   export, so a folder name always equals the value.
8. Tests for 1 to 7, including a state code with a leading zero and a null
   key read back in DuckDB, Polars and pyarrow.

## Phase 1: the network share

Deferred until the prototype has been used. Everything below stands for
that phase.

Nick wants the Parquet files on his network server (a 2 TB enterprise SSD),
no lasting copy on OFFICE_LAB (2026-12-07), and asked whether Docker can be
opened to the network drive. ADR-0016 rule 12 compares three ways and
chooses the first, subject to one test.

| | A. Share mounted in its own export container (**chosen**) | B. Local staging, then a host task copies and clears (**fallback**) | C. Export speaks SMB itself |
|---|---|---|---|
| Lasting local copy | None | None | None |
| Local space during a run | Under about 7 GB of scratch | Under about 10 GB, capped at 27 GB if the server is down | Under about 7 GB |
| Share password stored | Yes (`stack.env`) | No | Yes |
| Server down | Export container retries; loads and site unaffected | Export pauses when staging is full | Export fails, retries next hour |
| Parts | One container | Container, host task, delete step | Container, one new library |

**The share is SMB** (Nick, 2026-12-07: "I can create it as a Samba
share"). What Nick creates on the server before the mount test:

| Thing | Value | Why |
|---|---|---|
| Share | `warehouse_analytics`, on the 2 TB SSD | One share for this and nothing else |
| Export account | `analytics_export`, own password, no shell login | The only writer. Its password goes into `stack.env`, typed by Nick |
| Its rights | Read and write on this share only | A leaked password exposes only copies of public figures |
| Nick's own account | Read only on this share | Analysis never writes to the share |
| Protocol | SMB 3.0 or newer; SMB 1 and guest off | The mount asks for `vers=3.0` |

The password must not contain a comma. Step-by-step setup (including a
`smb.conf` block, which assumes a Linux server and has not been run on it)
and the test script are in the project Library:
`analytics_export/SHARE_SETUP.md` and `analytics_export/SHARE_MOUNT_TEST.ps1`.

**A in practice.** A compose service `analytics-export` with two volumes:
the share (`driver: local`, `type: cifs`, `vers=3.0`, `uid=50000`, account from
`stack.env`) and a scratch volume. It runs
`python -m scripts.analytics_export --watch`: an hourly check that ends in
seconds when no source has published. It is not an Airflow DAG, so the
scheduler never depends on the share. For each changed partition it converts
in scratch, copies the Parquet file to the share under a temporary name,
checks size and SHA-256, renames it, and clears scratch. The manifest, the
catalog and `current.json` are written last, in that order.

**B if the mount test fails.** `scripts/analytics_publish.py --from <staging>
--to <share>` on the host (standard library only), registered like the
weekly backup task and run every few minutes during an export: copy each
staged file under a temporary name, verify, rename, then remove the staged
file; manifest, catalog and `current.json` last. The export pauses when
staging passes `ANALYTICS_STAGING_LIMIT_GB`. Removing a verified staged file
is the only delete in the design.

**Verified, assumed, not known.**

| Claim | Status |
|---|---|
| Windows network paths cannot be bind-mounted into Docker Desktop containers | Read in Docker's forum and docs, 2026-12-06. Not tested here |
| Docker's `local` volume driver mounts CIFS (SMB) | Documented by Docker |
| OFFICE_LAB's Docker VM can mount this particular share | Assumed. Not tested |
| A container on OFFICE_LAB can reach the server | Assumed. Not tested |
| Rename and pointer replace behave on this server | Assumed. Not tested |
| Protocol | SMB, a Samba share (Nick, 2026-12-07) |
| Server operating system, link speed, share path | Not known |

**The costs, plainly.**

- **Every query runs at network speed, and there is no local copy to fall
  back on.** A query needing 2 GB of column data: about 20 seconds on
  gigabit, 7 on 2.5 gigabit, 2 on 10 gigabit, against about a second on
  local NVMe. Arithmetic from link speeds, not timings.
- **Unfiltered queries open every file first.** Filter on release, year,
  level or state and only those folders are opened. A single measure across
  everything opens about 3,000 ACS files before reading data.
- **DuckDB's scratch space stays local** on the analyst's machine
  (`SET temp_directory`). A big sort or join uses local disk while it runs.
- **No server, no analysis.**
- **One more secret** for an SMB share. Use a server account that can write
  only this folder.
- **Not in the Airflow UI.** The export's log and `meta.freshness` show its
  state.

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
  study_year >= 2000`), and the glossary lookups. (2026-12-12: `study_coverage`
  left out since; it lists the held 2000-2020 studies, so the lock refused it.)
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

### Slice 2a. Every source, run by hand (built 2026-12-12)

- 196 registry entries across 40 sources: each source's newest figures
  (`observation_latest` or its own `*_latest` views), its own fact and
  lookup views (contest results, storm events, facilities, stations,
  series lists), its measure list (`measure_export`) and definitions, the
  shared glossary and geography, derived views that name their review, and
  history: each source's revision view and every-release view as
  `<dataset>_history` (Nick, 2026-12-12: "I'd incorporate as history as
  well. It's intended to cover everything").
- Written exclusions for the other 101 gold relations, each with a reason:
  publication state, serving copies of the same rows, map tiles, geometry,
  build bookkeeping, and derived views with no accepted review.
- Unit tests against the committed schema snapshot: every gold relation is
  exported or excluded, never both; every entry's relation and columns
  exist; every publishing source is covered; the religion lock is on every
  religion relation with a study year. A new gold view fails the build
  until someone decides.
- Database test: every entry exports from the disposable warehouse through
  the gold-only login.
- A run that stops part way through a large dataset resumes at the next
  partition (`progress/<dataset>.json`), so the long ACS read can be split
  over several stack-ups. ACS decimal columns are declared, so a full ACS
  export does not first scan every row to size them.
- `--source` limits a run to some sources; with no limit a run covers every
  dataset and skips the sources that have published nothing since.

Derived views exported, and the review each names:

| View | Review |
|---|---|
| `bls` and `fbi` `derived_calendar_rollup` | ADR-0007 |
| `census_acs.age_structure_summary` | ADR-0013 |
| `fbi.latest_county_rollup`, `latest_county_agency_rate` | ADR-0012 |
| `census_govfin.tax_mix`, `spending_mix` | ADR-0009 (cited in the view) |
| `census_govfin.tax_burden` | Taxes and public money plan T-5; no ADR, and its inputs are two programs |
| `treasury_mts.outlays_by_function`, `usaspending.awards_by_*` | Where public money goes plan; no ADR |

Not exported until reviewed: the elections lean groups and governor fiscal
views (ADR-0014 is proposed, not accepted), ACS figures apportioned to 2020
tracts (`acs_tract_comparable`), and BEA real disposable income.

Not verified until the first all-sources run: row counts and sizes of the
sources other than ACS and religion, and that every partition value
(`product_id`, `asset_id`, years) is usable as a folder name unchanged. A
value that is not stops that dataset with a message naming it.

### Slice 2b. On a schedule (built 2026-12-12, phase 0)

Nick, 2026-12-12, chose "Yes, plus a weekly full check": the export runs on
its own after loads, and once a week reads everything to catch a corrected
gold view.

- `analytics_export` Airflow DAG (DAG-025), hourly at minute 17, one run at
  a time, no retries (a stopped run resumes from its checkpoints next hour).
  It calls `analytics_export.scheduled.run_scheduled_export`. A source that
  has not published since the current snapshot costs one small query.
- Full pass: the first run when the last finished full pass
  (`scheduled_full.json` in the export folder) is seven days old or more.
  Counted from the last pass, not a clock time, because the stack is often
  off. One DAG does both so two scheduled writers never share the folder.
- `census_acs.observations` is not scheduled (`SCHEDULED_EXCLUSIONS`): any
  ACS publication marks the whole source as published, and reading it all
  takes about 19 hours. It stays a command, run with the DAG paused, until
  the export can tell which ACS partitions a publication changed.
- Phase 0 mount: `ANALYTICS_HOST_DIR` (OFFICE_LAB `G:/warehouse_analytics`)
  at `/opt/analytics` in the Airflow services, `ANALYTICS_EXPORT_ROOT=/opt/analytics`.
  Unset root: the task skips. A root the container cannot see: the task fails.
  This replaces the phase 1 `analytics-export` service for now; rule 12's
  share design still applies when phase 1 starts.
- Gold-only login passed to Airflow as `ANALYTICS_EXPORT_DB_USER` (falls back
  to the serving login), with `ANALYTICS_DB_HOST/PORT/NAME`.
- Not built yet: the `DQ-EXPORT-001..003` rules and the operations guide.

### Slice 3. The analyst's guide and housekeeping

- DONE (2026-12-12, Nick chose "Build generated guide"):
  `docs/user-guides/ANALYSING_THE_WAREHOUSE_WITH_DUCKDB.md` (open the
  catalog, the data rules, seven example queries that run in
  `tests/unit/analytics_export/test_guide.py` against every dataset's real
  columns); `docs/warehouse/analytics-datasets.md`, generated by
  `python -m scripts.analytics_guide` from the registry and the schema
  snapshot, checked by the same test; `meta.metric_definitions` in the
  catalog from `docs/semantics/metric_definitions.json`.
- `scripts/analytics_export_prune.py`: lists files no retained snapshot
  uses, with sizes. Dry run only by default; deleting is Nick's step.
- `docs/warehouse/data-sources.md` gains the dataset name beside each source
  (not done: it links to the generated reference instead).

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
pushd G:\warehouse_analytics          (phase 1: pushd \\server\warehouse_analytics)
duckdb -readonly catalog\warehouse.duckdb
```

Without the catalog, in other tools (each run on the made-up test dataset
on 2026-12-11, except R):

```python
# DuckDB, any client
duckdb.sql("""SELECT * FROM read_parquet(
  'G:/warehouse_analytics/data/census_acs/observations/**/*.parquet',
  hive_partitioning = true)
  WHERE vintage_year = 2023 AND state_fips = '55'""")

# Polars
pl.scan_parquet("G:/warehouse_analytics/data/census_acs/observations/**/*.parquet",
                hive_partitioning=True).filter(pl.col("vintage_year") == 2023).collect()

# pandas (folder parsing off: the columns are in the files)
pd.read_parquet("G:/warehouse_analytics/data/census_acs/observations",
                partitioning=None, filters=[("vintage_year", "==", 2023)],
                dtype_backend="pyarrow")

# pyarrow
ds.dataset("G:/warehouse_analytics/data/census_acs/observations",
           format="parquet").to_table(filter=ds.field("vintage_year") == 2023)
```

```r
# R, not tested. The duckdb package runs the same SQL as above.
con <- DBI::dbConnect(duckdb::duckdb())
DBI::dbGetQuery(con, "SELECT ... FROM read_parquet('G:/warehouse_analytics/data/...', hive_partitioning = true)")
```

pandas keeps exact decimals only with `dtype_backend="pyarrow"`; without it
they arrive as Python objects, correct but slow.

The views hold paths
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
  held for ASARB's permission and are absent, history included. Geometry is
  absent.
- **Newest or history.** A `_history` dataset holds every release's
  figures, so a period can appear more than once. For the figure the site
  shows, read the dataset without `_history`.
- **Sharing.** `meta.freshness.sharing` says whether a dataset's files may
  be passed on. Local analysis is always fine.

## Live steps (OFFICE_LAB, each needs Nick's go-ahead)

The stack is off by default. Nothing here runs until Nick asks for the stack
to come up, and the catch-up plan comes first as usual.

1. **Read-only sizing probe** (seconds): `reltuples` and sizes for gold
   relations, and one `SELECT` of each `metric_publisher`. Fills in the
   "not measured" rows above.
2. **Pilot** (slice 1, after merge and deploy), written to drive G: one
   ACS year, tract and place, one state. Records real bytes per row and rows per second.
3. **First full export** (after slice 2): reads all of gold once. Heavy
   read; resumable per partition. Proposed with the pilot's time estimate.
4. After that the hourly check does the work, and only when a source
   publishes.

One step does not need the warehouse. It belongs to phase 1 and is not
needed for the prototype:

0. **Share mount test** (five minutes, Docker Desktop running, stack off):
   a throwaway container with the share mounted writes a 1 MB file under a
   temporary name, renames it, reads it back, replaces a small pointer file
   twice, and times a 1 GB write and read. It leaves two small test files in
   the folder Nick names. Pass means option A; fail means option B. The
   timing replaces the link-speed arithmetic above. Nick runs
   `SHARE_MOUNT_TEST.ps1` himself and types the share account at its
   prompts; the password is masked in the output and never pasted into
   chat. The script removes the Docker volume definition it created,
   because that definition holds the password. Its shell steps pass
   against an ordinary folder; the PowerShell wrapper and the mount itself
   have not been run.

## Faults found in the 2026-12-28 FBI reload window (fixed)

1. A command-line run read publication states from the glossary's copy,
   which had not been harvested after the FBI reread, and skipped FBI as
   unpublished (`--full` was needed). The command line now reads each
   source's own `metric_publisher` view; the hourly schedule keeps the
   one-query copy (`--glossary-states` on the command line).
2. A run cut off between datasets had moved replaced files to `superseded/`
   while the catalog, built only at the end of a run, still named them.
   Now every run, skipped datasets or not, starts by comparing the files on
   disk with the current manifest (ADR-0016 rule 10): it rebuilds the
   catalog if the one in place was not built from that manifest
   (`meta.catalog_build` records the manifest's SHA-256), and only then
   moves files the manifest does not name out of `data/`. No record of
   pending work is kept. A catalog held open keeps the files in `data/`
   until one is in place; a catalog that cannot be built fails the run. A
   run that changes nothing and finds the catalog already built from the
   current manifest rebuilds nothing. The workspace UI catalog
   (`workspace/build_ui_catalog.py`, outside the repository) is still
   rebuilt by hand.
4. Found in review: the hourly run read the glossary's copy (12-15) after a
   command-line run had exported the 12-28 publication, and would have set
   the manifest back to 12-15 and read FBI again. A copy older than what a
   dataset was exported with is now checked against the source's own view.
5. Found in review: when the stack stopped under a run, the rollback on the
   closed connection raised its own error, which hid the first one and
   escaped `keep_going`. It is now logged and the dataset fails as any other.
3. The memory watcher stopped the stack at 30.6 GiB during
   `fbi.observations_history`. DuckDB's default is now 1GB and 2 threads
   (was 4GB and 4), set by `--memory-limit`/`--threads` or
   `ANALYTICS_DUCKDB_MEMORY_LIMIT`/`_THREADS`. Measured on the 12-21 FBI
   files in the cloud: the process peaked at 2.1-4.1 GB before, 1.07-1.12 GB
   after, 2.1-2.4 times slower. About 4-6 GB of the 12-28 rise is not
   explained by the export process (guess: Postgres page cache and scratch
   CSVs); the next window logs `docker stats` to find out.

6. Found in the second review (2026-12-28):
   - A run that skipped everything removed every `warehouse-*.duckdb*` file
     in `catalog/`. It now removes only a file named
     `warehouse-<snapshot>.duckdb` that records that snapshot inside.
   - A run cut off before its manifest was published left new files in
     `data/` beside the rows they replaced. New files are now written to
     `unpublished/` and enter `data/` as the manifest is published; the
     next start moves back any that got in without one.
   - A checkpoint of a pass that had been published could be resumed by a
     later `--full`, which then published the old values. The next start
     now marks such a checkpoint finished, and a run that skips a dataset
     abandons its unfinished pass. Still true: two `--full` runs in a row
     resume one another (ADR-0016 rule 10, last paragraph).
   - A catalog that could not be rebuilt on a run that skipped everything
     printed "skipped" and exited 0. It now exits 1 (the hourly task
     fails). A catalog only held open by another program still exits 0.
   - A glossary copy with no publication time no longer clears a known one.

7. Found in the third review (2026-12-28), in the fix for item 6:
   - The start-of-run check took any file named like the export's as its
     own, and compared paths case-sensitively, so on Windows a folder
     spelled in another case had its published files moved. The export now
     moves only a file it has a record of writing
     (`progress/files_written.txt`, or a manifest), and never one the
     current manifest names in any case.
   - A copy of a catalog named `warehouse-<snapshot>.duckdb` was removed.
     Only an alternate on the export's own list, with the same SHA-256, is.
   - After one failed catalog install, a later `--full` could resume a pass
     that had been published. Such a checkpoint is now retired before the
     catalog is tried.
   - A catalog put in place only by the command's last try left replaced
     files in `data/`. The command and the hourly run now end with the same
     settling step as the export.
   - A file put in place of an unpublished one was published under a
     checksum it did not have. A resumed file is now checked against its
     checkpoint.
   - Not built: a lock for one export per root (ADR-0016 rule 10).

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
- Moving the folder needs no re-export and no rebuild.
- With the server off, loads, the scheduler and the site run as usual; when
  the server returns, the next check brings the share up to date.
- An export interrupted at any point leaves the share's previous snapshot
  current and readable.
- From phase 1, after a run the warehouse machine holds no Parquet file.
- A user can follow the guide from nothing to the first query result with
  the stack off.

## Open questions for Nick

1. Accept ADR-0016 as proposed (plain Parquet with our own manifest, newest
   figures only, files never overwritten)?
2. The folder name on drive G (`G:\warehouse_analytics` is used unless he
   says otherwise).
3. Later, for phase 1, the server: create the Samba share and account above; what it runs, the share path, and the link
   speed to OFFICE_LAB. Then a go for the five-minute mount test.
4. Build slice 4 (the analyst login) or leave it?
