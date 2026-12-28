# Beta warehouse reset and re-ingestion

Use this procedure only for the disposable beta analytics warehouse. It deletes
all warehouse data. It does not reset the separate Airflow metadata database.

## 1. Stage one immutable repository revision

Deploy these paths from the same commit; do not mix revisions:

- `dags/` to the configured Airflow DAG directory;
- `src/` to the directory included in the Airflow containers' `PYTHONPATH`; and
- `sql/` on the host from which the warehouse bootstrap is executed.

The root `sql/` directory is required by the bootstrap operator, not by normal
DAG imports. The runtime DDL used by DAG tasks is packaged below `src/`, for
all seven sources: each owns its control, silver, gold and publisher
definitions under its package's `DDL/` directories, the bootstrap manifest
applies those files, and the source's `ensure_*_schema` task re-applies them at
the head of every DAG run. A step under `sql/migrations/` carries only what a
populated warehouse needs and a rerunnable file cannot do -- a data rewrite or
a constraint swap -- so a warehouse whose migrations are behind is repaired by
the DAG rather than written to by it.

Restart the scheduler and every worker after replacing Python files. Confirm
that all of them mount the same staged revision.

## 2. Pause ingestion and verify the target

Pause `silver_ref`, `acs_ingest`, `census_pep_ingest`, `bls_ingest`,
`fred_ingest`, `cdc_ingest`, `fbi_ucr_ingest`, and
`usda_nass_crop_ingest`. Preserve environment configuration and API keys; the
reset does not recreate Airflow connections, variables, pools, or secrets.

### Export the captures first. This step is not optional.

Per [ADR-0006](../decisions/0006-capture-history-survives-a-reset.md), capture
history survives a reset. **Providers do not serve their past**: a FRED vintage,
a CDC release since superseded, a NASS revision or an FBI refresh captured
before this reset cannot be captured again after it. Section 5 below re-ingests
*current* provider data, so without this step the reset destroys evidence that
no later run can reproduce.

Run the export and read what it reports before dropping anything:

```bash
# CAPTURE_EXPORT_ROOT must already point at a writable path OUTSIDE the
# database volume. An export sharing a volume with the database it protects
# does not survive this procedure.
airflow dags trigger raw_capture_export
```

Then confirm the export exists, covers the captures you expect, and verifies:

```bash
ls "${CAPTURE_EXPORT_ROOT}"                       # one directory per run
cat "${CAPTURE_EXPORT_ROOT}"/capture-export-*/manifest.json
python -c "from data_ingestion_toolbox.capture_export import verify_export; \
           print(verify_export('<the directory you just listed>'), 'payloads verified')"
```

`verify_export` recomputes each payload's sha256 and compares it to the name
the file is under, and fails if the manifest's count and the directory's
contents disagree. A failure here is a reason to stop the reset, not a reason
to proceed carefully: an export that cannot be verified cannot be restored,
and step 4 below has nothing to put back.

Note the directory's name. Step 4 restores from it.

**The database this section drops is the one your deployment names, not a
literal.** `public_data` is the id of the Airflow *connection* every DAG
resolves; the database it points at is that connection's `--conn-schema`,
which each Compose stack sets alongside `PUBLIC_DATA_DB_NAME` from one value
(`population_etl` on the shipped stacks, your own name on an external one).
Read it once and substitute it for `public_data` in the commands below:

```bash
airflow connections get public_data -o json   # the "schema" field
```

Confirm it is the disposable analytics database and not the Airflow metadata
database. A deployment where those are the same database has a defect that
predates this reset: dropping the warehouse would drop Airflow with it. The
Compose stacks are guarded against it (DEPLOY-007) and the Airflow-only
stack's Postgres refuses to initialize if the two names agree.

From a PostgreSQL administrator session connected to the maintenance database
`postgres`, run:

```sql
SELECT pg_terminate_backend(pid)
FROM pg_stat_activity
WHERE datname = 'public_data'
  AND pid <> pg_backend_pid();

DROP DATABASE IF EXISTS public_data;
CREATE DATABASE public_data
    WITH OWNER = airflow_admin
         TEMPLATE = template0
         ENCODING = 'UTF8';
```

Replace `airflow_admin` only if the `public_data` Airflow connection uses a
different login. `template0` is PostgreSQL's pristine system template; using it
avoids copying local objects or settings from `template1`.

## 3. Apply the checked-in bootstrap manifest

Run from the staged repository root, against the project virtualenv:

```bash
export WAREHOUSE_URL='postgresql://airflow_admin:REDACTED@HOST:5432/public_data'

python -m scripts.apply_warehouse_manifest --dsn "$WAREHOUSE_URL"
```

One command rather than the `jq | psql -f` loop this section used to carry, and
the difference is not brevity. The loop applied the right files in the right
order and **reported nothing back**: afterwards the warehouse could not say
which steps it carried, so `DQ-SHARED-004` -- a BLOCK rule that compares the
manifest against the applied set -- had nothing to compare against. The applier
records each asset in `control.schema_migration_state` as it applies it
(DB-049).

It also changes what a failure leaves behind. No file under `sql/` opens a
transaction of its own, so a step that failed part way through left a
half-applied step and nothing that said so; the loop's `|| exit 1` stopped at
the right moment and could not undo it. The applier wraps each asset in its own
transaction together with the row that claims it, so a failure rolls that asset
back, leaves no row for it, keeps the rows for the assets before it, and names
the one that broke:

```text
migration-013 (sql/migrations/013_data_quality_evidence.sql) failed to apply: ...
```

Fix the cause and run the same command again. Re-running is safe -- every asset
is written to be re-runnable and the ledger row is an upsert -- so a resumed
bootstrap is the same command rather than a different one.

Ask a warehouse what it carries at any time, which is also what the
certification rule asks:

```bash
python -m scripts.apply_warehouse_manifest --dsn "$WAREHOUSE_URL" --check
```

It exits 0 when every manifest asset is recorded at the checked-in file's hash,
and otherwise lists each asset as `missing` -- a step that never ran here -- or
`drifted`, one that ran against a file that has since changed. The two are
reported apart because re-applying a drifted step and re-applying a missing one
are different decisions.

If the host cannot reach the database directly, run the same command from a
host or container that can. It needs the repository and the project's Python;
the PostgreSQL image carries neither, which is why this is not a `docker exec`.

FBI deployments predating migration 030 must apply the complete manifest
before using the product-scoped relationship writer. The migration preserves
existing evidence and widens its uniqueness key; replay captured published
FBI releases for every product afterwards to rebuild missing relationships
and repair geography classifications. Values and capture IDs stay intact.
See [FBI operations](../user-guides/FBI_UCR_PIPELINE_OPERATIONS.md#upgrading-the-agency-relationship-key).

If the API uses its restricted database role, apply
`sql/bootstrap/001_api_readonly.sql` afterward using the documented provisioning
environment. Do not grant the API write access as a bootstrap shortcut.

API-owned application storage (`app_api`: accounts, their credentials, saved
analysis configurations, evidence packets) comes from
`sql/bootstrap/002_app_api.sql`. Its grants are positional — they cover the
tables that exist when the file runs — so **re-running the whole file against
an already-deployed database is the migration** whenever a table is added to
it (as `app_api.evidence_packet` was under ADR-0004, and
`app_api.account_credential`, `sign_in_transaction` and
`account_deletion_log` were under ADR-0005). Every statement in it is
idempotent; nothing in it is warehouse content and no ETL process touches it.

ADR-0005's re-run does one thing the earlier ones did not: it **moves** each
account's token digest into `app_api.account_credential` and drops the column
it came from, in one transaction. The tokens in circulation are the same
tokens — the digest is copied, not regenerated — so nobody has to be told to
fetch a new one, and re-running the file again afterwards is a no-op.

### Restoring an `app_api` backup, and the deletion log

This is the one part of a restore that can undo a promise rather than just
lose data. ADR-0005 §5 commits to deletion propagating to backups within the
declared retention window, and a hard `DELETE` does nothing whatever to a
point-in-time snapshot taken before it: restoring inside the window brings
back a person who asked to be forgotten, along with everything they owned.

`app_api.account_deletion_log` is what closes that, and
`scripts/apply_deletion_log.py` operates it. **The export has to run before
the restore, not after** — a restored log is the log as it stood at the
restore point, which by definition excludes the deletions that need
re-applying. So the export belongs beside the backup schedule, writing
somewhere a restore does not overwrite:

```bash
python scripts/apply_deletion_log.py --dsn "$APP_API_DSN"   --export /var/backups/app_api/deletion-log.csv
```

After restoring, and **before the database serves traffic**:

```bash
python scripts/apply_deletion_log.py --dsn "$APP_API_DSN"   --apply /var/backups/app_api/deletion-log.csv
```

It is idempotent — an id already absent is the normal case — so running it
when unsure whether it has run is safe. It reports how many it deleted and
how many were already gone; a log of thousands reporting zero deletions is
how an operator learns they pointed it at the wrong database.

Finally, once entries are older than the declared window no retained backup
contains the account and the log entry is its last remaining trace, so it goes
too:

```bash
python scripts/apply_deletion_log.py --dsn "$APP_API_DSN"   --purge-expired "$BACKUP_RETENTION_DAYS"
```

`BACKUP_RETENTION_DAYS` is the number ADR-0005 §5 requires the deployment to
declare rather than leave to accident; the API reports it in an account export
and in a deletion response, and reports it absent rather than inventing one
where it is unset.

## 4. Restore the captures, then validate bootstrap before downloading data

### Restore

With the schema in place and before any ingestion, load the export from
section 2 back:

```bash
python -c "import psycopg2; \
from data_ingestion_toolbox.capture_export import restore_captures; \
connection = psycopg2.connect('<the public_data connection>'); \
print(restore_captures(connection, '<the export directory>')); \
connection.commit()"
```

The restore verifies every payload against its own checksum before it runs a
single statement, then inserts in foreign-key order: runs, requests, payloads,
captures. **The append-only triggers stay in place.** Every statement is an
`INSERT ... ON CONFLICT DO NOTHING`, which those triggers permit; a restore
that had to disable them would be a restore that could rewrite history, which
is the property being restored. If a step here tells you to disable a trigger,
it is not this procedure.

Confirm the triggers survived and the captures are back:

```sql
SELECT COUNT(*) AS captures FROM raw_capture.response_capture;
SELECT COUNT(*) AS payloads FROM raw_capture.payload_blob;

-- Both triggers must still be there. This is the invariant the restore is
-- for; a restored warehouse without them is not the warehouse ADR-0001
-- describes.
SELECT tgrelid::regclass AS relation, tgname
FROM pg_trigger
WHERE NOT tgisinternal
  AND tgrelid::regclass::text IN (
      'raw_capture.payload_blob', 'raw_capture.response_capture'
  )
ORDER BY 1, 2;
```

### Validate bootstrap before downloading data

```bash
docker exec -i "$POSTGRES_CONTAINER" \
    psql -X -U airflow_admin -d public_data -v ON_ERROR_STOP=1 <<'SQL'
SELECT PostGIS_Version();
SELECT to_regclass('raw_capture.response_capture') AS capture_table,
       to_regclass('control.ingestion_run') AS control_table,
       to_regclass('silver_ref.dim_geo_entity') AS geography_table,
       to_regclass('silver_ref.geography_resolution') AS resolution_table;
SQL
```

All four relation values must be non-null. Reapplying the complete manifest is
supported and should exit successfully.

## 5. Re-ingest in dependency order

Re-ingestion rebuilds silver and gold, and it **extends** the capture history
restored in section 4 rather than restarting it: a request whose fingerprint
and checksum match a restored capture shares that content identity, and one
whose checksum differs is a distinct source response recorded beside the older
one. That is the whole point of restoring first. Re-ingestion is not the path
back to what was captured before the reset -- nothing is, because providers do
not serve their past. It is the path forward from it.

Restart the Airflow scheduler and workers, verify `airflow dags list-import-errors`
is empty, then run:

```bash
airflow dags trigger silver_ref
```

`silver_ref` also publishes the newest vintage's Census tracts and ZIP Code
Tabulation Areas after its counties and places (`load_sub_county_geo`): about
85,000 tracts and 33,800 ZCTAs, from a 58 MB tract boundary file and the 67 MB
2020 ZCTA boundary file, with county-contains-tract and ZCTA-intersects-county
and -place relationships. A tract whose county is not loaded is refused into
`silver_ref.geography_resolution` (`parent_county_absent`), not loaded.

Wait for `silver_ref` to succeed before running observation DAGs. **Every
source DAG now refuses to start until it has**: the first task of every
ingestion DAGs calls
`data_ingestion_toolbox.silver_ref.geography_guard.require_shared_geography_loaded`,
which counts active rows in `silver_ref.dim_geo_current` and raises with the
counts it saw -- naming every grain it asked about, including the ones that
answered zero. The thresholds are `SHARED_GEOGRAPHY_MINIMUMS` in that module
and are deliberately not restated here; Census PEP adds a place-level minimum
of its own at its call site because it serves place estimates.

Three of those DAGs used to ask `to_regclass('silver_ref.dim_geo_entity')`
instead -- whether the table *exists*. The bootstrap manifest creates it,
empty, in its `reference` phase, so that guard passed on exactly the warehouse
this ordering rule protects: CDC, FBI and NASS rows resolved `unmapped`, the
release was still marked `published`, and the resolved-geography serving views
excluded all of it (DAG-020).

Validate the reference snapshot:

```sql
SELECT geo_type, count(*)
FROM silver_ref.dim_geo_current
WHERE is_active
GROUP BY geo_type
ORDER BY geo_type;

SELECT count(*) AS invalid_geometry_count
FROM silver_ref.dim_geo_geometry_version
WHERE NOT is_valid OR ST_IsEmpty(geom) OR ST_SRID(geom) <> 4326;
```

BLS now requests its own annual averages (`M13`, ADR-0007). A warehouse
built before migration `033` gets the new key from the `source-fix` phase.
The request options are part of each slice's fingerprint (ETL-113), so the
next `bls_ingest` run -- the monthly schedule or a plain trigger, no conf --
plans every history slice captured without them again and captures each
series' annual averages beside its months. Before ETL-113 a re-run fetched
only the rolling window and the 1990 history never gained its averages.

`acs_ingest` requests five levels per dataset and year: the nation, all
states, each county parent's counties, and -- for the newest year only, by
default (`AcsConfig.place_year_scope`, `"newest"`) -- each state's places. The place
slices are the large ones. One 5-year year is 52 place slices of 77 requests
each (3,844 curated variables in chunks of 50), about 4,000 requests, and
about 62 million facts for some 32,000 places against the counties' 6.2
million; the 1-year estimates add 50 smaller slices (their 649 places of
65,000 or more; Vermont and West Virginia have none and are never asked).
Expect the first place load to dominate the run and the silver transform and
`mv_acs_latest` refresh to grow roughly tenfold. Widen `place_year_scope`
(for example to `"2009-2024"`) only with that volume in mind. A place the shared reference does not carry
is recorded `unmapped` in `silver_ref.geography_resolution` with the year it
was requested under and left out of the facts; unlike a missing state or
county it does not stop the transform.

Trigger `eia_retail_gasoline_ingest` once with `EIA_API_KEY` set: on a
warehouse with no published read it loads EIA's PADDs and cities as provider
areas, then reads every week from 2015, and later runs read eight weeks back
([operations](../user-guides/EIA_RETAIL_GASOLINE_PIPELINE_OPERATIONS.md)).
`silver_ref` must have run first: a state resolves through the USPS code of
its reference version, and one the reference lacks is ledgered `unmapped`.

Trigger `dol_childcare_ingest` once (no key): it reads the Women's Bureau's
`NDCP2022.xlsx` (about 92 MB) and loads every study year 2008-2022 for every
county; later runs replay nothing until the workbook changes
([operations](../user-guides/DOL_CHILDCARE_PIPELINE_OPERATIONS.md)).


Trigger `bea_regional_ingest` once: every run reads every year of every
registered BEA table, five zips through the one-slot `bea_files` pool
([operations](../user-guides/BEA_REGIONAL_PIPELINE_OPERATIONS.md)).

Trigger `bls_qcew_ingest` (a plain run backfills every unanswered period
since ETL-110; `--conf '{"history": true}'` re-asks for all of them) to load every
registered QCEW period from 2014: about 1,300 slice requests through the
one-slot `bls_qcew_api` pool
([operations](../user-guides/BLS_QCEW_PIPELINE_OPERATIONS.md)).

Trigger `census_building_permits_ingest` (a plain run backfills every
unanswered period since ETL-110) to load every registered permits file from 2000 (places from 2007): two files
per month and six per year, about 750 requests through the one-slot
`census_bps_files` pool
([operations](../user-guides/CENSUS_BUILDING_PERMITS_PIPELINE_OPERATIONS.md)).

Trigger `irs_migration_ingest` once: every run reads every registered SOI
county inflow and outflow file, ten files through the one-slot
`irs_soi_files` pool
([operations](../user-guides/IRS_MIGRATION_PIPELINE_OPERATIONS.md)).

Trigger `census_cbp_ingest` once: every run reads every registered County
Business Patterns file, three a year from 2016, through the one-slot
`census_cbp_files` pool
([operations](../user-guides/CENSUS_CBP_PIPELINE_OPERATIONS.md)).

Trigger `census_lodes_ingest` once after the shared geography loads: it
captures the newest registered LODES year for every state, four files each,
through the one-slot `census_lodes_files` pool, then backfills every
registered year it has never had answered (2002 onward on a fresh
warehouse) through the resumable history loader, publishing when every
backfilled year is in. A state-year that fails is asked for again on the
next run; no manual history command is needed, though
`python -m data_ingestion_toolbox.census_lodes.history --years 2023-2002`
still works, as the
[operations guide](../user-guides/CENSUS_LODES_PIPELINE_OPERATIONS.md#loading-the-history)
describes.

Trigger `epa_aqs_ingest` once after the shared geography loads: it reads
every registered year's AirData annual monitor file through the one-slot
`epa_aqs_files` pool
([operations](../user-guides/EPA_AQS_PIPELINE_OPERATIONS.md)).

Trigger `noaa_normals_ingest` once after county boundaries load: it reads
the 1991-2020 normals archive through the one-slot `noaa_normals_files` pool
and places each station in the newest county boundary vintage loaded
([operations](../user-guides/NOAA_NORMALS_PIPELINE_OPERATIONS.md)).

Trigger `noaa_storm_events_ingest` once after county boundaries load: it
reads the NWS zone-county files and every yearly Storm Events details file
(77 files, about 350 MB compressed) through the one-slot
`noaa_storm_events_files` pool
([operations](../user-guides/NOAA_STORM_EVENTS_PIPELINE_OPERATIONS.md)).

Trigger `noaa_climdiv_ingest` once after county boundaries load: it reads
the six nClimDiv county files (about 41 MB each) through the one-slot
`noaa_climdiv_files` pool and writes every county month from 1895
([operations](../user-guides/NOAA_CLIMDIV_PIPELINE_OPERATIONS.md)).

Trigger `treasury_mts_ingest` once with `{"history": true}` after the nation
geography loads: it reads Monthly Treasury Statement Table 9 from March 2015
(about 4,600 rows, one page) through the one-slot `treasury_mts_pages` pool
([operations](../user-guides/TREASURY_MTS_PIPELINE_OPERATIONS.md)).

Trigger `usaspending_ingest` with `{"history": true}` after the state and
county geography loads, and again until it reports no request owed: each
run reads the current and prior fiscal years, then fiscal 2008 onward oldest
first, stopping at `max_requests` (1,500); about 3,200 requests in all
(about 1 GB with silver) through the one-slot `usaspending_api` pool
([operations](../user-guides/USASPENDING_PIPELINE_OPERATIONS.md)).

Trigger `fcc_bdc_ingest` once after the shared geography loads (it needs
`FCC_BDC_USERNAME` and `FCC_BDC_API_TOKEN`): it reads each registered
December vintage's national and per-state place summaries through the
one-slot `fcc_bdc_api` pool, about seven minutes a vintage at the API's 10
calls a minute
([operations](../user-guides/FCC_BDC_PIPELINE_OPERATIONS.md)).

Trigger `fema_nri_ingest` once after the shared geography loads: it reads
the National Risk Index county layer and every OpenFEMA declaration through
the one-slot `fema_files` pool
([operations](../user-guides/FEMA_NRI_PIPELINE_OPERATIONS.md)).

Trigger `elections_ingest` once after the shared geography loads: it reads
both congress-legislators files, the Wikidata governor query and the four
MEDSL results files, each whole, through the one-slot `elections_files` pool
([operations](../user-guides/ELECTIONS_PIPELINE_OPERATIONS.md)). Every run
re-reads every stream, so there is no history run.
`elections_lean_groups` rebuilds the lean groups (ADR-0014) by itself on its
daily run once the elections and the BEA, QCEW, SAIPE, BLS, FRED and ERS
sources have published; trigger it after they finish to have them at once.

Trigger `fhfa_hpi_ingest` once after the shared geography loads: it reads
FHFA's annual county workbook, every county and year in one file, through the
one-slot `fhfa_hpi_files` pool
([operations](../user-guides/FHFA_HPI_PIPELINE_OPERATIONS.md)).

Trigger `hud_fmr_il_ingest` once after the shared geography loads: it reads
every registered HUD User API read (it needs `HUD_USER_API_TOKEN`; the
income-limit read takes about an hour) through the one-slot
`hud_fmr_il_files` pool
([operations](../user-guides/HUD_FMR_IL_PIPELINE_OPERATIONS.md)).

Trigger `nces_ccd_ingest` once after the shared geography loads: it reads
each registered school year's CCD directory, membership, staff and lunch
files and EDGE
school geocodes through the one-slot `nces_ccd_files` pool
([operations](../user-guides/NCES_CCD_PIPELINE_OPERATIONS.md)).

Trigger `usda_ers_ingest` once after the shared geography loads: it reads
the registered RUCC, Typology and Food Environment Atlas files through the
one-slot `usda_ers_files` pool
([operations](../user-guides/USDA_ERS_PIPELINE_OPERATIONS.md)).

Then trigger the configured history in `acs_ingest`, `census_pep_ingest`,
`bls_ingest`, and `fred_ingest`, and trigger `cdc_ingest` and
`fbi_ucr_ingest` and `usda_nass_crop_ingest` after the shared geography
reference succeeds. Trigger `census_saipe_sahie_ingest`; since ETL-110 a plain run captures every
registered year not yet answered as well as the two newest, so the first run
loads the whole history (`--conf '{"history": true}'` re-asks for every year)
([operations](../user-guides/CENSUS_SAIPE_SAHIE_PIPELINE_OPERATIONS.md)). Unpause and
trigger `census_decennial_ingest` once: it has no schedule, and a plain run
captures every 2020 Census slice not yet answered
([operations](../user-guides/CENSUS_DECENNIAL_PIPELINE_OPERATIONS.md)). Unpause and
trigger `cms_ltc_ingest` once after the shared geography loads: a plain
run loads every CMS nursing home release the catalog lists, cost reports
first ([operations](../user-guides/CMS_LTC_PIPELINE_OPERATIONS.md)). Unpause and
trigger `nces_ipeds_ingest` once after the shared geography loads: a plain
run reads every registered IPEDS year from 2012
([operations](../user-guides/NCES_IPEDS_PIPELINE_OPERATIONS.md)). Unpause and
trigger `hhs_hospital_capacity_ingest` once after the shared geography loads:
it has no schedule, and a plain run reads the frozen HHS weekly hospital file
once ([operations](../user-guides/HHS_HOSPITAL_CAPACITY_PIPELINE_OPERATIONS.md)). Unpause and
trigger `cdc_covid_cases_ingest` once after the shared geography loads: it
has no schedule, and a plain run reads the frozen CDC case surveillance counts
once, about 2,900 requests
([operations](../user-guides/CDC_COVID_CASES_PIPELINE_OPERATIONS.md)). Unpause
`cdc_ilinet_ingest` after the shared geography loads: unpausing starts one
run at once, which reads every ILINet season FluView offers
([operations](../user-guides/CDC_ILINET_PIPELINE_OPERATIONS.md)). Unpause
`vehicle_registrations_ingest` after the shared geography loads: unpausing
starts one run at once, which reads every Report 28 calendar year WisDOT links
and every MV-1 year from 2015, about 15 requests
([operations](../user-guides/VEHICLE_REGISTRATIONS_PIPELINE_OPERATIONS.md)).
Unpause and trigger `religion_census_ingest` after the shared geography loads:
it has no schedule, and one run reads all 26 study files
([operations](../user-guides/RELIGION_CENSUS_PIPELINE_OPERATIONS.md)).
Unpause `cms_marketplace_ingest` after the shared geography loads: unpausing
starts one run at once, which reads all 19 HealthCare.gov plan files and 22
open enrollment files, about 1.0 GB, one at a time ([operations](../user-guides/CMS_MARKETPLACE_PIPELINE_OPERATIONS.md)).
Unpause `ahrq_meps_ic_ingest` the same way: its first run reads all 440 MEPS
employer premium files, about 43 MB ([operations](../user-guides/AHRQ_MEPS_IC_PIPELINE_OPERATIONS.md)).
Unpause `bls_atus_ingest` after `bls_ingest` has had its monthly run: its
first run reads both 20-year windows of the American Time Use Survey series
through api.bls.gov, two requests per 50 series, out of the BLS key's 500 a day
([operations](../user-guides/BLS_ATUS_PIPELINE_OPERATIONS.md)).
Unpause `nyfed_hhdc_ingest` after the shared geography loads: its first run reads the New York
Fed state workbook and the newest quarterly report, about 1.1 MB ([operations](../user-guides/NYFED_HHDC_PIPELINE_OPERATIONS.md)). Trigger
Unpause `cdc_injury_deaths_ingest` and trigger it: one run reads CDC's county,
state and national injury death datasets, about 52 MB of JSON in pages
([operations](../user-guides/CDC_INJURY_DEATHS_PIPELINE_OPERATIONS.md)). Trigger
`census_govfin_ingest` once after BEA loads: a plain run captures every
registered annual finance year, QTAX year and Census of Governments edition
not yet answered, so there is no history run
([operations](../user-guides/CENSUS_GOVFIN_PIPELINE_OPERATIONS.md)). A USDA NASS run whose logical date falls on the first of
the month sweeps the whole registered year range, so a bootstrap should be
triggered on that date, or with that logical date, to reproduce the reviewed
history in one run. The schedule reaches that date whatever day of the week
it is: `0 10 1 * 1-5` is weekdays *and* the first, because cron takes the
union when day-of-month and day-of-week are both restricted. It used to be
weekdays only, so a first that fell on a weekend produced no run and, with
`catchup=False`, was never backfilled (DAG-018). Check geography resolution rather than silently
accepting misses:

```sql
SELECT provider_source, provider_dataset, source_geo_type, status,
       reason_code, count(*)
FROM silver_ref.geography_resolution
GROUP BY provider_source, provider_dataset, source_geo_type, status, reason_code
ORDER BY provider_source, provider_dataset, source_geo_type, status;
```

Every source that resolves a provider geography writes this ledger, BLS
included. It used to be the exception: an unresolved BLS row was counted in one
log line and filtered out, and `silver_bls.fact_labor_statistics.geo_sk` is
`NOT NULL`, so the observation left no queryable trace and this query could not
see BLS at all. A miss now arrives here as an `unmapped` row naming the
geography, the program, and the capture that published it -- which is what
makes `DQ-BLS-004` answerable.

A BLS row here means one geography the reference does not carry, not a
reference that was never loaded: the BLS DAG asks
`silver_ref.geography_guard` before it ingests anything, as every source DAG
does (DAG-020), so a grossly unsynced reference stops the run rather than
filling this table.

Do not manually insert guessed geography rows. Correct an exact-code contract or
add an evidence-backed crosswalk, then replay the affected captured observations.

Derived calendar rollups (ADR-0007) need no separate step. `bls_ingest` and
`fbi_ucr_ingest` each end by replacing their source's
`derived_calendar_rollup` rows from the rows they just served, using only the
methods approved in `docs/semantics/time_aggregation_methods.json`, so a
re-ingested warehouse re-derives them, and a replay over the same served rows
writes the same rows. After changing an approval, re-run either DAG (or call
`data_ingestion_toolbox.semantics.rollups.refresh_calendar_rollups`) to apply
it; a withdrawn approval leaves no derived value behind.

## 6. Completion checks

- All ingestion and reference DAGs, including `cdc_ingest` and
  `fbi_ucr_ingest` and `usda_nass_crop_ingest`, parse from the same deployed
  revision.
- `silver_ref` succeeds before ACS/BLS history begins.
- Capture and control records exist for every provider run.
- Unmapped geography outcomes are reviewed and no observations disappear
  without a recorded resolution outcome.
- API catalog and observation smoke requests succeed, including
  `GET /api/cdc/observations?dataset=cdi&limit=1` and
  `GET /api/cdc/observations?dataset=places_county&limit=1`.
- Martin TileJSON/MVT smoke checks succeed if spatial serving is deployed.


## 7. Metric-identity changes require a forced full serving refresh

The ingestion DAGs refresh serving in changed-year chunks: a year whose silver
rows did not move is skipped. That is correct for value changes and wrong for
identity changes. When a change alters which metric code a row is published
under — the source's publisher view, its measure mapping, or the refresh
procedure's `metric_code` expression — the unchanged years keep the old code,
and the catalog then carries two identities for one measure with only part of
the history under each.

After such a change, re-serve the whole source once. Trigger the
`serving_full_reserve` DAG with the source in its conf:

```json
{"source_code": "BLS"}
```

It has no schedule — a full re-serve must never happen on one — and drives the
same chunked, checkpointed path the ingestion DAGs use, so it commits per
calendar year, logs per-chunk row counts, and an interrupted run resumes at the
year it stopped on rather than starting over. Known sources: `BLS`,
`CENSUS_ACS`, `FRED`.

Then let the catalog follow, which it now does on its own. The harvest skips
only when the publisher has published nothing newer **and** a digest of the
content it would write is unchanged, so a change to what a publisher *says* --
a metric's identity, display name, units, grains, lineage, or the set of keys
it emits -- is visible to it even though no fact was re-ingested. The next
`glossary_reconciliation` run picks it up with no operator action.

New codes are harvested `current`; codes the publisher no longer emits become
`stale` and then `retired` after `retirement_grace_harvests` harvests
(default 2). A harvest that finds nothing to write still counts against absent
keys, so retirement completes on scheduled runs alone. Codes are never
deleted, so an existing link to a retired code still resolves and reports its
retired state.

To reconcile immediately rather than waiting for the daily schedule, trigger
`glossary_reconciliation` with:

```json
{"force": true, "schemas": ["gold_bls"]}
```

`force` re-harvests even where nothing changed, and `schemas` keeps the repair
to one source instead of rewriting every catalog. Both default off, so a
scheduled run is never forced. A forced run is recorded in
`gold_glossary.publisher_harvest_state.last_harvest_forced`.

> Before migration `016_publisher_harvest_fingerprint.sql` the harvest compared
> only the publication time, which every publisher derives from its facts. An
> identity change moved nothing it could see: the harvest wrote nothing, logged
> success, and the catalog kept the old codes until an operator cleared
> `last_publication_time` by hand, once per retirement grace step. If you are
> operating a warehouse that predates that migration, that manual clear is the
> only path.

Pause the source's ingestion first. Re-serving a source while its ingest
writes silver starves both: measured on the development stack, one ACS year
managed about 1,500 rows per second against a live ingest instead of the 7,700
the same box sustained idle.

Measured durations, forced, on an idle box:

| Relation | Rows | Duration |
| --- | --- | --- |
| `gold_fred.rpt_fred_observations` | 52 thousand | 6 seconds |
| `gold_bls.rpt_bls_observations` | 5.8 million | 16m44s (12m31s report, 4m11s latest) |
| `gold_census.rpt_acs_observations` | 68.3 million | 4h36m tuned, 12h52m untuned (see below) |

Per-row cost is **not** comparable across sources, so do not extrapolate one
source's throughput onto another. The first published estimate for ACS was 2.5
hours, arrived at by extrapolating the BLS rate, and it was wrong by roughly
six times. ACS's reporting relation is twelve times larger than BLS's and
carries eight indexes that every chunk's delete and re-insert must maintain.

### Rebuilding the ACS serving table as a partitioned relation

`gold_census.rpt_acs_observations` is `PARTITION BY RANGE (observation_date)`,
one partition per vintage year. Every ACS row's `observation_date` is
`MAKE_DATE(estimate_year, 1, 1)` and the serving driver's chunk is exactly one
calendar year, so the year chunk and the partition are the same thing:
`refresh_rpt_acs_observations` truncates the year's partition and refills it,
instead of deleting from the whole heap and re-inserting. A truncate leaves no
dead tuples and no index entries to clean up, which is what the figures below
are about — and what operator rule 2, "vacuum manually; do not wait for
autovacuum", existed to work around.

**An existing warehouse does not convert itself.** `CREATE TABLE IF NOT
EXISTS` is a no-op against a table that already exists, so a warehouse built
before this change still holds a plain heap, and both the DDL and the refresh
procedure say so out loud:

```text
WARNING:  [ACS DDL] rpt_acs_observations is not partitioned; the year refresh
          will delete rather than truncate. Rebuild it per
          BETA_RESET_REINGESTION.md section 7.
```

That warehouse is still **correct**; it is only still slow. The refresh falls
back to the delete path, and the chunk log reports `cleared_partitions=0` so a
reader watching a re-serve can tell which path a chunk took.

**The rebuild is a drop and a re-serve.** There is no in-place conversion: a
partitioned table cannot be made from a heap by `ALTER`, and the beta contract
makes rebuild the cutover. Budget the full re-serve window below — this is the
same work as a forced full re-serve, plus the drop.

1. **Pause `acs_ingest`.** Re-serving against a live ingest starves both; the
   measurement above is 1,500 rows/s contended against 7,700 idle.

2. **Record the "before" figures**, so the change has a baseline that is this
   warehouse's rather than this document's:

   ```sql
   SELECT c.relname,
          pg_size_pretty(pg_table_size(c.oid))   AS heap,
          pg_size_pretty(pg_indexes_size(c.oid)) AS indexes,
          c.reltuples::BIGINT                    AS rows
   FROM pg_class c
   JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = 'gold_census'
     AND c.relname IN ('rpt_acs_observations', 'mv_acs_latest');
   ```

3. **Drop the relation.** `mv_acs_latest` is declared `LIKE
   rpt_acs_observations`, so it is rebuilt from the new definition too and has
   to go with it. Nothing else depends on either: both are serving relations
   the API reads and the refresh writes.

   ```sql
   DROP TABLE IF EXISTS gold_census.mv_acs_latest;
   DROP TABLE IF EXISTS gold_census.rpt_acs_observations;
   ```

   Neither holds anything a re-serve cannot rebuild. Silver is the source of
   truth and is untouched; if that is not true of your warehouse, stop here.

4. **Apply the DDL.** Either trigger `acs_ingest` (its `ensure_*` task applies
   the phase file) or run the bootstrap manifest:

   ```bash
   python scripts/apply_warehouse_manifest.py --dsn "$WAREHOUSE_DSN"
   ```

   Then confirm the shape before spending hours filling it:

   ```sql
   SELECT c.relkind, pg_get_partkeydef(c.oid),
          (SELECT count(*) FROM pg_inherits WHERE inhparent = c.oid) AS partitions
   FROM pg_class c WHERE c.oid = 'gold_census.rpt_acs_observations'::regclass;
   -- expect: p | RANGE (observation_date) | 37
   ```

5. **Forced full re-serve.** Trigger `serving_full_reserve` with
   `{"source_code": "CENSUS_ACS"}`. It commits per calendar year and resumes at
   the year it stopped on, so an interrupted rebuild is not a restart.

6. **Record the "after" figures** with the same query, and the run's duration
   from the chunk log. Add both to the table below.

7. **Unpause `acs_ingest`.**

**What to watch during the run.** Each chunk logs `cleared_partitions=1`; a
`0` means that chunk deleted rather than truncated and the rebuild did not
take, and `-1` means the whole relation was truncated, which is what a `NULL,
NULL` range does. The refresh also raises a `WARNING` when the relation is not
partitioned at all, and the chunk driver logs that at warning level so it does
not scroll past as another status line in a twenty-chunk run.

That marker reaches the Airflow log only from the change that added
`_forward_procedure_notices` (DB-058). Before it, every `RAISE NOTICE` these
procedures emit went into psycopg2's `connection.notices` -- a list nothing
read -- so this instruction was written, a real re-serve was run, and the log
contained zero occurrences of the thing it told the operator to look for. On a
run started from an older revision, read the row counts from the
`[ACS SERVING REFRESH] chunk=N/20 status=COMPLETE report_rows=` lines the
driver logs itself, and confirm the shape from `pg_class.relkind` instead.

**One behaviour changes.** Truncating takes `ACCESS EXCLUSIVE` on the
partition where the delete took `ROW EXCLUSIVE`, so a reader of *that year*
waits for the chunk rather than seeing the pre-chunk rows. Other years are
unaffected. A re-serve is a maintenance window in either shape, but a query
that used to return stale rows now blocks instead.

**The declared range is 2000–2035**, fixed rather than derived from
`CURRENT_DATE` so the checked-in schema snapshot does not change when the year
rolls over. `test_the_declared_partition_range_still_has_room` fails while
there are years left to add, not on the first year there are none. A row
outside the range lands in `rpt_acs_observations_unranged`, the default
partition, which the repository's `2099` fixture rows use and nothing the
pipeline produces reaches.

### What the first rebuild measured

Run on the internal stack, 2026-09-18 23:08 to 2026-09-19 03:37. It succeeded,
and it reproduced the row count exactly: **68,302,467 rows before, 68,302,467
after**.

**Size, which is unambiguous:**

| Relation | Before | After |
| --- | --- | --- |
| `rpt_acs_observations` | 45 GB heap + 48 GB indexes = **94 GB** | 32 GB + 26 GB = **58 GB** |
| `mv_acs_latest` | 30 GB + 7,077 MB = **37 GB** | 4,470 MB + 2,555 MB = **7 GB** |
| **Serving total** | **131 GB** | **65 GB** |
| Index / heap ratio | 1.07 | 0.81 |

Half the footprint, and the index/heap ratio back under 1. Most of that is
bloat a rebuild removes and any `VACUUM FULL` would also have removed. What
the partitioning adds is that it does not come back: `n_dead_tup` across all
37 partitions is **0** after the run, and a year chunk truncates rather than
deleting, so it creates none.

**Time, which is not unambiguous, and the honest reading is mixed.**

The whole run took 15,946 seconds of chunk work against the 46,305 this
section recorded — 2.90x. **Almost none of that is the partitioning.** The
biggest gains are on 2009-2012, the years the previous run served with 16 GB
of `shared_buffers`; this run had 48 GB, because the tuning had been silently
lost (see `RUNNING_THE_INTERNAL_STACK.md`). On the eleven years where both
runs had 48 GB, this one is **1.18x** — and 2019, 2023 and 2024 were *slower*.

That comparison is not clean either. This run filled empty partitions, so
early chunks had no delete to do, while later chunks paid a rising index cost
as the relation grew under them. The previous run had a full table throughout.

**So the run was repeated for one year in steady state**, truncating and
refilling a partition that already held its 4,445,034 rows -- which is what a
scheduled re-serve actually does:

| 2024, one year | This section's previous run | Steady state, partitioned |
| --- | --- | --- |
| `refresh_rpt_acs_observations` | (not broken out) | **484s**, `cleared_partitions=1` |
| `refresh_mv_acs_latest` | (not broken out) | **1,294s** |
| Chunk total | **1,151s** | **~1,778s** |

**The report refresh is fast and the latest-value refresh is the problem.**
Truncating and refilling a year's partition takes eight minutes. Recomputing
`mv_acs_latest` for the same year takes twenty-two, and it did not before.

The cause is in the plan: `refresh_mv_acs_latest` asks, per affected key, for
the newest row *across all history* --

```sql
SELECT d.* FROM gold_census.rpt_acs_observations d
WHERE d.geo_id = k.geo_id AND d.variable_code = k.variable_code
  AND d.metric_code = k.metric_code
ORDER BY d.observation_date DESC, ... LIMIT 1
```

-- and that is the one question time-partitioning is worst at. The answer can
be in any partition, so there is no global index to satisfy it. Measured:

```text
Limit
  Buffers: shared hit=126
  ->  Merge Append
        ->  Index Scan ... rpt_acs_observations_2000
        ->  Index Scan ... rpt_acs_observations_2001
        ... 37 partitions, one index probe each
```

**126 buffer hits to find one key's latest row**, where an unpartitioned table
needs a single index scan. Multiplied by 4.4 million affected keys, that is
the twenty-two minutes.

### And then the lookup was narrowed

That was fixed rather than lived with (DB-060). Two facts make a cheap answer
exact: one partition is one vintage year, and within a partition the natural
key is unique -- `observation_date` and `vintage_year` are fixed inside a year,
and `dataset_code` is carried in `metric_code`. So the newest partition holding
a key holds *exactly one* row for it, and that row is the latest. Nothing needs
ranking across partitions; the search only has to stop.

`refresh_mv_acs_latest` now walks partitions newest-first, deleting resolved
keys as it goes and exiting when none remain, so a full re-serve resolves
almost every key in the first partition it looks at. The default partition is
visited at both ends rather than skipped: it takes rows outside the declared
range, which are therefore either newer than every year or older than all of
them.

| 2024, one year, steady state | Before partitioning | Partitioned | Partitioned, narrowed |
| --- | --- | --- | --- |
| `refresh_rpt_acs_observations` | -- | 484s | 484s |
| `refresh_mv_acs_latest` | -- | 1,294s | **410s** |
| Chunk total | 1,151s | ~1,778s | **~894s** |

**So the trade is gone.** A year chunk is now faster than it was before the
table was partitioned, on half the disk, with no vacuum debt. Verified on the
real relation rather than a fixture: 4,646,720 latest rows, keys unique,
vintages spanning 2005-2024 -- so a key whose newest data is 2011 still reads
2011 -- and **zero** rows for which a newer observation exists.

**What to watch for.** The gain depends on keys being found early. A warehouse
whose keys are spread thinly across many old vintages walks more partitions
before the pending set empties. The chunk log reports what it resolved, and
`test_the_refresh_finds_the_newest_vintage_not_the_newest_partition` is the
guard that stopping early never means stopping short.

### ACS throughput is bound by `shared_buffers`, not by CPU

The single biggest factor is whether the relation fits in the buffer cache.
`gold_census.rpt_acs_observations` is 37 GB of heap and 25 GB of indexes, 66 GB
in total. Measured on one host across a `shared_buffers` change, with nothing
else altered:

| `shared_buffers` | Heap cache hit | Throughput |
| --- | --- | --- |
| 160 MB (stock) | not measured | ~360 rows/s |
| 16 GB | 59.8% | 473 to 557 rows/s |
| 48 GB, cold cache | ~80% | 1,364 rows/s |
| 48 GB, warm cache | ~86% | 3,100 to 4,000 rows/s |

At 16 GB the re-serve read roughly 1.2 TB off disk. At 48 GB a year's working
set largely stays resident and the same work runs six to eight times faster.
`infra/docker/docker-compose.yml` parameterises these settings; set them for
the host in `infra/docker/.env` (see `.env.example`). The compose defaults are
deliberately sized for a development laptop, so a warehouse host that does not
override them gets the slow path.

Beware one trap: a `command:` block in compose overrides anything set with
`ALTER SYSTEM`, so tuning applied by hand at the server is silently discarded
on the next recreate. Verify with `SHOW shared_buffers` against the running
container rather than trusting the setting you applied.

Measured per year, forced, one host, `acs_ingest` paused throughout. Years 2005
to 2012 ran at 16 GB of `shared_buffers`; 2013 onward at 48 GB, with 2013
starting on a cold cache immediately after the restart that applied it:

| Year | Rows | Duration | Throughput | `shared_buffers` |
| --- | --- | --- | --- | --- |
| 2005 | 686k | 1007s | 681/s | 16 GB (contended) |
| 2006 | 714k | 592s | 1,206/s | 16 GB |
| 2007 | 710k | 473s | 1,501/s | 16 GB |
| 2008 | 761k | 618s | 1,231/s | 16 GB |
| 2009 | 2.88M | 7996s | 360/s | 16 GB |
| 2010 | 3.66M | 4220s | 868/s | 16 GB (warm) |
| 2011 | 3.69M | 7808s | 473/s | 16 GB |
| 2012 | 3.91M | 7027s | 557/s | 16 GB |
| 2013 | 4.15M | 3039s | 1,364/s | 48 GB (cold) |
| 2014 | 4.16M | 1229s | 3,383/s | 48 GB |
| 2015 | 4.22M | 1061s | 3,980/s | 48 GB |
| 2016 | 4.34M | 1400s | 3,103/s | 48 GB |
| 2017 | 4.39M | 1212s | 3,618/s | 48 GB |
| 2018 | 4.39M | 1237s | 3,549/s | 48 GB |
| 2019 | 4.40M | 1104s | 3,986/s | 48 GB |
| 2020 | 3.54M | 1124s | 3,145/s | 48 GB |
| 2021 | 4.37M | 1581s | 2,767/s | 48 GB |
| 2022 | 4.44M | 1236s | 3,589/s | 48 GB |
| 2023 | 4.45M | 1190s | 3,736/s | 48 GB |
| 2024 | 4.45M | 1151s | 3,862/s | 48 GB |

Totals: 46,305 seconds of chunk work for all twenty years, of which the twelve
tuned years took 16,564s (4h36m). A tuned run of all twenty from cold would be
roughly five to six hours. Note that the small early years are **not** cheap per
row — 2005 to 2008 are under 800 thousand rows each, and 2009 alone took longer
than the entire tuned half of the run.

Do not read a single year's number as a rate you can multiply. Between the
worst measurement here (360/s) and the best (3,986/s) there is an eleven-fold
spread, all on the same box and the same data, driven by cache state and memory
configuration. Three separate estimates made from partial measurements during
this run were wrong; measure the first two or three years of an actual run
before committing to a window.

The one-shot procedure call
(`CALL gold_<source>.refresh_dashboard_serving_layer_<source>(NULL, NULL, TRUE)`)
still exists and is fine for a small relation, but it runs as a single
transaction under a 60-minute statement timeout, so it cannot finish ACS at
all and loses the whole run on any failure. Prefer the DAG.

### Worked example: the geography-grain vocabulary (DB-028)

The class of change where a publisher's *published* grains change without
any fact moving. `018_geo_grain_vocabulary.sql` defines the vocabulary
function and replaces the CDC and USDA NASS publisher views; the ACS and PEP
publishers are re-applied from their source DDL by `ensure_*_gold_schema`.
Nothing is re-served. Order:

1. Apply `sql/migrations/018_geo_grain_vocabulary.sql`, then the ACS and
   PEP gold DDL (their DAGs' `ensure_*` tasks do this from the mounted tree;
   applying explicitly costs nothing and is idempotent).
2. Trigger `glossary_reconciliation` with
   `{"force": true, "schemas": ["gold_census", "gold_cdc", "gold_nass", "gold_pep"]}`.
   The published keys do not change, so nothing retires; the harvest
   rewrites each code's `valid_geo_grains`.
3. Restart the API container: the dispatch registry's grain expressions are
   imported at startup.
4. Verify with the DB-028 sweep, or directly: every grain in a current
   code's `valid_geo_grains` answers `geo_level=<grain>` with at least one
   row whose `geo_level` is that grain.

### Worked example: the ACS metric-code re-serve (ARC-005)

This is the class of change section 7 describes, run end to end on the
development stack, and it is the reference for the next identity change.

**What changed.** `gold_census.metric_publisher` has always published ACS
catalog codes as `CENSUS_ACS:<dataset>:<variable>`, because the glossary
composes every catalog code as `source_code || ':' || source_object_key`.
The refresh procedure `gold_census.refresh_rpt_acs_observations` composed the
served code as `'ACS:' || dataset || ':' || variable`. Every one of the 4,447
`current` ACS catalog codes therefore resolved to zero serving rows, and the
only bridge was a prefix rewrite in the API's dispatch registry. The fix
changed the one producer -- the refresh procedure now composes
`'CENSUS_ACS:' || ...` -- and removed the registry rewrite. No silver row
moved, so a scheduled `acs_ingest` run would have re-served nothing and left
every year under the old spelling. This is exactly the case the DAG exists for.

**Which stored codes broke, and why none did.** Saved analysis configurations
(`app_api.saved_analysis_configuration`) are validated against
`gold_glossary.dim_metric` on write and on read, and that relation has only
ever held `CENSUS_ACS:` codes, so a document holding an `ACS:` code was
refused at write time and cannot exist. The remaining holders of the old
spelling were repository constants and fixtures (`apps/web/lib/productTemplates.ts`,
the two `tests/sql/*_seed.sql` seeds, and frontend fixtures), all changed in
the same commit, and per-browser `localStorage` saved views, which already
degrade to "metric unavailable" when a code stops resolving.

**Order of operations, as run.**

1. Pause `acs_ingest`. An ingest run was in flight, so the pause prevented the
   *next* run rather than interrupting this one; the re-serve waited for the
   in-flight run to reach a terminal state.
2. Apply the changed gold DDL to the warehouse. `acs_ingest`'s own
   `ensure_gold_census_schema` task does this from the mounted working tree,
   and `ensure_acs_gold_schema()` is idempotent, so applying it explicitly
   before the re-serve costs nothing and removes a dependency on which branch
   the scheduler saw when that task last ran.
3. Trigger `serving_full_reserve` with `{"source_code": "CENSUS_ACS"}` and
   wait. It commits per year and resumes at the interrupted year.
4. Trigger `glossary_reconciliation` with
   `{"force": true, "schemas": ["gold_census"]}`. Under this decision the
   catalog's published codes did not change, so nothing retires; the forced
   harvest is confirmation that the publisher still emits the same 4,447 keys
   and that the harvest state records the run.
5. Restart the API container. It imports the dispatch registry at startup, and
   a process still holding the `ACS:` rewrite answers the new rows with
   nothing.
6. Verify, then unpause `acs_ingest`.

**Verification.** Both surfaces spell one identity when these hold on the
warehouse:

```sql
-- every current ACS catalog code has serving rows
SELECT COUNT(*) FILTER (WHERE EXISTS (
           SELECT 1 FROM gold_census.mv_acs_latest m
           WHERE m.metric_code = c.metric_code)) AS resolvable,
       COUNT(*) AS current_codes
FROM gold_glossary.dim_metric_catalog c
WHERE c.source_code = 'CENSUS_ACS' AND c.freshness_state = 'current';

-- and nothing survives under the abandoned spelling
SELECT COUNT(*) FROM gold_census.rpt_acs_observations WHERE metric_code LIKE 'ACS:%';
SELECT COUNT(*) FROM gold_census.mv_acs_latest          WHERE metric_code LIKE 'ACS:%';
```

The repository guard for the same contract is `ARC-005` (static), with
`DB-025`, `DB-026`, and `API-067` in
`tests/integration/api/test_catalog_serving_agreement.py`, which publishes one
ACS metric through the real refresh and the real harvest and then requires the
catalog's own code to answer from `/api/v1/observations`.

**What it cost, and what made it slow.** Run 2026-09-12 on the development
stack at 48 GB `shared_buffers`: 42,444 s wall clock (11h47m) for all twenty
years, against the 4h36m measured above for the tuned half of the previous
run. Verification afterwards: 4447/4447 current catalog codes resolvable, 0/0
rows under the old spelling, row counts unchanged.

| Year | Duration | Note |
| --- | --- | --- |
| 2005–2008 | 571 / 279 / 225 / 262 s | |
| 2009–2013 | 1385 / 1211 / 1287 / 1501 / 1670 s | |
| 2014 | 2241 s | bloat building |
| 2015 | 3610 s | |
| 2016 | 7202 s, **failed** on the chunk driver's two-hour statement timeout; 1718 s on the retry | after the vacuum below |
| 2017–2024 | 1458 / 1464 / 1526 / 1404 / 1619 / 1859 / 1931 / 1807 s | |

The slowdown was not the re-serve. A catalog count query from another
session had been open for nine hours, and its snapshot stopped vacuum from
reclaiming the rows each year's delete leaves behind. By 2015
`gold_census.mv_acs_latest` held 54.7 million dead rows against 8.9 million
live, and its heap had grown to about 31 GB, so every later year's per-key
lookups and deletes crawled through garbage. The fix was to end that session
and run a manual vacuum, which cleared the bloat in 48 minutes:

```sql
VACUUM (ANALYZE, PARALLEL 0) gold_census.mv_acs_latest;
VACUUM (ANALYZE, PARALLEL 0) gold_census.rpt_acs_observations;
```

`PARALLEL 0` **was** not optional on this stack, and that is no longer true.
The compose file set no `shm_size`, so the container had Docker's default
64 MB `/dev/shm`, and a parallel index vacuum at the configured 8 GB
`maintenance_work_mem` failed at once with "could not resize shared memory
segment ... No space left on device". The re-serve itself never hit that
error. `docker-compose.yml` now sets `shm_size` (`ANALYTICS_PG_SHM_SIZE`,
1 GB by default, DB-048), so a parallel vacuum has the space the configured
parallel workers were always asking for. `PARALLEL 0` is still the safe thing
to type on a stack you have not checked; `SHOW shm_size` is not a thing, so
confirm it from the host with `docker inspect` or by simply trying one.

### What changed since that run

Two things, and neither removes the rules below -- they lower how often you
have to reach for them:

- **The serving tables set their own autovacuum thresholds.** Every `rpt_*`
  and `mv_*` table in the ACS, BLS and FRED gold DDL now carries
  `autovacuum_vacuum_scale_factor = 0.02`, `autovacuum_analyze_scale_factor =
  0.01` and `autovacuum_vacuum_cost_limit = 2000`. At PostgreSQL's 20%
  default, a table this size reaches its threshold only after millions of dead
  tuples -- which is how 54.7 million accumulated above. `ensure_*` re-applies
  the DDL, so an existing warehouse picks the settings up on its next run with
  no migration. The PEP gold relations are views and have no storage
  parameters to set.
- **The chunk driver analyses after each chunk commits.** The refresh is
  delete-then-reinsert per year, which leaves the planner describing rows that
  are gone; by the second chunk of a twenty-year re-serve every plan was built
  from stale statistics. `ANALYZE` runs on its own connection after the
  chunk's checkpoint is durable, and a failure there is logged and ignored:
  the chunk is complete and correct, and stale statistics are a slower plan
  rather than a wrong answer.

Manual `VACUUM` remains available and is still the right tool for the case in
rule 1 below -- a long-open snapshot blocks autovacuum exactly as it blocks a
manual one, and ending the session is what fixes that. It is no longer the
first resort for ordinary re-serve churn.

Three operator rules follow:

1. Before a long re-serve, look for old snapshots
   (`SELECT pid, now() - query_start FROM pg_stat_activity WHERE state <> 'idle'`)
   and end anything that will outlive a year. One nine-hour reader cost more
   than six hours here. **This one is unchanged by the settings above**:
   nothing can reclaim a row an open snapshot may still need to see.
2. If per-year time is climbing rather than flat, check `n_dead_tup` on the
   two serving relations in `pg_stat_user_tables`. With the thresholds above,
   a climbing `n_dead_tup` now means autovacuum is being held off -- look for
   rule 1's snapshot before vacuuming by hand.
3. Confirm the ingest pause actually held. On this run `acs_ingest` was
   unpaused through the UI before the re-serve started; it was harmless only
   because the schedule is monthly.
4. After a geography reference load (boundaries, delineations, crosswalks),
   vacuum the relationship bridge by hand:

   ```sql
   VACUUM (ANALYZE) silver_ref.bridge_geo_relationship_version;
   ```

   Autovacuum did not keep its visibility map current after the 2026 loads,
   so the index-only reads behind `/related`, cross-level compare and the
   metro lists fetched heap pages for every row. On OFFICE_LAB (2026-11-01)
   this vacuum alone took Texas's metro list from 1,397 ms to 664 ms and
   Dane County's `/related` from 450–650 ms to about 216 ms.

## 8. Backups of the internal stack

The internal stack's warehouse lives on a two-drive stripe (H: on OFFICE_LAB,
Docker's data disk) with no redundancy: one drive failing loses the volume.
Two copies are kept on drives outside it (E:, F: or G:).

**Raw captures, nightly.** `raw_capture_export` (DAG-019) writes every
capture to `CAPTURE_EXPORT_ROOT`. Set `BACKUP_HOST_DIR` in
`infra/docker/stack.env` to a directory on another drive (it is mounted into
Airflow at `/opt/backups`) and `CAPTURE_EXPORT_ROOT=/opt/backups/captures`,
then recreate the Airflow containers with `make deploy-up`. Unset, the export
refuses rather than writing into the volume it protects.

**The warehouse, weekly.** `scripts/backup_warehouse.py` (ENV-025):

```powershell
# One dump now (directory format, parallel, zstd), then keep the newest two.
python scripts/backup_warehouse.py dump --target E:/population_backups/warehouse --jobs 6
python scripts/backup_warehouse.py prune --target E:/population_backups/warehouse --keep 2
# Schedule both, Sundays 03:00, skipping while a load or refresh is running.
powershell -ExecutionPolicy Bypass -File scripts\register_backup_task.ps1 -Target E:\population_backups\warehouse
```

`pg_dump` runs in a throwaway container of the warehouse's own image on the
stack's network, so nothing is installed on the host and the client always
matches the server. A dump is written as `warehouse-<UTC>.partial` and renamed
only when `pg_dump` succeeds; `manifest.json` beside it records the database
size, the dump size, the duration and exact row counts of every table under
2 GiB. Set `APP_API_DSN` and the account deletion log is exported into the
dump directory too (ADR-0005 s5; see "Restoring an `app_api` backup" above).
As the warehouse grows past what one drive holds twice, point alternate weeks
at different drives rather than lowering `--keep` to one.

**The restore drill.** A backup is only known to work once it has been
restored:

```powershell
python scripts/backup_warehouse.py restore-drill --target E:/population_backups/warehouse --jobs 6
```

It restores the newest complete dump into `population_etl_restore_drill` on
the same server (it needs free space about the size of the database), applies
the deletion log when `APP_API_DRILL_DSN` names that database, compares row
counts with the manifest, writes `restore-drill.json` beside the dump and
drops the scratch database. Any count that differs fails the drill. A real
restore is the same `pg_restore` into the production database name, followed
by `apply_deletion_log.py --apply` before the API serves traffic.

The first dump and restore drill are recorded in the warehouse backups
plan (`docs/plans/needs_review/WAREHOUSE_BACKUPS_PLAN.md`).

## 9. Backfilling ACS and census history

The scheduled `acs_ingest` run keeps the newest years current. History --
every ACS place and tract year, the metro grain, and the 2000 and 1990
censuses -- is loaded by operator backfill runs, one year and one grain per
run (`acs-place-and-tract-history`, W-10).

### Order

1. `silver_ref` first: every decade's place and tract identities (1990, 2000,
   2010s, 2020s), the CBSA delineation and the tract decade crosswalk. A
   backfill run refuses (`require_shared_geography`) without them, and a
   transform refuses a year whose geographies the reference lacks.
2. Tracts, newest year first, then places newest first, then metro, then the
   census years (`--grain area`, `place`, `tract` for 2000; the 1990 loader
   below). Newest first, so a stop at any point leaves a contiguous recent
   history.
3. After the last load, the weekly data-quality run
   (`warehouse_data_quality` with conf `{"cadence": "weekly"}`) must pass its
   data rules before the history is called published.

### Commands

On the internal stack, from the checkout, with the stack up:

```bash
# One grain over a range of years, newest first, one acs_ingest run per year.
python scripts/run_acs_backfill.py --grain tract --years 2024-2010     --log /h/backfill-logs/backfill-tract.jsonl
python scripts/run_acs_backfill.py --grain place --years 2024-2005     --log /h/backfill-logs/backfill-place.jsonl
python scripts/run_acs_backfill.py --grain area --years 2000

# The 1990 census (STF1A and STF3A dBase files): capture, replay,
# transform, gold dimensions, serve. Resumes by state.
docker exec docker-airflow-scheduler-1     python -m data_ingestion_toolbox.census_acs.load_1990

# A 1990 table added to the crosswalk after the first load (vehicles
# available, B25044/B25046): reads only its segment, in states lacking it.
docker exec docker-airflow-scheduler-1     python -m data_ingestion_toolbox.census_acs.load_1990 --datasets dec1990stf3 --tables B25044,B25046

# The 1980 census's vehicles available (STF 3A, one zip per state; states
# and counties). Apply migration 044 first. Resumes by state; a county the
# geography reference lacks is left out and named in the output.
docker exec docker-airflow-scheduler-1     python -m data_ingestion_toolbox.census_acs.load_1980

# FBI Return A master files: every agency's monthly offenses, one national
# file a year. Apply the current FBI schema and review agency_codes.csv
# before reset, preserving any local collision overrides. The first load
# seeds owners. Review the v4 pair rule in the FBI operations guide before
# replay. The load records dropped lines with both hashes and coverage.
# Raw exports omit those decisions. Preserve earlier decisions separately
# if needed across a reset. Unresolved conflicts roll back the year.
docker exec docker-airflow-scheduler-1     python -m data_ingestion_toolbox.fbi_ucr.return_a.load --years 2025-2015
# After a contract change, reuse ledger-linked captures without downloading.
# Restoring raw captures alone does not restore the standing year ledger.
docker exec docker-airflow-scheduler-1     python -m data_ingestion_toolbox.fbi_ucr.return_a.load --years 2025-2015 --from-stored

# LEHD LODES history: every state, 2002 onwards. Optional: the DAG's
# scheduled run backfills unanswered years on its own. Resumes by
# state-year; publishes once every year is in; exit 1 means rerun.
docker exec docker-airflow-scheduler-1     python -m data_ingestion_toolbox.census_lodes.history --years 2023-2002
```

Run a long driver detached so it survives the terminal. On Windows,
`nohup` or `setsid` from a tool shell does not survive; start Git Bash with
`Start-Process -WindowStyle Hidden "C:\Program Files\Git\bin\bash.exe"
-ArgumentList '-c "<script> >> /h/backfill-logs/driver.log 2>&1"'`.

Each run is `acs_ingest` with conf `{"acs_backfill": {"year": Y,
"geo_level": G}}`. The driver writes one JSON line per year (state, hours,
database bytes before and after) and stops at the first run that does not
succeed. It waits on a run of the same year and grain already queued or
running rather than starting a second.

### Expected duration and size (internal stack, measured)

| Grain | Years | Hours per year | GiB per year |
| --- | --- | --- | --- |
| place, full curated list | 2023 (first, before the latest-row skip) | 17.8 | 145 |
| place, full curated list | 2018-2021 | 4.5-5.5 | 87-111 |
| place, full curated list | 2010-2017 | 2.6-3.0 | 46-58 |
| place | 2009 | 2.0 | 26 |
| place, 1-year only | 2005-2008 | 1.1 | 2 |
| tract, 18 of 22 tables published | 2009 | 1.8 | 31 |
| tract, 22 tables | 2024 (first wide year) | see the backfill plan | about 66 projected |
| Census 2000 place / area | 2000 | 3.7 / 0.9 | 2 / 3 |

These were measured on the single-session path. From #173 a year's
transform slices run on `ACS_TRANSFORM_WORKERS` threads and a tract or place
step is published a state per session (`ACS_SERVING_WORKERS`); the backfill
plan records per-step times on that path.

Measured on the parallel path (8 transform workers, 8 serving sessions,
`census_api` pool 6), 2026-10-31 to 11-01. Two drivers ran side by side and
their runs alternated (`max_active_runs=1`), so each year's hours include
the time it waited queued behind the other grain, and its GiB includes what
the other grain's run added in the same window:

| Grain | Years | Hours per year, driver clock | Hours per year, own run | GiB per year |
| --- | --- | --- | --- | --- |
| tract, 22 tables | 2024 (before the publish fixes) | 6.0 | about 6 | 52 |
| tract, 22 tables | 2010-2023 | 1.0-2.2 | 0.5-1.1 | 33-75 |
| metro | 2024 | 2.6 | about 1.3 | 55 |
| metro | 2015-2023 | 1.0-1.6 | 0.4-0.6 | 32-62 |

A 2020s tract year's own run splits roughly into ingest 25-30 min,
transform 15 min, elements 4 min and publish 12 min; the 2010s years, with
fewer tables published, take 30-40 min. The two drivers loaded tract
2017-2010 and metro 2024-2015 in about 18 hours of wall time.

FBI Return A master files load all 26,000 agencies a year in about 1.5 min
a year (2025-2015 in 18 min), then about 160 s to rebuild
`gold_fbi.county_agency_rate_month` for every published product (measured
before the same refresh also stored `gold_fbi.county_rollup_month`, which
adds a comparable pass; not yet measured).

### Guards that stop a run, and what each means

- **Disk.** A run refuses when its projected bytes would leave less than
  `backfill_reserve_fraction` (20%) of the warehouse disk free.
- **Shared geography.** `require_shared_geography` fails before any request
  when `silver_ref` has not loaded.
- **Zero rows served.** A chunk that serves no report rows while silver
  holds publishable rows for its year fails instead of being checkpointed:
  usually the year's gold table and variable rows were never built
  (`refresh_acs_elements`).
- **Manifest ledger.** After pulling DDL changes, record them with
  `python -m scripts.apply_warehouse_manifest --only-flagged`. Never re-apply
  the whole manifest on the populated warehouse: migration 027 re-validates
  its constraints over every ACS fact under an exclusive lock. Run `--check`
  first to see what is flagged. Do not apply `gold-census` while a run is
  publishing (`CALL gold_census...` active in `pg_stat_activity`): its view
  replacement takes locks the per-state publish sessions then time out on.
  Other sources' gold DDL (for example `gold-fbi`) touches nothing the ACS
  publish reads and can go in with `PGOPTIONS="-c lock_timeout=10s"`.

### Resume

Re-run the same driver command. A slice is skipped only when it finished
for the *current* variable set (tract slices fingerprint `tract_tables`,
older place years `place_history_tables`); a transform slice is skipped when
an earlier run finished it against the same content; a grain step is
re-served only when silver changed it. A year that failed part way is
re-run from its first unfinished slice.

### A table added to the curated list (ETL-114)

Adding a table to `curated_tables` (and `tract_tables`) changes the
fingerprint of every year that publishes it, so the next scheduled
`acs_ingest` run (the 1st, 06:00) plans those years again with no manual
step. Name the table in `AcsConfig.added_tables` as well: a slice that
finished before the addition is then asked for the added table alone, and
its ledger row reads `added-tables-pending:<earlier fingerprint>` until that
request succeeds. Without the entry every slice would be asked for its whole
list again and each cell already held would be stored twice.

B25103 (median real estate taxes paid; taxes-and-public-money T-2) was
added this way on 2026-11-05 at every grain, tracts included, for every
year whose metadata lists it. To load it before the 1st, trigger
`acs_ingest` with no conf, or one year and grain at a time with the
backfill driver above. Every slice that gains B25103 rows is read again by
the transform (its content changed), with the usual split of raw slices over
5 million rows; the upsert rewrites only the new cells. Afterwards run
`ANALYZE silver_census.observation_revision; ANALYZE
silver_census.fact_demographics;` and check, for one 5-year year:

```sql
SELECT geo_level, count(*) FROM silver_census.observation_revision
WHERE dataset = 'acs5' AND year = 2023 AND table_id = 'B25103'
GROUP BY geo_level ORDER BY geo_level;
```

Expect every level (about 85,000 tracts' worth of rows per variable at
tract grain), and no slice left `added-tables-pending:` in
`control.acs_ingestion_slices`.

### Stop safely

1. Stop the driver process. The `acs_ingest` run already started goes on
   to finish or fail on its own.
2. To stop that run too, mark it failed in Airflow and terminate its
   warehouse statement (`pg_terminate_backend`); `airflow tasks clear`
   alone leaves the statement running and can leave the task in
   `restarting`.
3. A run stopped this way leaves its `control.ingestion_run` row
   `running`. Mark it `failed` with a reason so the quality finalizer
   accounts for its requests (DQ-SHARED-002).

Then resume as in section 10, "A stuck `acs_ingest` run".

To pause between years without stopping anything (for a measurement, or a
rebuild that restarts the scheduler), wait for the current run to reach
`success`, then `airflow dags pause acs_ingest` and confirm it took:
`airflow dags details acs_ingest` must show `is_paused True` before the
driver's next poll (every 2 minutes). The driver's next year is then created
and waits queued; `airflow dags unpause acs_ingest` lets it start. On
2026-11-01 a pause issued with its output discarded did not hold, and the
next year started 90 seconds later.
Do not pause the DAG while a run is in flight: a paused DAG schedules none
of its tasks, so the running year stalls rather than finishing.

The scheduler mounts the checkout, so pulling new Python or DAG code needs
no image rebuild unless a dependency or Dockerfile changed. Rebuild the
scheduler only between years, paused as above.

### Pitfalls the history load taught

- Widening a table list must change the slice fingerprint, or every year
  already loaded is skipped as done (the tract list, 2026-10-31).
- A view column computed from a fact column (`observation_date`) defeats
  the fact's index; check `EXPLAIN` for any step that reads
  `silver_census.fact_demographics`.
- Two drivers for the same work started duplicate runs; the driver now
  waits on the one in flight.
- Threads that shared one `PostgresHook` raced on its connection
  ("connection cannot be re-entered recursively"); each worker takes
  `copy.copy(hook)`. A process pool deadlocked with polars after `fork`.
- The per-state publish joined `dim_geo` by nested loop until its
  `vintage_year` bounds were made sargable and the state path set
  `enable_nestloop` off; a publish went from 95 to 12 minutes with the
  `(geo_level, state_fips)` index on the report table.
- The ingest batches marked slices planned while another batch ingested
  them (a check violation); planning now finishes before any ingest starts.
- After a large load, re-check the serving reads that aggregate across the
  new rows. The nationwide FBI load turned a 30 ms county rate into a
  131 s one until the rate was precomputed per load.


## 10. After the loads

The order to follow once a big history load (section 9) has finished, before
the history is called published and before the web is checked live. Every
command runs on the internal stack from `H:\population_etl_toolbox` with the
stack up; Airflow commands run in `docker-airflow-scheduler-1`. Never
`git checkout` in that folder (the scheduler mounts it): read a branch from a
worktree or a scratch clone.

### 1. ANALYZE the big tables

The chunk driver analyses `rpt_acs_observations` and `mv_acs_latest` after
each chunk (DB-048); nothing analyses the silver tables a load grew. Run, in a
quiet window, one statement at a time:

```sql
ANALYZE silver_census.observation_revision;
ANALYZE silver_census.fact_demographics;
ANALYZE gold_census.rpt_acs_observations;
ANALYZE gold_census.mv_acs_latest;
```

Use `VACUUM (ANALYZE, PARALLEL 0)` instead on a table a full re-serve
rewrote (section 7). A plan read against stale statistics is how the 2024
publish and DQ-ACS-007 first went to nested loops.

### 2. Deploy only what the ledger lacks

After pulling `dev`:

```bash
python -m scripts.apply_warehouse_manifest --check          # what is flagged
python -m scripts.apply_warehouse_manifest --only-flagged   # apply just that
```

Never re-apply the whole manifest on the populated warehouse (migration 027
re-validates every ACS fact under an exclusive lock), and never apply
`gold-census` while a run is publishing (`CALL gold_census...` in
`pg_stat_activity`). Rebuild only the images whose code changed
(`make deploy-up`); a Python or DAG change in the mounted checkout needs no
scheduler rebuild.

### 3. Pre-build a PR's index DDL before merging it

A PR that adds an index states it in its body. Build it on the warehouse
under the **same name** before the PR merges, so the repo's
`CREATE INDEX IF NOT EXISTS` is a no-op when the manifest applies it and no
deploy builds an index under lock.

```sql
-- An ordinary table (for example #251's place slice index):
CREATE INDEX CONCURRENTLY IF NOT EXISTS census_observation_revision_place_slice_idx
    ON silver_census.observation_revision (
        dataset, year, state_fips_source, county_fips_source, place_fips_source)
    WHERE geo_level = 'place';
ANALYZE silver_census.observation_revision;

-- A partitioned table: CONCURRENTLY is refused on the parent, so create the
-- parent index ON ONLY (instant, invalid), build each partition's index
-- concurrently, then attach each one. The parent turns valid when the last
-- partition is attached.
CREATE INDEX IF NOT EXISTS <name> ON ONLY gold_census.rpt_acs_observations (<columns>);
CREATE INDEX CONCURRENTLY IF NOT EXISTS <name>_2024
    ON gold_census.rpt_acs_observations_2024 (<columns>);
ALTER INDEX <name> ATTACH PARTITION <name>_2024;
-- ...repeat for every partition, then:
SELECT indisvalid FROM pg_index WHERE indexrelid = '<schema>.<name>'::regclass;
```

A `CONCURRENTLY` build that fails leaves an invalid index of that name: drop
it (`DROP INDEX CONCURRENTLY`) and build again. Then run the PR's EXPLAIN
helper (named in its body, for example
`/mnt/project-files/quality/explain_acs_raw_slice.py`) and merge only on an
index scan with no nested loop over a big relation.

### 4. Fill the age summary

`acs_ingest` builds `gold_census.age_structure_summary` after each serving
refresh (`refresh_age_structure_summary`), a release at a time and only for
releases whose year partition changed. After loads run outside the DAG, or
after a band-scheme version change, build it by hand:

```bash
docker exec docker-airflow-scheduler-1 \
    python -m data_ingestion_toolbox.census_acs.gold_census.age_summary
```

It prints `{"releases": N, "rows": M}`; the first full build on 2026-11-01
was 35 releases, 1.82M rows, about 50 minutes. `AGE_SUMMARY_BACKFILL_WORKERS`
(default 4) sets the sessions for a many-release build. Before a rate scheme
in `docs/semantics/age_bands.json` is approved, run
`python scripts/check_age_rate_labels.py --env-file infra/docker/stack.env`
(with `ANALYTICS_DB_HOST=localhost`, `ANALYTICS_DB_PORT=5435`); it must print
`0 problems` for each scheme.

### 5. Sweep DQ-ACS-007 in full

A scheduled run re-measures only the `rpt_acs_observations` partitions whose
fingerprint changed. After a history load, sweep every partition once, in a
quiet window, not beside a load:

```bash
docker exec docker-airflow-scheduler-1 airflow dags trigger warehouse_data_quality \
    --conf '{"rule_id": "DQ-ACS-007", "scope": {"full_sweep": true}}'
```

Each partition is measured under its own savepoint (#259): a partition that
hits the 30-minute rule timeout is named in `failure_summary`, the run ends
`error`, and the next run carries the partitions already recorded and measures
only the missed one. Read the result with the DQ-ACS-007 query in
[`DATA_QUALITY_OPERATIONS.md`](DATA_QUALITY_OPERATIONS.md).

### 6. The weekly DQ run is the publish gate

```bash
docker exec docker-airflow-scheduler-1 airflow dags trigger warehouse_data_quality \
    --conf '{"cadence": "weekly"}'
```

The history is published only when this run's data rules pass. Each rule has
a 30-minute `statement_timeout` and a failed rule does not stop the rules
after it (#247). While a long rule is being swept on its own (step 5), the
weekly run can leave it out (#259) and the run records it as
`scope.excluded_rules`:

```bash
--conf '{"cadence": "weekly", "exclude_rules": ["DQ-ACS-007"]}'
```

An excluded rule still needs its own passing run before the gate is met.

### 7. Confirm serving caught up

Each `acs_backfill` run serves its own changed grain steps
(`refresh_gold_census_serving_layer`), so a finished history needs no
separate serving run. Two cases do:

- **Silver rows not yet served.** A run stopped after its transform (see
  "A stuck `acs_ingest` run" below) leaves new silver rows unserved; run the
  targeted backfill for that year and grain. Its transform skips the finished
  slices and the serving step publishes them.
- **A metric-identity change.** Trigger `serving_full_reserve` (section 7).

The `/admin/warehouse` coverage page shows what is served per source.

### A stuck `acs_ingest` run: stop it, then resume

`transform_to_silver` retries **once**, and every attempt resumes from the
slice ledger (#251): slices finished under the run's key are not read, and
slices stamped by earlier runs are read only if they changed. Each attempt
logs `[CENSUS_ACS RESUME] transform_to_silver attempt N for run X` and per
year how many slices are finished, stamped, or never finished. A slice whose
raw read passes 45 minutes is read again in two halves, and the ledger keeps
the halves.

To stop a run that is stuck anyway:

1. **Pause the DAG** so nothing new starts:
   `airflow dags pause acs_ingest`, then confirm `is_paused True` with
   `airflow dags details acs_ingest`.
2. **Terminate the warehouse statement**
   (`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE ...`). A
   statement an operator cancels fails the task with "clear this task to
   resume run X" and does not retry.
3. **Mark the run failed in the Airflow UI** (Browse → DAG Runs, select the
   run, Mark state as failed). The operator does this by hand; `airflow tasks
   clear` alone leaves the statement running and the task in `restarting`.
4. Mark the run's `control.ingestion_run` row `failed` with a reason, so
   DQ-SHARED-002 accounts for its requests.
5. **Resume with a targeted run**, one year and grain at a time, newest first:

   ```bash
   airflow dags unpause acs_ingest
   airflow dags trigger acs_ingest --conf '{"acs_backfill": {"year": 2009, "geo_level": "tract"}}'
   ```

   It transforms only that year, skips every slice the ledger already holds
   unchanged, and serves what changed. After #248 the first run logs
   "legacy fingerprint, restamped; skipping" for old stamps; a run that
   re-reads everything means the reference changed since they were stamped
   (safe, once).

Clearing the stopped task instead of a new run also resumes from the
ledger, under the same run id.

### Live checks on the web

After the batch of merges, rebuild the api and web images once and check, at
`http://localhost:3001` (API `localhost:8000`). Save captures to the project
Library.

| Page | Address | Pass when |
| --- | --- | --- |
| Metro | `/metro/austin-round-rock-san-marcos-tx`; `curl -sI localhost:3001/metro/45500` | Unemployment, income (BEA row marked derived), rent and home value beside Texas and the U.S.; the code address answers 307 to `/metro/texarkana-tx-ar`, which shows the two-state note; Austin city's "Part of" links the metro page |
| City history | `/us/texas/austin-city`, `/us/wisconsin/madison-city` | Each chapter's trend reads beside Travis County, Texas and the U.S. with margins; one history batch per chapter, always naming the county; "Not published that year" where a vintage lacks a table |
| Tract | `/us/texas/travis-county/tract-22-19` | 2020 boundary notice; years before 2020 marked Derived; the age-and-sex section shows; `/place/tract-history` under 500 ms cold |
| Check the record | `/us/wisconsin/dane-county#record`, `/us/texas/austin-city#record`, `/us/wisconsin#record`, `/us#record` | Every card's sentence matches its chart (population and unemployment included); crime compares the same calendar month ten years apart, with agency coverage; Austin's crime and unemployment link to Travis County |
| Age maps | `/map/age/median_age`, `/map/age/age_65_plus?grain=METRO`, `?grain=PLACE&state=55`, `?grain=TRACT&state=55` | Coloured in bands, "No value (N)" listed with the reason, newest boundaries with the vintage asterisk; a state-scoped map fills its frame |
| Rates by age | `curl 'localhost:8000/api/v1/age-structure/rates?geo_id=state:55\|county:025&rate=poverty_by_age'`, and `geo_id=state:55\|place:48000` | Every group carries `all` (and `men`/`women` for by-sex tables) with a rate and margin; a level without the release says `not_published` |

**Capturing a map.** A full-page screenshot of a MapLibre page can show a
stale WebGL frame. Capture maps as an **element** screenshot of the map
shell (canvas and legend), once the canvas says `data-map-ready="true"`, at a fixed viewport (1440 × 900), and name
the file `-viewport` (for example `agemap-median-place-wi-viewport.png`):

```js
await page.setViewportSize({ width: 1440, height: 900 });
await page.goto("http://localhost:3001/map/age/median_age?grain=PLACE&state=55");
const map = page.locator('.map-canvas[data-map-ready="true"]');
await map.waitFor();
await page.waitForLoadState("networkidle");
await map.locator("xpath=..").screenshot({ path: "agemap-median-place-wi-viewport.png" }); // canvas + legend
```

Cards and tables can be full-page captures; scroll a card into view
(`locator.scrollIntoViewIfNeeded()`) before capturing, since cards below
the fold were missed on 2026-11-01. The screenshot tool writes to the
Library root, not `screenshots/`.
