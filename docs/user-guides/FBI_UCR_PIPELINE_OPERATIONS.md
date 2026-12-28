# Operating the FBI UCR pipeline

The `fbi_ucr_ingest` DAG captures and publishes the registered FBI Crime Data
Explorer (CDE) summarized-offense products, one capture, replay, and publish
chain per product. It runs weekly at 10:00 UTC Monday and skips a product's
release when the provider's UCR refresh date is unchanged since that product's
last **published** release of the same period window and subject scope. A
release that was captured but never published, or one captured for a different
window or scope, is not a previous release, so the next run captures it again
rather than leaving it unpublished.

Ten products are registered, one per documented summarized offense, each its
own Data Catalog dataset:

| Product | Offense code |
| --- | --- |
| `summarized_violent_crime` | `V` |
| `summarized_assault` | `ASS` |
| `summarized_burglary` | `BUR` |
| `summarized_larceny` | `LAR` |
| `summarized_motor_vehicle_theft` | `MVT` |
| `summarized_homicide` | `HOM` |
| `summarized_rape` | `RPE` |
| `summarized_robbery` | `ROB` |
| `summarized_arson` | `ARS` |
| `summarized_property_crime` | `P` |

Every product shares one scope: offenses and clearances, as counts and as rates,
for January 1990 through June 2023, at the provider-published national level,
the provider-published level of every one of the 52 documented states and
territories (the 50 states, the District of Columbia, and the U.S. Virgin
Islands; `FS` and `GM` are documented codes with no Census geography and stay
unsupported), and six reviewed Wisconsin agencies covering the countywide,
municipal, multi-county, campus, tribal, and state-police jurisdiction classes.

A run makes 600 requests: per product, 1 national, 52 state, and 6 agency
observations plus Wisconsin's Agency directory. Only the reviewed agencies'
state needs a directory, because a state subject is labelled from the registered
state contract, never from the directory.

`V` (violent crime) and `P` (property crime) are provider-published aggregates.
They are not the sum of the component offense products and must not be
reconciled against one: agencies report unevenly, property crime excludes
arson, and the rape definition changed in 2013.

## What the published data does and does not say

- A national or state row is a **provider-published total**. It is consumed
  from its own endpoint and is never reconstructed by summing agencies.
- An agency row is **agency-reported for one law-enforcement agency**, keyed by
  its Originating Agency Identifier (ORI). It is not a city or county total.
- A county or place filter selects agency rows through an evidence-backed
  relationship. `gold_fbi.agency_observation_area_filter` keeps the agency
  observation identity so a multi-county agency deduplicates instead of being
  counted once per county. No provider-faithful view publishes a county or
  city total.
- `gold_fbi.county_rollup` (with `gold_fbi.latest_county_rollup`) is the one
  **declared-derived** aggregate (ETL-053): it sums reported agency absolute
  offense/clearance totals per county, measure, and month through the
  resolved county relationships, served by `/api/v1/crime/county-rollup`.
  Every row carries `derived`, its contributing ORIs, reporting-versus-
  mapped coverage, and a multi-county flag. An agency resolved to more than
  one county counts in full in each, so county values are **not additive to
  state totals**; a county period with no reporting agency publishes no row
  rather than a zero; and no rate is derived — the state program rate stays
  the only published rate. Its rows are stored in
  `gold_fbi.county_rollup_month`, recomputed per product by
  `gold_fbi.refresh_county_rollup` inside `refresh_county_agency_rate`, in
  the transaction that publishes the product. After a deploy that adds the
  table, fill it once with `CALL gold_fbi.fill_county_rollups();` in psql
  outside a transaction block. It refreshes and commits one published
  product at a time and prints a NOTICE per product, so progress is visible
  and a cancel loses only the product in flight
  (DQ-FBI-014 fails a published product with county-linked reports and no
  stored roll-up rows).
- Every refresh stamps `gold_fbi.product_refresh` (one row per product).
  DQ-FBI-014 compares that stamp, not the rows' `refreshed_at`, with the
  product's newest `published_at`: the refresh rewrites only changed rows,
  so after a republication that changed nothing every row stamp is older
  than the publication. After the deploy that adds the table, run
  `CALL gold_fbi.fill_county_rollups();` once (about 5 minutes on
  OFFICE_LAB; unchanged rows are not rewritten) so every published product
  has a stamp; until then DQ-FBI-014 reports each one as `never refreshed`.
- A month the provider did not publish for a subject is `not_reported` with a
  null value. It is never zero, and a published zero stays a published zero.
- Offenses and clearances are different counted entities, and absolute totals
  and rates are different measure forms. None of the four is derived from
  another, and rates are never added.
- The provider publishes an agency rate of `-1` where the agency's covered
  population is zero, so no rate exists. Those values are quarantined in
  `silver_fbi.slice_quarantine` as `negative_measure_value`; they are never
  published, and never rewritten to zero.

## Return A agencies that share a code (parser contract v4)

The seven-character agency field can name more than one organization.
Version 1 kept the last line. Version 2 elected a keeper in each file.
Across 2015–2025, 204 prefixes were shared and 1,285 of 1,728 shared
prefix-years tied at zero residents. One year's population cannot establish
ownership.

`fbi-return-a-v4-owners-3` (v4-owners-2 plus federal agencies under `FS`, below) uses the packaged
[agency crosswalk](../../src/data_ingestion_toolbox/fbi_ucr/return_a/agency_codes.csv).
It holds 514 permanent identities and four additional spellings. An
independent review (2026-12-28) checked all 514 rows and 518 spellings
against the 11 files; the FBI's own nine-character ORIs were not checked. Use the first year, physical line and SHA-256 to trace
each proposal. The group and county list support review. Different agencies
often share both.

- An ordinary single agency keeps its seven characters plus `00` through a
  spelling change. For a known shared prefix, every source name must match a
  recorded spelling after case and whitespace normalization. Unknown sharing
  or a new spelling stops the year for review. Facts retain the original name.
- The 199 prefixes with a prior sole name reserve `00` for that owner.
  Las Vegas Metro keeps `NV0020100` and Boston keeps `MA0130100`. An absent
  agency has no facts or links that year. Its sibling keeps its own code.
  Five prefixes first appeared with several names at once, so the files name
  no first owner: `00` stays unused on `AR02815`, `AZ00799`, `FDLK240`,
  `TX22728` and `VADI001` (decided 2026-12-28); their agencies load under
  marked codes with their county links.
- The year transaction seeds `control.fbi_return_a_agency_code` for all
  known owners, including those absent from that file. Synthetic preferences
  use `Z` or `Y` and a digit or letter. A directory collision at allocation
  takes the first free slot after reserving the other preferences. Exhaustion
  or a later CDE claim stops the writer. Check the mapping to identify a
  synthetic ORI. No suffix range is guaranteed free.
- Preserve all existing keys, assignments, first evidence and aliases.
  Add reviewed names in the pipe-separated aliases field. For a new agency,
  append a new key and unused preference. On newly shared prefixes include
  the previous owner and historical spellings. Bump `PARSER_VERSION` for
  every seed revision and replay the affected years. Before a reset, compare
  actual allocations to the CSV and carry any directory-driven overrides
  into the reviewed seed. Capture export omits the control table.

### Review the proposed duplicate rule before replay

Group by the original seven characters and exact source name. Collapse
byte-identical repeats at their highest physical index first. For two
distinct lines from the same year and numeric state, keep one complete
record. Never add the two lines or copy any fields between them.

A blank requires an explicit zero in positions 42–43 and twelve empty
month blocks. Empty means no inclusion reference, only inactive types
(space, 0 or 4) across all five cards and absent or zero counts throughout.
Check all 28 fields of each unfounded, actual, clearance and under-18 card
(including unused positions), both officer death counts and officers
assaulted. Inspect counts even on inactive cards. Update dates and P/T
flags alone do not indicate a report. Any return, adjustment, unusable
officer card, malformed count or nonzero field disqualifies a blank.

| Pair | Keep | Recorded reason |
|---|---|---|
| One blank and one reporting header (1–12 months) | Reporting line, even if it has no active cards | `reporting` |
| Both blank and only one with positive population | Populated line | `population` |
| Both cards empty and exactly one line names its own seven characters as covering agency | The other line (the self-covered line says "the other line reports for me") | `covered_by_sibling` |

A pair no rule settles stops the year, as does a pair whose kept line names
its own code as covering agency (even beside a different agency). There is no hash tie-break: a hash makes a
choice repeatable but is no reason. The months header is the last month
reported, not a count, so 12 against 10 settles nothing by itself. The
header alone never establishes a reported count. Unavailable months stay
unreported. Other distinct pairs, three or more distinct versions and
different names resolving to one owner stop the year. Inspect the logged
capture, year, line indices and checksums. Earlier facts survive rollback.

On the 2015–2025 files the rule makes 540 `reporting`, 67
`covered_by_sibling` (65 Pennsylvania "BF:" pairs in 2021, Cameron County
BF in 2023, DC00137 in 2025) and two `population` decisions; no year stops.
Against the earlier hash tie-break it keeps a different line in 29 pairs
(none with residents or reports, so no sum or rate moves). The hash had
kept the self-covered line, which gets no county link; the uncovered line
kept now does, so `mapped_agency_count` is one higher in those Pennsylvania
counties that year wherever the county resolves.

The two checks on self-covered lines run in order. First the pair rule:
when two lines of the same name on one code are settled and the line kept
names its own seven characters as covering agency, the year stops, even if
a different agency shares the code (none of the 609 real pairs did). Then,
for the lines left after pairs are settled, a line that is not part of a
pair and names its own code is loaded as covered (its figures are not
published). With no other agency on
that code in the year's file, nobody could be reporting for it, so the year
stops. Beside other agencies on the code it loads covered, and a line that
carries figures is logged as a warning naming its line and checksum: on the
2015–2025 files that is one line, Castro Valley CHP (`CA00199ZM`) in 2023,
22 property offenses, while `CA0019900` reports nothing that year.

Federal agencies carry numeric state code `98` (their state-name field
reads "FEDERAL") and the ORI letters of the place they sit in, mostly DC and
Virginia. From `v4-owners-3` their state totals and dropped lines are filed
under `FS`, the CDE's federal code, which no state's CDE row includes; their
state link and county lookup still use the ORI letters. A federal agency with
a county code and a published population of 0 would count towards a county
rate like any other (the rate tests the population for null, not zero); on
the 2015-2025 files none of the 34 such agency-years reported offenses. Each
agency's state is taken from its own full nine-character ORI, so a federal
and a local agency sharing seven characters (the Tennessee Valley Authority
and Knoxville in 2025) are each totalled in their own state. Counted into DC and Virginia,
they had put those states' agency sums up to 24 % above the CDE's rows on the
12-28 reload. DQ-FBI-016's evidence for the newest year now leads with the
year's file download date and the CDE's refresh date: the newest master file
is cut before late reports arrive, which the CDE then holds alone.

Months an agency reported far fewer crimes than usual are flagged, not
changed (ADR-0012, amendment of 2026-12-28). Publishing a Return A release
runs `gold_fbi.refresh_return_a_low_reports(release_key)` before the rate
refresh, and `CALL gold_fbi.fill_county_rollups()` runs it for every
published Return A release, so after a reread either one refreshes the flag.
Everything comes from the stored facts; nothing is downloaded. To see what
is flagged:

```sql
SELECT geo_id, period, low_report_oris, low_report_usual, county_usual
  FROM gold_fbi.county_low_report_month
 WHERE product_id = 'return_a_property_crime' AND geo_id = 'state:24|county:003'
 ORDER BY period;
```

Nebraska's ORIs begin `NB` (all 3,847 Nebraska lines), the state contract
has `NE`. The state link, county lookup, county crosswalk and
`dim_agency.state_code` and the agency version's state name (part of its
checksum, so existing versions are corrected on reread) take the state from
the file's numeric state code
where that spelling is in the contract, and from the ORI letters otherwise
(American Samoa `AM`, Guam `GM`, the Northern Marianas `MK` and federal
offices are not in the contract either way, so nothing changes for them).
Up to `v4-owners-1` about 355 Nebraska agencies a year, on 93 county codes,
had no state or county link.

`control.fbi_return_a_dropped_line` retains both physical indices, hashes,
covered-by values and a reason per dropped index, capture and parser
contract. Prior decisions survive later interpretations. To review current
decisions, join to `control.fbi_return_a_year` on capture ID, year and
parser contract. Bump `PARSER_VERSION` when the rule changes.

DQ-FBI-016 checks each product and state against
`lines = agencies + exact repeats + current documented drops`, recounts
agencies and reported offenses from facts and compares only whole CDE years.
A state gap beyond 25 offenses or 2 percent warns and beyond 10 percent
fails. Use numeric state 26 for Nebraska (`NB` in the file, `NE` at CDE).
A missing keeper on a present prefix or a label outside its aliases warns.

The rerunnable FBI schema upgrades existing source rows to physical
`ori7` and line checksum under the original capture and index. Assigned
`subject_code` and `transformation_version` remain on the facts. DQ-FBI-015
checks the physical reference and prefix. Backfill follows missing references
in both fact tables, including earlier captures for unchanged facts.

Use `--from-stored` only when the standing release's year ledger points
to the desired captures. A raw export or restored blob alone is insufficient.
Replay keeps the capture ID, retrieval time, revision and original payload
contract. The year ledger records the new interpretation. An up-to-date
year skips payload reads. A missing ledger link, wrong endpoint or checksum
error fails without downloading.

```bash
docker exec docker-airflow-scheduler-1 \
    python -m data_ingestion_toolbox.fbi_ucr.return_a.load --years 2025-2015 --from-stored
```

Without it, the next scheduled `fbi_ucr_ingest` downloads the eleven files
again and rereads them the same way.

## Deployment prerequisites

Deploy `src/`, `dags/`, and `sql/` from one immutable revision. Apply every file
in `sql/bootstrap/warehouse_manifest.json` to a clean or already bootstrapped
analytics warehouse before enabling the DAG. The manifest includes migration
011, which owns `control.fbi_ucr_release`, `silver_fbi`, and `gold_fbi`.

Create the Airflow pool if deployment automation has not done so:

```text
airflow pools set fbi_cde_api 2 "FBI Crime Data Explorer API limit"
```

The DAG uses the `public_data` PostgreSQL connection. The shared geography DAG
must have populated `silver_ref.dim_geo_entity` before the first FBI run;
`require_shared_geography` fails the run otherwise.

`FBI_CDE_API_KEY` is required. The CDE API is served through api.data.gov and
rejects an unkeyed request. Inject the named secret into every Airflow
scheduler or worker container that can execute FBI ingestion, at container
start, from the deployment secret store. Never put the value in Git, an Airflow
DAG, request parameters, database captures, selected headers, logs, or error
summaries: the adapter applies it to the outgoing request only, and the
captured request identity carries the documented `from`/`to` parameters alone.
The checked-in Compose files forward an externally supplied value and their
example environment files keep only an empty placeholder.

## Upgrading the agency relationship key

For a warehouse populated before migration 030, pause FBI ingestion and apply
the complete warehouse manifest before running the new product-scoped writer.
Migration 030 widens the relationship uniqueness key to include `product_id`;
it changes no stored evidence. The previous key let later offense products
update the first product's mapping evidence and publish no county roll-up.

Replay every captured published product release, oldest first, using the
registered product and period window that captured it. A scheduled ingestion
may classify the provider refresh as unchanged and skip this repair, so a
normal trigger alone is insufficient. Identify the stored runs with:

```sql
SELECT product_id, run_id, refresh_date, parser_contract_version
FROM control.fbi_ucr_release
WHERE status = 'published' AND complete AND decision = 'ingest'
ORDER BY refresh_date, created_at, product_id;
```

For each run, use the configured warehouse connection in the ETL environment
and the adapter's offline production functions:

```python
from uuid import UUID
from airflow.providers.postgres.hooks.postgres import PostgresHook
from data_ingestion_toolbox.fbi_ucr.registry import ALL_PRODUCTS
from data_ingestion_toolbox.fbi_ucr.silver_fbi.replay import (
    replay_captured_run, persist_replay_result,
)
from data_ingestion_toolbox.fbi_ucr.silver_fbi.transform import transform_release
from data_ingestion_toolbox.fbi_ucr.gold_fbi.publisher import publish_release

factory = PostgresHook(postgres_conn_id="public_data").get_conn
product = next(p for p in ALL_PRODUCTS if p.product_id == "<product_id>")
run_id = UUID("<stored run_id>")
release_key = "<stored refresh_date>"
result = replay_captured_run(factory, run_id=run_id, product=product,
                            release_key=release_key)
persist_replay_result(factory, run_id=run_id, product=product,
                     release_key=release_key, result=result)
transform_release(factory, run_id=run_id, product=product,
                  release_key=release_key)
publish_release(factory, run_id=run_id, product_id=product.product_id,
                release_key=release_key)
```

Replay rebuilds each product's relationships from its own captured directory
and repairs stale geography classifications. Provider values, capture IDs,
and release history stay intact. Match older runs to their captured parser
contract and scope before replay; do not substitute a new period window.
Use `dataclasses.replace` on the registered product to restore the stored
`period_start`/`period_end` and the national, state, and agency subjects
present in that run's captured endpoints. Validate summarized request
parameters against that window and reject unsupported parser versions.
Reconciliation checks those captured identities rather than every fact
under the refresh date, because a later capture may have widened the scope.
Verify each loaded product appears in `gold_fbi.latest_county_rollup` for
counties with reported agency totals, then resume ingestion. The disposable
database tests cover the legacy constraint swap twice, replay repair, all ten
products, and sums against their actual agency inputs.

## Reviewing the county roll-up in the deployed web app

Deploy the API and web images from the same application revision after the
warehouse migration and offline replay. On the internal stack, the review
page is `http://127.0.0.1:3001/use-cases/public-safety-trend?place=state%3A55%7Ccounty%3A025`.
Scroll to **Sum this county?s agency reports** and select **Load derived county
roll-up**. The derived table carries the release, contributing ORIs, reporting
coverage, and the multi-county caveat; previous/next pages retain that release.

Run the dedicated live deployment checks from PowerShell:

```powershell
$env:SMOKE_BASE_URL = "http://127.0.0.1:3001"
npm --prefix apps/web run test:county-rollup:live
```

This command starts no services and installs no fixtures. It requires the
replayed Wisconsin FBI captures and their historical depth, and checks the
Dane County rendering/paging and the explicit refusal for unmapped Los Angeles
County. It fails when its deployment origin is absent. Its screenshot is
written under `apps/web/test-results/`; the existing map CI tier is separate.

## First deployment test

1. Apply the warehouse manifest and confirm migration 011 is present.
2. Verify `airflow dags list-import-errors` is empty and `fbi_ucr_ingest` is
   listed.
3. Confirm the `public_data` connection and `fbi_cde_api` pool exist.
4. Run `silver_ref` and wait for success.
5. Trigger `fbi_ucr_ingest` manually and monitor capture, replay, and publish.
6. Confirm a changed release reaches `publish_*`; an unchanged refresh should
   finish without replay or publication.

After a successful changed release, inspect:

```sql
SELECT product_id, refresh_date, max_data_month, decision, status,
       directory_slice_count, observation_slice_count, complete, published_at
FROM control.fbi_ucr_release
ORDER BY created_at DESC;

SELECT relationship_type, resolution_status, reason_code, count(*)
FROM silver_fbi.agency_geography_relationship
GROUP BY relationship_type, resolution_status, reason_code
ORDER BY relationship_type, resolution_status;

SELECT subject_type, geography_status, measure_form, counted_entity_basis,
       value_status, count(*)
FROM gold_fbi.crime_observation
GROUP BY 1, 2, 3, 4, 5
ORDER BY 1, 2, 3, 4, 5;

SELECT subject_type, participation_status, count(*)
FROM gold_fbi.reporting_coverage
GROUP BY subject_type, participation_status
ORDER BY subject_type, participation_status;
```

## Quarantine and recovery

The release probe stops before any reference or observation slice when the
payload carries no usable `cde_properties` block, when the provider has not yet
published through the registered period end, or when the refresh date moves
backward. Each outcome creates a shared capture quarantine record against the
immutable probe capture. Review the capture and the registered contract; do not
bypass the decision by editing control rows.

An HTTP success carrying an api.data.gov error document is a payload violation,
not an observation set, and a body shorter than its declared `content-length`
is rejected before parsing.

Slice-level parse failures are recorded in `silver_fbi.slice_quarantine` and
reconcile against accepted rows. An agency observation slice whose agency
reference slice does not identify it is quarantined whole rather than guessing
which published series belongs to the agency.

Geography resolution is conservative and visible:

- a state resolves through its exact provider state code;
- a county association resolves only when the provider county label matches
  exactly one authoritative Census county name inside the agency's own state,
  and is recorded as `ambiguous` or `unresolved` otherwise. It is published as
  `confidence_class = 'derived'`, never `reviewed`: the match is exact and
  uniqueness-checked, and it is still a name, with no reviewed artifact behind
  it. A county renamed in a new boundary vintage re-points the association
  with nobody looking;
- a place association exists only where the reviewed, effective-dated crosswalk
  in `src/data_ingestion_toolbox/fbi_ucr/reference.py` covers the whole period,
  and is published as `reviewed`; and
- `NOT SPECIFIED` county labels stay unresolved.

Rows whose geography is `ambiguous` or `unsupported` remain queryable in
`silver_fbi.fact_crime_observation` and are withheld from `gold_fbi`.

### Reviewing a county association

`gold_fbi.agency_geography` is the operator's view of every association and
how it was established. Three tokens, and only three, may appear on a resolved
row -- `exact` for a state code, `reviewed` for the place crosswalk, `derived`
for a county label match -- and `DQ-FBI-004` fails the release if a row claims
one its method did not earn.

`DQ-FBI-004` also fails when the area filter holds more rows than agency
grains: two relationship rows for one agency, label and area whose windows
overlap serve each observation twice. Each replay deletes a row another row's
window contains, or equals and was written after (a 2023-only release and a
1990-2023 release record the reviewed place window identically under two
geography vintages). Migration 035 applies the same statement to every
product on a warehouse that took duplicates before that rule.

Start from what did not resolve:

```sql
SELECT ori, source_label, resolution_status, reason_code, COUNT(*)
  FROM gold_fbi.agency_geography
 WHERE relationship_type = 'county'
   AND resolution_status <> 'resolved'
 GROUP BY 1, 2, 3, 4
 ORDER BY 1, 2;
```

- `county_label_unmatched` -- the label matched no county name in that state.
  It may name a county the boundary reference does not hold, or it may be a
  spelling the normalisation does not reach: the comparison upper-cases the
  reference's county name and strips one legal suffix (`COUNTY`, `PARISH`,
  `BOROUGH`, `CENSUS AREA`, `MUNICIPALITY`, `MUNICIPIO`, `CITY AND BOROUGH`,
  `CITY`), and it folds nothing else. `Doña Ana County` against `DONA ANA`,
  and `La Salle Parish` against `LASALLE`, are both misses. Check the label
  against `silver_ref.dim_geo_current` by hand:

  ```sql
  SELECT geo_id, county_name
    FROM silver_ref.dim_geo_current
   WHERE geo_type = 'county' AND state_fips = '35' AND is_active;
  ```

  Do **not** relax the comparison. Accent-folding and space-insensitive
  matching are name-based matching, which `AGENTS.md` forbids for an
  authoritative identifier, and both would also make genuinely different
  county names equal. The fix for a label the normalisation cannot reach is a
  reviewed mapping, the way the place path works, not a looser join.
- `ambiguous_county_name` -- the label matched more than one county. The rows
  stay queryable in silver and are withheld from `gold_fbi`; a duplicate in
  the boundary reference is the usual cause.

An agency whose county label did not resolve carries
`geography_status = 'agency_county_unresolved'`, which is **not**
`agency_only`. `agency_only` says the provider published no county
association at all (`NOT SPECIFIED`) and is a fact about the source that no
review changes; `agency_county_unresolved` says the provider named a county
and this pipeline could not resolve it, and is the state an operator can act
on. Neither is withheld from `gold_fbi`: the observation is agency-grain and
its own identity is the ORI.

For parser corrections, replay the complete run from
`raw_capture.response_capture` through the package replay function. Replay
verifies each payload checksum, requires every registered reference and
observation slice, and performs no network calls. A partial slice set cannot
become silver-ready. Retrying an unchanged capture is idempotent, and a changed
provider refresh retains the prior published release while
`gold_fbi.latest_release_observation` selects the latest refresh date.

## Extending the registered scope

Widening the period window, adding an offense, adding a state, or adding an
agency is a registry change in
`src/data_ingestion_toolbox/fbi_ucr/registry.py`. Adding an agency also
requires its state's Agency directory to be in `reference_states`, which the
registry derives from the agency scope automatically.

Arrest, expanded homicide, hate crime, expanded property, NIBRS incident
microdata, and the estimate endpoints are separate dataset contracts. They
share the CDE route pattern but not the counted entity, the reporting basis, or
the completeness rule, so they must not be added to these products.
