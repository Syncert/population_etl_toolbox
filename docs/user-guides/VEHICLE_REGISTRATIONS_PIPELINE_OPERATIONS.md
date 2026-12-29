# Operating the vehicle registrations pipeline

The `vehicle_registrations_ingest` DAG captures and publishes registered
vehicles by type from public publishers (no key):

- WisDOT's DMV **Report 28**, "Valid Vehicle Type By County within CVT"
  (calendar year, PDF): registered vehicles per Wisconsin county and
  city, village or town (CVT), by WisDOT vehicle type.
- FHWA's Highway Statistics table **MV-1**, "State Motor-Vehicle
  Registrations" (yearly, Excel): automobiles, buses, trucks and motorcycles
  per state, with private and commercial vehicles beside publicly owned ones.
- FHWA's **MV-1 series**, "Motor Vehicle Registrations, 1900 - 2025 (MV-1)",
  on the U.S. DOT open-data portal (dataset `4dra-vxq7`, CSV): the same
  figures for every state from 1900. It supplies every year for which FHWA
  posts no MV-1 workbook, so state history runs from 1900.

Counties are Wisconsin only. No free national source counts registered
vehicles by county (Nick, 2026-12-21: no per-state DMV sources). For a
county outside Wisconsin, use the Census household vehicles available,
under the ACS estimates in `CENSUS_ACS`: `B25046_001` (aggregate vehicles
available) and `B25044` (tenure by vehicles available) every county from
the 2009 5-year and in the 1990 and 2000 censuses (`dec1990stf3`,
`dec2000sf3`), and `B08201_001`-`004` (households with no, 1 and 2
vehicles) from the 2009 5-year and the 1980 census (`dec1980stf3`, which
prints only "3 or more" beyond 2). 2001-2008 has no county figure. They
count vehicles kept by households, not registrations, so they leave out
business and government fleets.

Every request is a plain GET with the toolbox's own client identity, the same
pages and files a reader's browser fetches. A refusal is reported and the run
fails. It is never worked around.

## How a run reads

One run is one release, each request one second apart:

1. WisDOT's vehicle-information page and its previous-years page
   (`/Pages/about-wisdot/newsroom/statistics/veh-info.aspx` and
   `veh-info-prev.aspx`). Every Report 28 calendar-year link on them
   (`/Documents/dmv/shared/rpt-28-cal-YY.pdf`) is read next. A run whose
   pages link none fails.
2. Each linked Report 28.
3. Only when `read_fhwa_workbooks` is on (OFF by default since 2026-12-21,
   when `www.fhwa.dot.gov` stopped answering from OFFICE_LAB; the series
   below carries the same state figures): MV-1 for every year from 2015 to
   the current year
   (`/policyinformation/statistics/<year>/xls/mv1.xlsx`). A year FHWA has
   not posted answers 404, and the request is recorded `empty` (not posted).
   Any other refusal fails the release.
4. The MV-1 series in one read from the portal's data API
   (`data.transportation.gov/resource/4dra-vxq7.csv?$limit=100000&$order=:id`;
   the portal's `rows.csv` export answers 410 Gone). A body that reaches the
   row limit is set aside as possibly cut short.

Each body is committed before anything parses it. A document whose bytes
repeat its newest published capture under the same parser contract is
`unchanged` and is not parsed again. A release whose every document is
unchanged writes nothing (CHURN RULE). A changed document writes only the
figures whose text changed.

## How a Report 28 is read

The PDF is read as `pypdf` layout text. Tables 1 (county by city, village
and town) and 2 (counties and the statewide Sum) are read. The read stops
at Table 3.

- Each count goes to the column it sits under. The column positions are
  measured for each column heading from the lines that fill every column.
- A line is kept only when its counts add up to its own printed Sum. A line
  that does not is set aside in `silver_vehicle_registrations.quarantine`
  (`unreadable_columns`).
- A county's Sum line repeats at the foot of each of its pages. An identical
  repeat is counted once. A repeat that differs is set aside
  (`repeated_line_differs`).
- Only the text a reader sees is read. The 2021 to 2024 reports carry an
  earlier copy of their text under the printed page: painted over with white
  boxes (2021, 2022) or drawn invisible (2024). That text is dropped before
  the page is read. A line printed over another one is counted once when a
  clean copy of it is on the same page (`overprinted_count` in the parse).
- The 2020 report splits a county table that does not fit the page across
  two pages: AUCY to TRLR and the Sum, then TRUK and the Sum, line for line.
  The two halves are joined when both print the same Sum. 2020 headings name
  the county without its code (`County Name: ADAMS`), and `County Name: NA` is
  vehicles in no county. 2020 also prints `OUT OF STATE` lines.
- A Sum printed at the foot of a page outside its own table (2020 prints the
  next county's Sum there) is counted as a repeat when the report keeps the
  same Sum under that county's table, and is set aside otherwise.
- A blank cell is `blank`, with no number.
- WisDOT's county codes are alphabetical (01 Adams to 71 Wood), and
  Menominee is 73. Each code places a county on its FIPS code.
- Printed totals that do not agree are recorded on the document
  (`control.vehicle_registrations_document.disagreements`), and the lines are
  kept as printed. The checks are: a county's CVT lines against its Sum, the
  county Sum against Table 2, and the counties against the statewide Sum.
  The reports read on 2026-11-17 (2015 to 2022, 2024 and 2025) have no
  disagreement. The test fixture, which keeps only the start of Dodge
  County, has one.

## How MV-1 is read

The sheet is found by its header: the five groups (automobiles, buses,
trucks, motorcycles, all motor vehicles), each three columns ending `TOTAL`.
Each state, `Dist. of Col.` and `Total` row keeps its footnote marks. The
footnotes under the table are kept on the document. Each cell keeps the text
the workbook stores, so FHWA's estimates stored with decimals (2022 and 2023)
keep their decimals. An empty or dashed cell is `not_reported`, never zero.
A workbook in another layout is set aside by name and writes nothing.

## How the MV-1 series is read

The body must open with the header `year, state, category, type, vehicles`.
Each row is one year, state, vehicle class and ownership. Rows of a year the
release, or any published release, has an MV-1 workbook for (2015-2024,
loaded 2026-11-17) are counted as `repeated` on the document and not read: the workbook, with its totals and footnotes, is
served for those years. The series and the 2023 and 2024 workbooks agree on
all 816 figures they share (checked 2026-12-21).

How the series is published, kept as it is:

- Through 1999 a state has one figure per class (automobiles, buses, trucks,
  motorcycles) with no private and public split; it is served as
  `fhwa_mv1:<class>:total`. From 2000 it has the private and the public
  figure and no total. No year has an all-vehicles figure or a national
  Total row. The all-vehicles figure is not computed; the nation is served
  as a separate, labelled sum (below).
- The 2025 rows put the ownership under `category` and the class under
  `type`. Each value is read by what it is.
- Puerto Rico is carried 2000-2010 (`state:72`).
- An empty count is `not_reported`, never zero (74 rows, 2000-2013).
- Before 2000 the series writes 0 where FHWA's printed history table MV-201
  shows no figure, for example Alaska and Hawaii before 1959 and buses before
  1925. A 0 is kept as written, and a note on the document (carried in
  `fhwa_mv1_latest.table_footnotes`) says that a 0 before 2000 may mean not
  reported.

## What is served

`gold_vehicle_registrations.registration_latest` (and `registration_revision`
for every release) serves through the catalog and `/api/v1/observations`:

| Measure | Geography |
| --- | --- |
| `wisdot_rpt28:aucy`, `auto`, `cycl`, `trlr`, `truk`, `all` | Wisconsin counties (Table 2); Wisconsin (the statewide Sum) |
| `fhwa_mv1:<class>:<ownership>` (5 classes, 3 ownerships) | states, the District, the nation (`Total`); 1900-2014 and years with no workbook from the series (states, the District, Puerto Rico 2000-2010) |
| `fhwa_mv1_state_sum:<class>:<ownership>` (derived) | the nation: the sum of the 50 states' and DC's newest MV-1 figures, for each year and column in which all 51 are reported (before 2000, also none 0). Not FHWA's Total, which is kept under `fhwa_mv1:*` for 2015-2024; Puerto Rico is not added. Glossary `measure_kind` `derived_summary`. |

City, village and town lines, and vehicles WisDOT places in no county, are in
`gold_vehicle_registrations.wisdot_registration_latest` only. They are not a
geography the warehouse serves. `gold_vehicle_registrations.fhwa_mv1_latest`
carries MV-1 with its footnote marks and the table's footnotes.

## Schedule and first run

The DAG runs monthly on the 5th at 15:00 UTC. WisDOT posts the calendar-year
report in January, and FHWA posts MV-1 once a year. New DAGs arrive paused.
**Unpausing starts one run at once** (catchup is off), and that run is the
full first load, about 4 requests plus one per Report 28 year:

```text
airflow dags unpause vehicle_registrations_ingest
airflow dags trigger glossary_harvest
```

After a parser contract change, a plain run reparses every document, because
the unchanged check compares the contract.

The Report 28 parser needs `pypdf` in the Airflow images. `make deploy-up`
does not rebuild the images when `pyproject.toml` dependencies change, so
after such a change run `docker compose build` for the Airflow services
before `make deploy-up`.

## Checks after a run

```sql
SELECT status, document_count, changed_value_count, published_at
FROM control.vehicle_registrations_release ORDER BY created_at DESC LIMIT 5;

SELECT document_key, status, row_count, kept_row_count, repeated_row_count, disagreements
FROM control.vehicle_registrations_document
WHERE release_id = (SELECT release_id FROM control.vehicle_registrations_release
                    WHERE status = 'published' ORDER BY published_at DESC LIMIT 1)
ORDER BY document_key;

SELECT error_code, count(*) FROM silver_vehicle_registrations.quarantine GROUP BY 1;

-- Dane County 2025: 56 AUCY, 152,184 AUTO, 19,503 CYCL, 39,988 TRLR,
-- 318,345 TRUK, 530,076 in all.
SELECT measure_id, value FROM gold_vehicle_registrations.registration_latest
WHERE geo_id = 'state:55|county:025' AND data_year = 2025 ORDER BY 1;

-- The MV-1 series: about 31,000 rows, those of workbook years counted as
-- repeated, none set aside.
SELECT row_count, kept_row_count, repeated_row_count FROM control.vehicle_registrations_document
WHERE document_key = 'fhwa_mv1_series' ORDER BY created_at DESC LIMIT 1;

-- Wisconsin automobiles, 1925: 528,917 (series).
SELECT value FROM gold_vehicle_registrations.registration_latest
WHERE geo_id = 'state:55' AND data_year = 1925 AND measure_id = 'fhwa_mv1:automobiles:total';

-- Wisconsin MV-1, newest year: 5,836,776 motor vehicles in 2024.
SELECT data_year, value FROM gold_vehicle_registrations.registration_latest
WHERE geo_id = 'state:55' AND measure_id = 'fhwa_mv1:all_motor_vehicles:total'
ORDER BY data_year DESC LIMIT 1;
```

Speed gate (under 500 ms):

```sql
BEGIN;
EXPLAIN ANALYZE
SELECT period_start, value FROM gold_vehicle_registrations.registration_latest
WHERE metric_key = 'wisdot_rpt28:auto' AND geo_id = 'state:55|county:025';
ROLLBACK;
```

## Size

Read on 2026-11-17: the 2025 Report 28 is 102 pages (about 2,200 printed
lines, about 7 seconds to parse). The reports for 2015 to 2022, 2024 and
2025 keep between 2,171 and 2,224 lines each, with none set aside. An MV-1
workbook is about 52 rows. A full
load is a few tens of thousands of figures per Report 28 year and under 1,000
per MV-1 year. The MV-1 series is one CSV of about 31,000 rows (about
1.3 MB), of which about 27,000 figures (1900-2014 and any year with no
workbook) are kept.
