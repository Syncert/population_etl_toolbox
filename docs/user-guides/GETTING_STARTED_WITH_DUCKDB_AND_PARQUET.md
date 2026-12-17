# Getting started with DuckDB and the Parquet export

A setup and working-patterns companion to
[`ANALYSING_THE_WAREHOUSE_WITH_DUCKDB.md`](ANALYSING_THE_WAREHOUSE_WITH_DUCKDB.md).
That guide holds the data rules, the first example queries and the
reference for every dataset
([`docs/warehouse/analytics-datasets.md`](../warehouse/analytics-datasets.md)).
This one covers the Windows install, a persistent analysis database, the
Python packages worth having, and code patterns for the analyses people
usually start with. Everything below is an example to adapt; no analysis is
done here.

What the export is: the gold layer as Parquet in `G:\warehouse_analytics`
(ADR-0016), read with the stack switched off. The first full run wrote 192
datasets plus ACS: about 10,000 files, 20.8 GB. The FBI county roll-up
datasets arrive with the next export after PR #418 is deployed.

## 1. Install on Windows

```powershell
winget install Python.Python.3.13
winget install DuckDB.cli            # the duckdb.exe shell (package id not checked here)

mkdir G:\warehouse_analytics\workspace   # skip if it exists
cd G:\warehouse_analytics\workspace
py -3.13 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

`requirements.txt` (section 2 gives the reason for each line):

```text
duckdb>=2.0.1,<3
polars>=1.0
pandas>=2.2
pyarrow>=17
altair>=5
plotly>=5
jupyterlab>=4
geopandas>=1.0
```

Use the DuckDB version the export used (2.0.1) or newer: the catalog is a
DuckDB database file, and an older library cannot open a newer file. The
Parquet files themselves open in any version.

Keep `requirements.txt` and your queries in a git repository of your own,
separate from this one. A lock file (`pip freeze > requirements.lock`)
fixes the versions a result was produced with.

## 2. Packages

| Package | Why it is on the list |
| --- | --- |
| `duckdb` | The query engine; reads the Parquet in place, with the catalog's views over it. |
| `polars` | Result frames that keep `DECIMAL` exact (`.pl()`), lazy scans of the folders, and window and group operations on frames after SQL. |
| `pandas` | The frame type that `altair`, `plotly` and most libraries accept. `.df()` turns `DECIMAL` into floats; use `.pl()` first where exactness matters. |
| `pyarrow` | The hand-off format between DuckDB, polars and pandas without copies, and a Parquet reader of its own. |
| `altair` | Declarative charts from a frame; time series and small multiples with a specification you can read back. |
| `plotly` | Interactive choropleths and hover detail where a county map or a zoomable series is wanted. |
| `jupyterlab` | Notebooks, the nearest thing to a Databricks notebook on a laptop. (`marimo` is the alternative if you want notebooks stored as plain `.py` files.) |
| `geopandas` | Reads Census boundary files and joins them to a result. The export holds no geometry, so shapes come from the Census cartographic boundary files, outside the warehouse. |
| `dbt-duckdb` (optional) | Only if derived tables become repeatable models with tests, the way the warehouse's own are. |
| `pytest` (optional) | A test on a derived query's row counts and keys, so a changed export fails loudly. |

## 3. Open the data

The folder layout, and why pandas and pyarrow must read with
`partitioning=None`, are in the first section of the main guide. Three ways
in, from lightest to most set up.

### 3.0 The workspace folder

Your own files live in `G:\warehouse_analytics\workspace`, one folder beside
`data\`, `manifest\` and `catalog\`, so the analyses sit with the data they
read. The export only writes `data\<source>\<dataset>`, `manifest\`,
`progress\`, `catalog\`, `current.json`, `scheduled_full.json` and
`superseded\`; it moves replaced files from `data\` to `superseded\` and
deletes nothing of its own (read from `target.py` and `export.py`, not tested
on the live folder). It does not scan or clean other folders. Two things to
keep in mind: a manual clean-up of the export root should skip `workspace\`,
and a later move of the export to a share (ADR-0016 rule 12) moves the
workspace with it. `python scaffold_analysis_workspace.py G:/warehouse_analytics/workspace`
(project library) creates the layout below, the example `.sql` files from
this guide in `examples\`, and the helper scripts, and never overwrites a
file that exists.

```text
G:\warehouse_analytics\workspace\
  analyses\                    one folder per question you investigate
    wi_income_and_wages\       a name that says the question
      README.md                the question, sources and snapshot_id used, coverage notes, result
      01_pull.sql              numbered .sql files, one step each
      02_derive.sql
      analysis.py              the Python for this question
      out\                     CSV, Parquet, HTML it produces (not in git)
  examples\                    the guide's example queries as .sql files
  notebooks\                   JupyterLab notebooks
  shapes\                      boundary files from the Census (not in git)
  tmp\                         DuckDB spill files (not in git)
  wh.py                        connect(): opens analysis.duckdb with the export attached
  run_sql.py                   runs a .sql file and prints or saves the result
  new_analysis.py              creates analyses\<name>\ from a template
  init.sql                     the same setup for the duckdb shell
  analysis.duckdb              your tables (not in git)
  requirements.txt, .gitignore, README.md
```

Keep what several analyses share (`wh.py`, helper functions) at the root, and
what belongs to one question in its own `analyses\<name>\` folder, so a
finished analysis can be read, rerun or deleted as a unit. Its `README.md`
records the `snapshot_id` and `exported_at` of the export it ran on (section
3.2) and the coverage note it printed.

Run `git init` in the workspace, then `git add .`; the `.gitignore` leaves out
the database, every `out\`, `shapes\`, `tmp\` and `.venv\`.

Naming: the export is attached as `wh` and made the default, so the guide's
queries run unchanged (`bls.observations`, `meta.freshness`). Your own tables
are in this file's database, `analysis`, and always written in full:
`analysis.mine.<table>`.

Start and run an analysis:

```powershell
python new_analysis.py wi_income_and_wages
python run_sql.py analyses\wi_income_and_wages\01_pull.sql --csv analyses\wi_income_and_wages\out\pull.csv
python analyses\wi_income_and_wages\analysis.py
```

### 3.1 The catalog from the shell

```powershell
pushd G:\warehouse_analytics
duckdb -readonly catalog\warehouse.duckdb
```

```duckdb
SHOW ALL TABLES;
DESCRIBE bls.observations;
```

### 3.2 A persistent analysis database

`catalog\warehouse.duckdb` is rebuilt by every export and is opened
read-only. Keep your own work in a separate file that attaches it, so your
tables survive a rebuild and nothing of yours sits in the export folder.

`init.sql` (read at shell start with `duckdb -init init.sql analysis.duckdb`):

```duckdb
SET file_search_path = 'G:/warehouse_analytics';   -- the catalog's views hold relative paths
SET temp_directory   = 'G:/warehouse_analytics/workspace/tmp';   -- spill files
SET memory_limit     = '24GB';                     -- leave room for the browser and notebook
ATTACH 'G:/warehouse_analytics/catalog/warehouse.duckdb' AS wh (READ_ONLY);
USE wh;                                            -- the guide's queries then run as written
```

With `USE wh` a dataset is `<source>.<dataset>`, for example
`bls.observations` (`wh.bls.observations` also works). Your own tables go in
this file's database, `analysis`, always by their full name:

```duckdb
CREATE SCHEMA IF NOT EXISTS analysis.mine;
CREATE OR REPLACE TABLE analysis.mine.wi_county_income AS
SELECT geo_id, county_name, value, margin_of_error
FROM census_acs.observations
WHERE dataset_code = 'acs5' AND vintage_year = 2023
  AND geo_level = 'COUNTY' AND state_fips = '55'
  AND metric_code = 'CENSUS_ACS:acs5:B19013_001';
```

A table you create is a copy at that moment. Record the export snapshot it
came from, so a later reader can tell:

```duckdb
CREATE OR REPLACE TABLE analysis.mine.provenance AS
SELECT 'analysis.mine.wi_county_income' AS table_name, snapshot_id, exported_at
FROM meta.freshness
WHERE source = 'census_acs' AND dataset = 'observations';
```

### 3.3 From Python

`wh.py` in the workspace root:

```python
"""One place that knows where the export is and how to open it."""

from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.as_posix()   # the export root: workspace\ sits inside it


def connect(memory_limit: str = "24GB") -> duckdb.DuckDBPyConnection:
    """analysis.duckdb (your tables) with the export attached as `wh` and made the default."""
    con = duckdb.connect(str(HERE / "analysis.duckdb"))
    con.execute(f"SET file_search_path = '{ROOT}'")
    con.execute(f"SET temp_directory = '{(HERE / 'tmp').as_posix()}'")
    con.execute(f"SET memory_limit = '{memory_limit}'")
    con.execute(f"ATTACH '{ROOT}/catalog/warehouse.duckdb' AS wh (READ_ONLY)")
    con.execute("USE wh")
    return con


def run_sql_file(path: str, con: duckdb.DuckDBPyConnection | None = None):
    """Run the last statement of a .sql file and return it as a relation."""
    con = con or connect()
    return con.sql(Path(path).read_text(encoding="utf-8"))
```

From a notebook in `notebooks\` or a script in `analyses\<name>\`, put the
workspace root on the path first, then import:

```python
import sys
from pathlib import Path

here = Path.cwd().resolve()
sys.path.insert(0, str(next(p for p in (here, *here.parents) if (p / "wh.py").exists())))
from wh import connect
```

`run_sql.py` in the workspace root runs a `.sql` file and prints or saves the result:

```python
"""python run_sql.py examples\\01_freshness.sql [--csv out.csv] [--parquet out.parquet]"""

import argparse
import sys
import time
from pathlib import Path

from wh import connect

parser = argparse.ArgumentParser()
parser.add_argument("sql_file")
parser.add_argument("--csv")
parser.add_argument("--parquet")
arguments = parser.parse_args()

con = connect()
started = time.perf_counter()
relation = con.sql(Path(arguments.sql_file).read_text(encoding="utf-8"))
if relation is None:  # a script of statements only (CREATE, COPY) returns nothing
    print(f"done in {time.perf_counter() - started:.1f}s")
    sys.exit(0)
if arguments.csv:
    relation.write_csv(arguments.csv)
if arguments.parquet:
    relation.write_parquet(arguments.parquet)
print(relation.limit(20).pl())
print(f"{time.perf_counter() - started:.1f}s")
```

```python
from wh import connect

con = connect()
freshness = con.sql("SELECT * FROM meta.freshness").pl()   # polars, DECIMAL stays exact
frame = con.sql("SELECT geo_id, value FROM bls.annual_averages WHERE year = 2023").df()  # pandas
table = con.sql("SELECT * FROM bls.series").to_arrow_table()   # pyarrow
```

Pass values with parameters, not string formatting (`con.sql(..., params=...)` returns a relation; `.pl()`, `.df()` and `.to_arrow_table()` read it):

```python
rows = con.sql(
    "SELECT geo_id, value FROM bls.annual_averages WHERE year = $year AND series_id = $series",
    params={"year": 2023, "series": "LAUCN550250000000003"},
).pl()
```

### 3.4 Without the catalog

Any dataset opens straight from its folder. This also builds one view per
dataset when the catalog file is missing or from a newer DuckDB:

```python
from pathlib import Path
import duckdb

root = Path("G:/warehouse_analytics/data")
con = duckdb.connect()
for dataset in sorted(root.glob("*/*")):
    con.execute(f'CREATE SCHEMA IF NOT EXISTS "{dataset.parent.name}"')
    con.execute(
        f'CREATE OR REPLACE VIEW "{dataset.parent.name}"."{dataset.name}" AS '
        f"SELECT * FROM read_parquet('{dataset.as_posix()}/**/*.parquet', hive_partitioning = true)"
    )
```

`data\` holds only the current files (replaced ones move to `superseded\`
after the pointer flips), so the glob reads the current snapshot. The
catalog names the exact files of the snapshot in `current.json`, which is
the safer route while an export is running.

## 4. Before the first query on a dataset

Three tables answer "what is this and how far can I trust its coverage".

**What was exported, and when.** `meta.freshness` has one row per dataset:
`kind` (`published` or `derived`), `rows`, `newest_period`, `source_watermark`,
`gold_published_at`, `exported_at`, `changed_in_snapshot`, `snapshot_id`.

```sql
SELECT source, dataset, kind, rows, newest_period, exported_at
FROM meta.freshness
WHERE source IN ('bls', 'bea', 'bls_qcew', 'dol_childcare', 'pep')
ORDER BY source, dataset;
```

**What a measure means.** `meta.metric_definitions` carries the definition,
unit, universe, caveat and review `status` for each metric code. A `draft`
status means the definition has not been reviewed. Sources that key by
`metric_key` publish their measures in `<source>.measures`.

```sql
SELECT metric_code, label, unit, universe, caveat, status
FROM meta.metric_definitions
WHERE label ILIKE '%income%'
ORDER BY metric_code;
```

**Who reported.** A figure without its coverage is half a statement. Count
the geographies that have a value against the ones that exist, and say so
beside any chart:

```sql
WITH expected AS (
    SELECT geo_id
    FROM glossary.geography
    WHERE geo_level = 'COUNTY' AND is_active AND state_fips = '55'
),
reported AS (
    SELECT DISTINCT geo_id
    FROM bea.observations
    WHERE metric_key = 'CAINC1:3' AND year = 2022 AND value IS NOT NULL
)
SELECT count(*) AS counties, count(reported.geo_id) AS with_a_figure
FROM expected
LEFT JOIN reported USING (geo_id);
```

The same check by year and `value_status`, for a series that may have gaps:

```sql
SELECT year, value_status, count(*) AS rows, count(value) AS with_a_figure
FROM bea.observations
WHERE metric_key = 'CAINC1:3' AND geo_id LIKE 'state:55|county:%'
GROUP BY ALL
ORDER BY ALL;
```

When a chart or table has gaps, the caption says "N of M counties report this
measure for this year", from a query like the first one. Do not fill the gaps.

## 5. Analysis patterns

Each pattern keeps the rules of the main guide: the figure is as published,
nothing is estimated down a level or forward a year, monthly stays monthly,
and anything you compute is labelled as yours.

### 5.1 Join two sources on `geo_id` and year

Join on `geo_id` and on the period columns each source has, and keep both
sources' period and status columns in the result so the reader sees what was
set side by side. This puts BEA per-capita personal income beside the QCEW
average weekly wage for the same county and calendar year (the QCEW row is
the annual measure for all industries and all ownerships):

```sql
SELECT inc.geo_id, inc.year,
       inc.value AS per_capita_personal_income_bea,
       inc.unit  AS income_unit,
       wage.value AS avg_weekly_wage_qcew,
       wage.unit  AS wage_unit,
       inc.value_status AS income_status,
       wage.value_status AS wage_status
FROM bea.observations AS inc
JOIN bls_qcew.observations AS wage
  ON wage.geo_id = inc.geo_id AND wage.year = inc.year
WHERE inc.metric_key = 'CAINC1:3'
  AND wage.metric_key = 'annual_avg_weekly_wage:10:0'
  AND inc.geo_id LIKE 'state:55|county:%'
  AND inc.year BETWEEN 2015 AND 2022
ORDER BY inc.geo_id, inc.year;
```

An inner join drops counties that one source lacks. Use `LEFT JOIN` from the
geography list (section 4) when the missing ones should show as missing.

### 5.2 A monthly series, kept monthly

Compare a month with the same month a year earlier by pairing dates, so a
gap in the series never silently pairs a month with the wrong one (a
`LAG(12)` does). This is the Dane County unemployment rate; the annual
figure BLS publishes is a separate dataset (`bls.annual_averages`), never an
average of these months:

```sql
WITH monthly AS (
    SELECT date_trunc('month', observation_date) AS month, value
    FROM bls.observations
    WHERE series_id = 'LAUCN550250000000003' AND value IS NOT NULL
)
SELECT cur.month,
       cur.value AS rate,
       prev.value AS rate_a_year_earlier,
       cur.value - prev.value AS change_in_points
FROM monthly AS cur
LEFT JOIN monthly AS prev ON prev.month = cur.month - INTERVAL 1 YEAR
ORDER BY cur.month;
```

Chart it with the gaps left as gaps:

```python
import altair as alt
from wh import connect

con = connect()
series = con.sql(
    """
    SELECT observation_date, value::DOUBLE AS rate
    FROM bls.observations
    WHERE series_id = $series
    """,
    params={"series": "LAUCN550250000000003"},
).df()

alt.Chart(series).mark_line().encode(
    x=alt.X("observation_date:T", title=None),
    y=alt.Y("rate:Q", title="Unemployment rate, percent (source: BLS LAUS)"),
)  # a missing month breaks the line; altair does not interpolate across it
```

A series with a seasonal-adjustment variant carries
`seasonal_adjustment_status`: filter on it, never mix the two in one line.

### 5.3 Revisions: first release against latest

`<dataset>_history` holds every release's figure. This shows how far a BEA
figure moved from its first publication to the latest, with the release
count beside it:

```sql
SELECT year,
       arg_min(value, release_date) AS first_release,
       arg_max(value, release_date) AS latest_release,
       count(DISTINCT release_key)  AS releases
FROM bea.observations_history
WHERE geo_id = 'state:55|county:025' AND metric_key = 'CAINC1:3'
GROUP BY year
ORDER BY year;
```

### 5.4 Shares and per-capita figures you derive

A share divides two figures from the same source and year. BEA transfer
receipts over personal income, county by county (the same pairing the site
shows as a share; `unit` must match on both sides). The two BEA tables come
from different releases, so both release keys are shown, and the share ends
at the last year of the older table (2022 in the first full export):

```sql
SELECT num.geo_id, num.year,
       num.value AS transfer_receipts,
       den.value AS personal_income,
       num.value / nullif(den.value, 0) AS share,           -- yours: derived, say so
       num.release_key AS transfer_receipts_release,
       den.release_key AS personal_income_release
FROM bea.observations AS num
JOIN bea.observations AS den
  ON den.geo_id = num.geo_id AND den.year = num.year
WHERE num.metric_key = 'CAINC35:1000'
  AND den.metric_key = 'CAINC1:1'
  AND num.unit = den.unit
  AND num.geo_id LIKE 'state:55|county:%'
ORDER BY num.geo_id, num.year;
```

A per-capita figure divides by a population. Find the population measure
first (the catalog prefixes the source, `CENSUS_PEP:POPESTIMATE`; `pep.estimates.metric_code` holds the bare `POPESTIMATE`), then match the year, and keep the population beside the result:

```sql
SELECT metric_code, metric_display_name, units, valid_time_grains
FROM glossary.metric_catalog
WHERE source_code = 'CENSUS_PEP' AND metric_code ILIKE '%POP%'
ORDER BY metric_code;
```

```sql
SELECT t.geo_id, t.year,
       t.value * 1000 AS transfer_receipts_dollars,     -- CAINC35 is in thousands of dollars (bea.measures.unit)
       p.value        AS population,
       t.value * 1000 / p.value AS dollars_per_resident -- derived by you
FROM bea.observations AS t
JOIN pep.estimates AS p
  ON p.geo_id = t.geo_id AND p.observation_year = t.year AND p.metric_code = 'POPESTIMATE'
WHERE t.metric_key = 'CAINC35:1000' AND t.geo_id LIKE 'state:55|county:%'
ORDER BY t.geo_id, t.year;
```

Only the years both sources have appear. The site's own approved pairings,
and why a per-capita figure over total population is not always right for a
measure, are in ADR-0009 and `docs/semantics/derived_ratios.json`.

### 5.5 Minutes of work

The site's minutes-of-work figure divides a price by the hourly wage implied
by the QCEW average weekly wage, over a 40-hour week:

`minutes = price ÷ (weekly wage ÷ 40) × 60`

Show the price, the wage and the formula beside the result. For county
childcare, the price and the wage are the same county and the same year:

```sql
SELECT care.geo_id, care.county_name, care.year, care.care_type, care.age_group,
       care.value AS weekly_price_dollars,
       wage.value AS avg_weekly_wage_dollars,
       care.value / (wage.value / 40) * 60 AS minutes_of_work   -- derived: price ÷ (weekly wage ÷ 40 h) × 60
FROM dol_childcare.observations AS care
JOIN bls_qcew.observations AS wage
  ON wage.geo_id = care.geo_id AND wage.year = care.year
WHERE care.metric_key = 'center_infant'
  AND wage.metric_key = 'annual_avg_weekly_wage:10:0'
  AND care.value IS NOT NULL AND wage.value > 0
  AND care.geo_id = 'state:55|county:025'
ORDER BY care.year;
```

Check the `price_basis` column of the childcare rows before quoting a year:
`surveyed` and `surveyed_with_fill` come from that year's survey,
`between_surveys` and `modelled_from_state` are the Women's Bureau's own
estimates. Do not use `imputed` for this: it is also true when a surveyed
daily or monthly price was only converted to a weekly one. The site flags
imputed prices with their reasons. A price from one program and a
wage from another that are not the same year are a different calculation,
the site's newest-wage rule (ADR-0009 amendment, 2026-11-06). If you use
it, say which year the wage is from.

### 5.6 Map-ready exports

The export has no shapes. A map needs a frame keyed by the county FIPS code
(`state_fips || county_fips`, five digits) and a boundary file. Class the
values in quantile bands and carry the count of counties without a figure:

```sql
SELECT state_fips || county_fips AS geoid, county_name, value, margin_of_error,
       CASE WHEN value IS NULL THEN NULL
            ELSE ntile(5) OVER (PARTITION BY value IS NULL ORDER BY value) END AS quintile
FROM census_acs.observations
WHERE dataset_code = 'acs5' AND vintage_year = 2023 AND geo_level = 'COUNTY'
  AND metric_code = 'CENSUS_ACS:acs5:B19013_001'
ORDER BY geoid;
```

Join to boundaries with geopandas and draw with plotly:

```python
import geopandas as gpd
import plotly.express as px
from wh import connect

con = connect()
values = con.sql(
    """
    SELECT regexp_replace(geo_id, '^state:(\\d+)\\|county:(\\d+)$', '\\1\\2') AS GEOID,
           county_name, value::DOUBLE AS value, margin_of_error::DOUBLE AS margin_of_error
    FROM analysis.mine.wi_county_income
    """
).df()                                                               # built in section 3.2

# Census cartographic boundary file for the county vintage you want:
# https://www.census.gov/geographies/mapping-files/time-series/geo/cartographic-boundary.html
counties = gpd.read_file("G:/warehouse_analytics/workspace/shapes/cb_2023_us_county_500k.zip")
counties = counties[counties["STATEFP"] == "55"]

merged = counties.merge(values, on="GEOID", how="left").set_index("GEOID")
# left join: a county with no figure stays on the map and is drawn as missing

fig = px.choropleth(
    merged, geojson=merged.geometry.__geo_interface__, locations=merged.index, color="value"
)
fig.update_geos(fitbounds="locations", visible=False)
fig.write_html("G:/warehouse_analytics/workspace/out/wi_county_income.html")
```

A map is a join on `geo_id`, so check the boundary vintage against
`glossary.geography.boundary_vintage` (county boundaries change; the 2022
Connecticut planning regions are an example). To hand the frame to another
tool, write it out:

```python
con.execute("COPY (SELECT * FROM analysis.mine.wi_county_income) TO 'G:/warehouse_analytics/workspace/out/wi_county_income.csv' (HEADER)")
con.execute("COPY (SELECT * FROM analysis.mine.wi_county_income) TO 'G:/warehouse_analytics/workspace/out/wi_county_income.parquet' (FORMAT parquet)")
```

### 5.7 Keep derived work reproducible

- Put each analysis in a `.sql` file or a notebook with the query visible,
  and write its result with `CREATE OR REPLACE TABLE analysis.mine....` so a rerun
  replaces rather than appends.
- Store `snapshot_id` and `exported_at` with the result (section 3.2) and
  print them under any chart.
- A row-count and key-uniqueness check on a result table, as a `pytest`
  test over `analysis.mine.*`, tells you when a new export changed its shape.

## 6. Working with 20 GB on one drive

- **Filter on the partition columns** the dataset reference lists under
  "Files cut by". For ACS: `dataset_code`, `vintage_year`, `geo_level`,
  `state_fips`. `census_acs.observations` holds about 2.6 billion rows;
  `SELECT *` from it with no filter reads all of it.
- **Look at the plan** before a long query: `EXPLAIN ANALYZE SELECT ...`
  shows the files and rows read.
- **Select columns** you need; Parquet reads only those.
- **Materialise what you reuse**: a `CREATE TABLE analysis.mine.x AS ...` of a
  filtered slice is read from your local database afterwards.
- `.df()` and `.pl()` load the whole result into memory. Aggregate or limit
  in SQL first.
- DuckDB spills to `temp_directory`; keep it on a drive with free space.

## 7. What has been checked

The SQL blocks in this guide are run by the unit suite
(`tests/unit/analytics_export/test_guide.py`) against empty tables that have
every dataset's real columns and types, so a renamed or removed column fails
CI. The Python blocks are parsed there, not run. The metric keys
(`CAINC1:3`, `CAINC35:1000`, `annual_avg_weekly_wage:10:0`, `center_infant`)
are the keys the loaders write, as the export holds them; the source prefix
in `docs/semantics/derived_ratios.json` (`BEA:CAINC1:3`) is not part of the
`metric_key` column. Whether each is loaded for the years in a query is a
question for the data.

The workspace scaffold, `wh.py`, `run_sql.py` and `new_analysis.py` were run on synthetic Parquet with DuckDB 2.0.1 (attach, `USE wh`, a file with several statements, a CSV write); the `G:` paths were not.

Not checked: any query on real rows, any timing, the `winget` package ids,
the Census boundary file name, and the plotting code. The library file
`CHECK_DUCKDB_GUIDE_ON_REAL_DATA.py` runs every SQL block of both guides
against `G:\warehouse_analytics` read-only (needs only `pip install duckdb`)
and prints status, seconds and the first rows of each. Until it has run,
treat the patterns above as examples to read, not results.
