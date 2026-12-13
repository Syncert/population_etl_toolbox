# Analysing the warehouse with DuckDB

How to query the Parquet export of the gold layer (ADR-0016) from DuckDB,
Python or any Parquet reader, with the warehouse stack switched off.

| You want | Read |
| --- | --- |
| Installing on Windows, a persistent analysis database, Python packages, analysis patterns | [`GETTING_STARTED_WITH_DUCKDB_AND_PARQUET.md`](GETTING_STARTED_WITH_DUCKDB_AND_PARQUET.md) |
| What datasets exist, their columns and types | [`docs/warehouse/analytics-datasets.md`](../warehouse/analytics-datasets.md) (generated, always matches the export registry) |
| Where each source comes from, its years and geographic levels | [`docs/warehouse/data-sources.md`](../warehouse/data-sources.md) |
| What a measure means | `meta.metric_definitions` in the catalog (below) |
| Which measures a source publishes, their units and levels | `glossary.metric_catalog` and each source's `measures` dataset |
| How fresh the copy is | `meta.freshness` |
| Running, resuming or moving the export | [`GOLD_EXPORTS_TO_PARQUET_FOR_ANALYSIS_PLAN.md`](../plans/in_progress/GOLD_EXPORTS_TO_PARQUET_FOR_ANALYSIS_PLAN.md) |

The example queries in this guide are run by the unit suite against empty
tables with every dataset's real columns
(`tests/unit/analytics_export/test_guide.py`), so a name or column that no
longer exists fails CI. They have not been timed on the full export.

## 1. Open it

The export root holds:

```text
G:\warehouse_analytics\
  data\<source>\<dataset>\...\*.parquet   the files (partition columns are folder names and are inside the files)
  manifest\                               one JSON manifest per snapshot: every file, its SHA-256, the column types
  current.json                            names the current snapshot
  catalog\warehouse.duckdb                views over the current snapshot + meta tables
  superseded\                             replaced files, kept until the operator deletes them
```

From a terminal, open the catalog from the root folder, read-only:

```text
pushd G:\warehouse_analytics
duckdb -readonly catalog\warehouse.duckdb
```

From Python:

```python
import duckdb

con = duckdb.connect("G:/warehouse_analytics/catalog/warehouse.duckdb", read_only=True)
con.execute("SET file_search_path = 'G:/warehouse_analytics'")  # views hold relative paths
con.execute("SET temp_directory = 'C:/temp/duckdb'")             # keep spill files local
df = con.sql("SELECT * FROM meta.freshness").pl()                # .df() for pandas
```

A dataset is the view `<source>.<dataset>`, for example
`census_acs.observations`. `SHOW ALL TABLES;` lists them all, and
`DESCRIBE census_acs.observations;` its columns.

Without the catalog, any reader can open a dataset's folder. pandas and
pyarrow must not parse the folder names (the columns are in the files, and
folder parsing reads the state code `01` as the number 1):

```python
pl.scan_parquet("G:/warehouse_analytics/data/census_acs/observations/**/*.parquet",
                hive_partitioning=True)
pd.read_parquet("G:/warehouse_analytics/data/census_acs/observations",
                partitioning=None, dtype_backend="pyarrow")
```

pandas keeps exact decimals only with `dtype_backend="pyarrow"`.

## 2. Rules the figures follow

These are the site's data rules. They arrive with the files.

| Rule | What it means in a query |
| --- | --- |
| **Null is missing, never zero.** | `SUM` adds what was published. Count nulls on purpose; a `value_status` column says why a value is absent. |
| **True to source.** | A figure is what the publisher printed, including known discrepancies. Status, annotation and note columns sit in the same row: read them. |
| **No extrapolation.** | Nothing is estimated down to a finer level, scaled forward to a newer year, or rolled from monthly to annual. If your analysis does one of these, the result is your derived figure and should say so. |
| **Derived is labelled.** | `meta.freshness.kind` is `published` or `derived`; a derived dataset names the review (`reviewed_by`) that approved its method. Your own ratios are derived too. |
| **Newest or every release.** | `<dataset>` holds the newest figure for each period (what the site shows). `<dataset>_history` holds every release's figure, so a period can appear more than once: filter on the release column. |
| **Survey estimates carry a margin.** | ACS values come with `margin_of_error` (90 percent). Two estimates differ only where their intervals do not overlap. |
| **Not everything is here.** | The 2000, 2010 and 2020 religion studies are held until ASARB gives permission (no row has `study_year >= 2000`). Boundaries (geometry) are not exported. Derived views that were never reviewed are not exported. |
| **Sharing.** | `meta.freshness.sharing` says whether a dataset's files may be passed on. Analysis on your own machine is always fine. |

Conventions that trip people up:

- **Geography ids** look like `state:55|county:025` and are the same across
  sources: join on `geo_id`, never on names. `glossary.geography` lists every
  id with its names.
- **Geographic levels are upper case** where a source serves the shared
  vocabulary: `NATIONAL`, `STATE`, `COUNTY`, `METRO`, `PLACE`, `TRACT`. Some
  sources keep their own; check with `SELECT DISTINCT geo_level`.
- **Column names differ by source.** ACS has `metric_code`, BEA has
  `metric_key` and `year`, BLS has `series_id`. The dataset reference lists
  every dataset's columns.
- **Arrays and JSON are text**, as Postgres prints them: `valid_geo_grains`
  reads `{COUNTY,STATE}`. Use `string_split(trim(x, '{}'), ',')` for a list.
- **Filter on the partition columns** ("Files cut by" in the reference) to
  read only the files you need. For ACS that is `dataset_code`,
  `vintage_year`, `geo_level` and `state_fips`.

## 3. Example queries

How fresh is each dataset's copy?

```sql
SELECT source, dataset, kind, rows, newest_period, gold_published_at, exported_at
FROM meta.freshness
ORDER BY source, dataset;
```

Which measures does a source publish, and what do they mean? A `draft`
status means the definition has not been reviewed yet.

```sql
SELECT c.metric_code, c.metric_display_name, c.units, c.valid_geo_grains,
       c.freshness_state, d.definition, d.caveat, d.status
FROM glossary.metric_catalog AS c
LEFT JOIN meta.metric_definitions AS d USING (metric_code)
WHERE c.source_code = 'CENSUS_ACS'
  AND c.metric_display_name ILIKE '%median household income%'
ORDER BY c.metric_code;
```

Find a place's id:

```sql
SELECT geo_id, geo_level, geo_name, state_name
FROM glossary.geography
WHERE state_fips = '55' AND geo_level = 'COUNTY' AND county_name ILIKE 'Dane%';
```

One measure for every Wisconsin county, newest 5-year release, with its
margin of error:

```sql
SELECT geo_id, county_name, value, margin_of_error, value_status
FROM census_acs.observations
WHERE dataset_code = 'acs5' AND vintage_year = 2023
  AND geo_level = 'COUNTY' AND state_fips = '55'
  AND metric_code = 'CENSUS_ACS:acs5:B19013_001'
ORDER BY value DESC NULLS LAST;
```

Change between two 5-year releases that share no survey years, with both
figures and both margins, and whether the intervals overlap:

```sql
SELECT a.geo_id, a.county_name,
       a.value AS income_2013, a.margin_of_error AS moe_2013,
       b.value AS income_2023, b.margin_of_error AS moe_2023,
       b.value - a.value AS change,
       abs(b.value - a.value) > a.margin_of_error + b.margin_of_error AS intervals_apart
FROM census_acs.observations AS a
JOIN census_acs.observations AS b USING (geo_id, metric_code, dataset_code, geo_level)
WHERE a.metric_code = 'CENSUS_ACS:acs5:B19013_001' AND a.dataset_code = 'acs5'
  AND a.geo_level = 'COUNTY' AND a.state_fips = '55'
  AND a.vintage_year = 2013 AND b.vintage_year = 2023
  AND a.value IS NOT NULL AND b.value IS NOT NULL
ORDER BY change DESC;
```

Two sources side by side on `geo_id`: the BLS annual unemployment rate
(LAUS county series ending `03`) beside ACS median household income. Each
figure keeps its own source and period; nothing is combined.

```sql
SELECT acs.geo_id, acs.county_name,
       acs.value AS median_household_income_acs5_2019_2023,
       laus.value AS unemployment_rate_2023
FROM census_acs.observations AS acs
LEFT JOIN bls.annual_averages AS laus
  ON laus.geo_id = acs.geo_id
 AND laus.year = 2023
 AND laus.series_id LIKE 'LAUCN55%03'
WHERE acs.dataset_code = 'acs5' AND acs.vintage_year = 2023
  AND acs.geo_level = 'COUNTY' AND acs.state_fips = '55'
  AND acs.metric_code = 'CENSUS_ACS:acs5:B19013_001'
ORDER BY acs.county_name;
```

How a published figure was revised: every BEA release of Dane County's
per-capita personal income (CAINC1 line 3).

```sql
SELECT year, release_key, release_date, value, value_status
FROM bea.observations_history
WHERE geo_id = 'state:55|county:025' AND table_code = 'CAINC1' AND line_code = '3'
ORDER BY year, release_date;
```

The metric codes, series ids and line codes above are real publisher codes;
whether a given year is loaded is what `meta.freshness` and the data answer.

## 4. Keeping this guide true

- The dataset reference is generated: after a registry entry or gold column
  changes, run `python -m scripts.analytics_guide`. The unit suite fails
  until the committed file matches.
- `meta.metric_definitions` is read from
  `docs/semantics/metric_definitions.json` each time the catalog is built.
- A new query here must run in `test_guide.py`; it runs every `sql` block in
  this file.
