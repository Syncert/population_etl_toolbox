# Operating the religion census pipeline

The `religion_census_ingest` DAG captures and publishes the Religious
Congregations and Membership studies: church congregations, members and
adherents of every reporting religious body, by county and state (and the
nation in 2020), for 1952, 1971, 1980, 1990, 2000, 2010 and 2020. No key.

- 1952-2010: ARDA's county and state Stata files and description-only
  codebooks, served from OSF (`https://osf.io/download/<id>`).
- 2020: ASARB's own two workbooks from `usreligioncensus.org`
  (`2020_USRC_Summaries.xlsx`, `2020_USRC_Group_Detail.xlsx`). ARDA's 2020
  Stata files are not used: their rates are labelled per 1,000 but hold
  per-100 values, and the state file's national row is empty.

Every request is a plain GET with the toolbox's own client identity, one
second apart. A refusal is reported and the run fails. It is never worked
around.

## What is served

| Study | Served on the site and API |
| --- | --- |
| 1952, 1971, 1980, 1990 | Yes |
| 2000, 2010, 2020 | No: loaded into silver only, until ASARB grants permission to repost |

ASARB's terms say "no redistribution or reposting without permission".
Nick decided on 2026-12-03 to load now and publish after permission. When
permission is recorded, change that study's `publication` to `SERVED` in
`religion_census/registry.py`, merge, deploy, and run the DAG once: the
reference upsert flips `silver_religion_census.study.publication` and the
gold views start serving it. Then trigger `glossary_harvest`.

## How a run reads

One run is one release: all 26 registered files, each committed before
anything parses it. A body that is not the registered kind (a Stata format
114/115 file, a codebook opening `Data File:`, an OOXML workbook) is refused
before it is stored. A release whose every file repeats the published
release's bytes under the same parser contract is `unchanged` and writes
nothing (CHURN RULE). Otherwise a figure is written only when its published
text changed.

- Each Stata variable is classified from its full codebook label (the
  `.dta` cuts labels at 80 characters). A codebook that does not list the
  file's variables in the same order sets the whole file aside and the
  release is `quarantined`: nothing is published.
- Each study keeps its own group codes and names. Groups are not joined
  across studies.
- A group's figures in an area are kept only when one of them is published
  and non-zero. An empty 2020 adherent cell (a group that reported
  congregations only) is `not_reported`, never zero.
- ASARB's `Totals` rows are not areas. The 2020 national figures come from
  the national summary as published.

## First run

The DAG has no schedule. It arrives paused:

```text
airflow dags unpause religion_census_ingest
airflow dags trigger religion_census_ingest
airflow dags trigger glossary_harvest
```

After a parser contract change, a plain run captures and parses again,
because the unchanged check compares the contract.

## Checks after a run

```sql
SELECT status, area_row_count, figure_count, changed_value_count, published_at
FROM control.religion_census_release ORDER BY created_at DESC LIMIT 5;

SELECT study_key, publication, group_count, adherent_group_count
FROM silver_religion_census.study ORDER BY study_key;

SELECT error_code, count(*) FROM silver_religion_census.quarantine GROUP BY 1;

SELECT study_key, geography_status, count(*)
FROM silver_religion_census.area GROUP BY 1, 2 ORDER BY 1, 2;

-- Dane County: 99,758 members in 1952; adherents 170,694 (1971),
-- 176,944 (1980), 203,300 (1990).
SELECT study_year, measure_id, value FROM gold_religion_census.observation_latest
WHERE geo_id = 'state:55|county:025' AND group_key = 'ALL'
  AND measure_id IN ('members', 'adherents') ORDER BY 1, 2;

-- Nothing from a held study is in gold.
SELECT count(*) FROM gold_religion_census.observation_revision WHERE study_year >= 2000;
```

Speed gate (under 500 ms):

```sql
BEGIN;
EXPLAIN ANALYZE
SELECT period_start, value FROM gold_religion_census.observation_latest
WHERE metric_key = 'religion:adherents:all' AND measure_id = 'adherents'
  AND geo_id = 'state:55|county:025';
ROLLBACK;
```

## Size

The 26 files are about 45 MB. Parsing the real files gives about 1.47
million figures in all (2020 alone about 370,000). At the measured ~1,300
bytes per silver fact that is roughly 2 GB. Measure it after the first load.
