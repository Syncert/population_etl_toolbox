# Injury deaths pipeline operations (CDC suicide, homicide and firearm deaths)

The `cdc_injury_deaths_ingest` DAG loads death counts and rates from the
Centers for Disease Control and Prevention's "Mapping Injury, Overdose, and
Violence" datasets on data.cdc.gov, built from National Vital Statistics
System death certificates. No credential is needed.

## What is loaded

| Measure (count / rate per 100,000) | CDC intent | What it counts |
| --- | --- | --- |
| `suicide_deaths` / `suicide_death_rate` | `All_Suicide` | suicide by any method |
| `homicide_deaths` / `homicide_death_rate` | `All_Homicide` | homicide by any method |
| `firearm_deaths` / `firearm_death_rate` | `FA_Deaths` | any firearm injury: suicide, homicide, unintentional, legal intervention, undetermined |
| `firearm_suicide_deaths` / `firearm_suicide_death_rate` | `FA_Suicide` | firearm suicide |
| `firearm_homicide_deaths` / `firearm_homicide_death_rate` | `FA_Homicide` | firearm homicide |

**The measures overlap and are not to be added together.** Firearm deaths
include firearm suicides and firearm homicides; suicides include firearm
suicides. `DQ-INJURY-005` warns if a part is ever larger than its total.

| Dataset | Places | Periods |
| --- | --- | --- |
| County `psx4-wq38` (131,934 rows on 2026-12-24) | 3,142 counties | calendar years 2019-2024, the latest trailing twelve months |
| State `fpsi-y8tj` (2,142 rows) | 50 states and DC | the same |
| National `t6u2-f84c` (592 rows) | the nation | months from January 2019, years 2019-2025, the latest trailing twelve months |

Drug overdose rows (`Drug_OD`) are in the same files. They were not asked
for: they stay in the captured pages and are counted as set aside.

The census-tract dataset (`4day-mt2f`) is not read: it groups neighbouring
tracts until each group has 10,000 people, so its rows are not tracts.

## How withheld and modeled figures are kept

Nothing is estimated here and no withheld figure becomes a number.

| CDC writes | Served as |
| --- | --- |
| count `1-9` | `missing`, `suppressed`, text `1-9` (never zero) |
| count `10-50` (25 county figures on 2026-12-24) | `missing`, `range_only`, the range as text |
| county `rate_m = 1` (the rate came from CDC's Bayesian model, used where a county has 1 to 9 deaths) | `missing`, `modeled`, text `rate_m=1`. The model's number is not stored in silver or gold; a CHECK constraint refuses it. The captured page still holds it |
| rate `-999` (CDC: unstable rate) | `missing`, `unstable` |
| count `0` | the number 0 |

The state file has no model flag. Every state row with a count of 1 to 9 has
rate -999 (checked on all 2,142 rows), so no state rate is a model's figure.
National counts are all whole numbers.

**National monthly rates are at a yearly pace.** CDC states the January 2019
homicide rate as 5.6 per 100,000 from 1,574 deaths, which is the month's
deaths scaled to a full year. They are served as CDC states them.

**Recent periods are provisional.** CDC's `data_as_of` is served with each
figure: the years were last analysed 2026-05-14 (county) or 2026-06-22 (state
and nation), the trailing twelve months 2026-12-07. CDC certifies a year as
final once a year.

## Schedule, reads and repeats

The DAG runs at 16:00 UTC on the 22nd of each month and reads county, state
and nation in turn through the one-slot `cdc_injury_deaths_files` pool:

```text
airflow pools set cdc_injury_deaths_files 1 "CDC injury death datasets on data.cdc.gov (serialized)"
```

Each read asks first for the dataset's view document. When its
`rowsUpdatedAt` and the parser contract equal the last published read (and
that read left no place unmapped), the read is recorded `unchanged` and no page
is asked for. Otherwise the rows are read 50,000 at a time from the SODA 2.1
resource address (`/resource/<id>.json`, ordered by `:id`), each page a
committed capture; county is 3 pages of up to 19 MB of JSON. The view is read
again at the end: a dataset CDC updated during the read is refused
(`changed_during_read`) and read again next run.

CDC rewrites every row each month, but most figures repeat. Only figures that
are new, or whose text changed since the newest published figure, are stored;
a changed figure is a second revision beside the first.

The whole-file CSV export (`/api/views/<id>/rows.csv`) answers HTTP 410 since
December 2026 (Socrata removed SODA 1). SODA 2.1 has no announced end date
and needs no key.

## First load

Unpause `cdc_injury_deaths_ingest` after the shared geography loads and
trigger it. A first run makes 11 requests (a view document before and after
each dataset's pages; county is 3 pages, state and nation 1 each), reads about
52 MB of JSON, and stores about 220,000 county, 3,600 state and 1,000 national
figures (counted on the 2026-12-24 rows).

Check it:

```sql
SELECT dataset_level, status, row_count, set_aside_count, figure_count, stored_count
FROM control.cdc_injury_deaths_snapshot ORDER BY created_at DESC LIMIT 3;

SELECT period_type, period_start, value, value_source, missing_reason
FROM gold_cdc_injury_deaths.observation_latest
WHERE metric_key = 'suicide_deaths' AND geo_id = 'state:55|county:025'
ORDER BY period_start;  -- 2022: 93; 2024: 87; trailing 12 months to July 2026: 67
```

Then trigger `glossary_harvest` (a new publisher).

## When a read is refused

A read is refused whole when a row's intent, period, place code, count, rate
or model flag is not as registered, or a row repeats. `DQ-INJURY-003` fails
while the newest read of a dataset is refused or unfinished; the next
scheduled run reads it again.

```sql
SELECT snapshot.dataset_level, entry.error_code, entry.error_summary
FROM control.cdc_injury_deaths_snapshot AS snapshot
JOIN silver_cdc_injury_deaths.quarantine AS entry ON entry.run_id = snapshot.run_id
ORDER BY snapshot.created_at DESC;
```

`DQ-INJURY-004` warns for a county or state that is not in the shared
geography; its figures are kept in the capture and not served.
