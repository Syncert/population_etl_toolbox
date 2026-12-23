# Operating the HealthCare.gov plan premium pipeline

The `cms_marketplace_ingest` DAG loads what health plans on HealthCare.gov
cost in each county, by age and plan year, from the plan landscape files of
the Centers for Medicare & Medicaid Services (CMS). Values are served by
`/api/v1/observations`.

**These are listed premiums, before any tax credit.** What buyers paid after
the credit is a different CMS product and is not in this pipeline.

## What is registered

`src/data_ingestion_toolbox/cms_marketplace/registry.py` names 19 files for
plan years 2014 to 2027, all under `https://data.healthcare.gov/datafile/`.
No credential is needed. One file covers every HealthCare.gov state of a year;
in 2014 and 2015 CMS posted a few states on their own (ID, NM, NV, OR).

States that run their own exchange are not in the files. There were 21 with
the District of Columbia in 2026, California, New York and Pennsylvania among
them. `gold_cms_marketplace.state_coverage` lists every state and year.

| Metric | What it is |
| --- | --- |
| `lowest_bronze_premium:age_N`, `lowest_silver_premium:age_N`, `lowest_gold_premium:age_N` | The lowest listed monthly premium of that metal level. Expanded bronze counts as bronze. |
| `second_lowest_silver_premium:age_N` | The listed premium of the silver plan ranked second-lowest |
| `second_lowest_silver_ehb_premium:age_N` | The part of that premium that pays for essential health benefits, from 2016. Tax credits are figured from it. |
| `second_lowest_silver_medical_deductible`, `second_lowest_silver_out_of_pocket_maximum` | That plan's yearly amounts for one person, ranked at age 40 |
| `issuers`, `plans` | How many insurers and plans the county lists |

`N` is 21, 27, 30, 40, 50 or 60.

## How the second-lowest silver plan is chosen

CMS ranks silver plans by the part of the premium that pays for essential
health benefits. The files state that part from plan year 2016, and the loader
ranks by it. The 2014 and 2015 files do not state it, so those two years rank
by the listed premium and can name a different plan than CMS did.

Checked on 2026-12-23: 18 of the 19 complete files were read on OFFICE_LAB, and
the figures compared with the county tables CMS published in 2025 ("QHP
premiums and choice"). Those tables cover 63 counties. The numbers below are
county-years that agree to the cent. Plan year 2017 is not in them: its file
was refused in that run, for the repeated rows described further down.

| Figure | 2014 and 2015 | 2016, 2018 to 2025 |
| --- | --- | --- |
| Lowest bronze premium at 40 | 117 of 119 | 548 of 549 |
| Lowest silver premium at 40 | 116 of 119 | 548 of 549 |
| Lowest gold premium at 40 | 116 of 119 | 548 of 549 |
| Second-lowest silver at 40 | 73 of 119 | 509 of 549 |
| Number of insurers | 80 of 119 | 541 of 549 |

- **Second-lowest silver in 2014 and 2015 is not CMS's benchmark.** It differs
  by up to $59 a month at age 40. From 2016 the differences are 40 cents or
  less, except Cumberland County, Maine, in 2016 ($3.48).
- One county-year of the 549, Polk County, Iowa, in 2018, has no second-lowest
  silver figure here because the file lists one silver plan. CMS's table gives
  a figure for it.
- The lowest-premium differences are Cumberland County, Maine, in 2016 and
  Davidson, Knox and Shelby counties, Tennessee, in 2015. The files are served
  as published; why the two CMS products differ is not known.

## Other limits of the files

- A plan is listed in a county when it is sold in any part of it. Two homes in
  one county can have different plans.
- Where a county has several rating areas, CMS lists the premiums of the most
  populous one (Alaska, and Nebraska in 2014).
- Premiums are for one adult who does not use tobacco.

## Schedule, first load and resuming

The DAG runs at 15:00 UTC on the 11th of each month. Each run reads the newest
two plan years, because CMS corrects them, and every year of which a file was
never published. A first run therefore reads all 19 files, and a first run
that is stopped goes on next time with the years it had not finished.
`{"history": true}` re-reads every year.

Files are read one at a time through the one-slot `cms_marketplace_files`
pool. Create it if deployment has not:

```text
airflow pools set cms_marketplace_files 1 "HealthCare.gov plan landscape workbooks (serialized)"
```

A read whose bytes repeat the last published file is recorded `unchanged` and
stores nothing.

## When a file is refused

A file is refused whole, and nothing of it is served, when a row cannot be
read, a column is missing, or its rows do not add up to the record count CMS
prints in the first row (2019, and 2022 on). The lowest premium of a list with
a plan missing may be the wrong plan's, so no part of such a file is used.

The 2017 file lists 200 plans twice in the same county (168 rows in Montana, 32
in Maine). The two rows agree in everything the loader reads and differ, if at
all, in how drug copays are written. Such a plan is counted once. A plan
listed twice with a different premium, deductible or insurer refuses the file.

```sql
SELECT file.plan_year, file.file_scope, entry.source_row_index,
       entry.error_code, entry.error_summary
FROM control.cms_marketplace_file AS file
JOIN silver_cms_marketplace.quarantine AS entry ON entry.run_id = file.run_id
ORDER BY file.created_at DESC, entry.source_row_index;
```

Row 0 describes the file. The next scheduled run asks for a refused year
again. `DQ-MARKET-003` fails while the newest read of any file is refused or
unfinished.

## Counties that were not placed

Files before plan year 2017 name a county without a code. The loader matches
the name within its state, exactly apart from case, spacing and punctuation.
Ten names the 2014 file misspells or shortens, such as `MANASSUS CITY`, are
listed in `places.py`; `county_match` is `source_spelling` for those.
`DQ-MARKET-004` counts the ones it could not place; their figures stay in the
captured file and are not served.

```sql
SELECT listing.plan_year, listing.state_code, listing.county_name,
       listing.geography_status
FROM silver_cms_marketplace.county_listing AS listing
JOIN gold_cms_marketplace.file_latest AS file ON file.run_id = listing.run_id
WHERE listing.geography_status <> 'resolved'
ORDER BY 1, 2, 3;
```

## Adding a plan year

CMS posts the next year's file each autumn. Add it to `LANDSCAPE_FILES`, run
`pytest tests/external/test_cms_marketplace_source_contracts.py`, and deploy.
The next scheduled run loads it.
