# Operating the Marketplace premium and enrollment pipeline

The `cms_marketplace_ingest` DAG loads what health plans on HealthCare.gov
cost in each county, by age and plan year, from the plan landscape files of
the Centers for Medicare & Medicaid Services (CMS). Values are served by
`/api/v1/observations`.

It also loads what the people who bought a plan paid, before and after the
premium tax credit, from CMS's Open Enrollment Period Public Use Files.

**Listed premiums and paid premiums are different measures.** A listed premium
is one plan's price for one adult of a stated age. A paid premium is an average
over everyone who selected a plan, of every age and plan. Do not subtract one
from the other.

## What is registered

`src/data_ingestion_toolbox/cms_marketplace/registry.py` names 41 files: 19
plan files and 22 open enrollment files.

### Plan files

19 files for plan years 2014 to 2027, all under `https://data.healthcare.gov/datafile/`.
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

### Open enrollment files

One file by county for each year from 2015 to 2026 and one by state from 2017
to 2026, under `https://www.cms.gov`. No credential is needed.

| Metric | What it is | County from | State and nation from |
| --- | --- | --- | --- |
| `plan_selections` | People who selected a plan, or were re-enrolled | 2015 | 2017 |
| `consumers_with_tax_credit` | Those with an advance premium tax credit | 2015 | 2017 |
| `average_premium` | Average monthly premium per person before credits | 2018 | 2017 |
| `average_premium_after_tax_credit` | The same after credits, over everyone | 2018 | 2017 |
| `average_tax_credit` | Average monthly credit of people who receive one | 2017 | 2017 |
| `average_premium_after_tax_credit_of_recipients` | Average premium after credits of people who receive one | 2018 | 2017 |

- **County figures cover HealthCare.gov states only** (37 states in 2015, 30 in
  2026). State figures cover all 50 states and the District of Columbia.
- **States with their own exchange report their own figures.** CMS does not
  validate them and says definitions may differ. Each carries that note in
  `footnote`.
- **The nation has counts from 2017 but averages only from 2023.** CMS marks
  the earlier ones `NR`, not reported.
- `missing_reason` is `suppressed` where the file has `*` (ten people or fewer,
  or a figure that would reveal such a count) and `not_reported` for `NR`.
- Dollars are rounded to whole dollars in the files from 2020.

Checked on 2026-12-23: all 22 complete files were read, 154,797 figures and none
refused. The states' plan selections add up to CMS's national count in all ten
years. Counties add up to their state's figure in the state file except where
CMS withheld a county or did not know it.

## How the second-lowest silver plan is chosen

CMS ranks silver plans by the part of the premium that pays for essential
health benefits. The files state that part from plan year 2016, and the loader
ranks by it. The 2014 and 2015 files do not state it, so those two years rank
by the listed premium and can name a different plan than CMS did.

Checked on 2026-12-23: all 19 complete files were read on OFFICE_LAB, and the
figures compared with the county tables CMS published in 2025 ("QHP
premiums and choice"). Those tables cover 63 counties. The numbers below are
county-years that agree to the cent.

| Figure | 2014 and 2015 | 2016 to 2025 |
| --- | --- | --- |
| Lowest bronze premium at 40 | 117 of 119 | 610 of 611 |
| Lowest silver premium at 40 | 116 of 119 | 611 of 612 |
| Lowest gold premium at 40 | 116 of 119 | 609 of 610 |
| Second-lowest silver at 40 | 73 of 119 | 556 of 612 |
| Number of insurers | 80 of 119 | 603 of 612 |

- **Second-lowest silver in 2014 and 2015 is not CMS's benchmark.** It differs
  by up to $59 a month at age 40. From 2016 the differences are 40 cents or
  less, except Cumberland County, Maine, in 2016 ($3.48).
- Three county-years have no second-lowest silver figure here because the file
  lists one silver plan: Pima County, Arizona, and Knox County, Tennessee, in
  2017, and Polk County, Iowa, in 2018. CMS's table gives a figure for them.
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
never published. A first run therefore reads all 41 files, and a first run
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
An enrollment file is also refused when its states do not add up to its
national count, or its counties exceed its total.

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

Open enrollment files give a code for every county. Those they name that the
shared geography lacks are in `silver_cms_marketplace.enrollment_place`.

Plan files before plan year 2017 name a county without a code. The loader matches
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
The next scheduled run loads it. Add the open enrollment files the same way to
`ENROLLMENT_FILES`; CMS posts them once enrollment for the year has closed.
