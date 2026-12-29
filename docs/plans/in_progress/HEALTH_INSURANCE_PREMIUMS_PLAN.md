---
id: health-insurance-premiums
depends_on: []
parallel_safe: true
complexity: high
verify:
  - python -m pytest tests/unit -q -k "premium or marketplace or meps"
  - ruff format --check . ; ruff check .
  - RUN_INTEGRATION_TESTS=1 python -m pytest -m "integration and database" tests/integration/database -k "premium or marketplace or meps" -q
  - python -m pytest tests/dags -m dag -q
---

# What health insurance costs, by county for Marketplace plans and by state for employer plans

## Status

Requested by Nick on 2026-12-23 ("Work on a data pipeline that pulls in
healthcare premium data"). Slice 1 is built and tested offline; nothing is
deployed or loaded. Checkpoint 0 closed on 2026-12-23: the files were read and
the findings are under "What the files showed". Slices 2 and 3 are not started.

## Why

The warehouse has rent, childcare, groceries, gas and taxes, and no price for
health insurance. Two different markets need two different sources. Most
privately insured people under 65 are covered through an employer, so
Marketplace figures alone would describe a minority as if it were everyone.

## Sources

| Slice | Source | Places | Years *(page)* | What it gives |
|---|---|---|---|---|
| 1 | HealthCare.gov plan landscape files (`data.healthcare.gov/datafile/...`) | County, federal-platform states only | 2014-2027 | Listed monthly premium of each plan by county, metal level and age scenario; deductible; out-of-pocket maximum; rating area |
| 2 | CMS Open Enrollment public use files | State (all, 2017 on) and county (federal-platform states) | 2015-2026; premium fields not listed on the 2015-2017 county pages | People who chose a plan, average premium, average tax credit, average premium after the credit |
| 3 | AHRQ MEPS Insurance Component, Tables II.C, II.D, II.F | State and nation | 1996-2025, no 2007 survey | Average employer premium, single and family; the worker's share; deductible; standard errors |

Slice 1 uses the landscape files rather than joining the Exchange PUF rate,
service-area and plan files: the landscape is CMS's own join of the three, so
no join of ours can go wrong. CMS's plan-choice appendices (2020-2025) are the
independent check on it.

## Rules

- **As published.** One value per place, year and measure, in that year's
  dollars, with a value status and the publisher's own mark. Suppressed cells
  (`*`, `+`, `--`) are missing with their reason, never zero.
- **Listed premium and paid premium never share a measure.** Slice 1 is the
  price before any tax credit. Slice 2's "after credit" is an average over
  buyers, including those with no credit, and excludes state subsidies.
- **Second-lowest silver follows CMS's ranking, and says how.** Silver plans
  are ranked by the part of the premium that pays for essential health
  benefits, which the files state from plan year 2016. 2014 and 2015 rank by
  the listed premium. Both the plan's listed premium and its essential-benefit
  part are served, as two measures.
- **Ages are the published ones.** No age is worked out from the federal age
  curve.
- **States that run their own exchange are shown as not published.**
  A coverage table lists, per year, the states in the file. In 2026 CMS names
  21 state-run exchanges, California, New York and Pennsylvania among them.
  They have slice 2 state figures and slice 3 figures, and no slice 1 county
  figures.
- **Resumable, with a measured memory peak.** Each plan year is its own
  transaction and a rerun resumes at the first year not published. Peak memory
  on the largest file is recorded here, so Nick can choose the load window.
- **Code now, load later** (Nick, 2026-12-23 21:06Z). Everything is built and
  tested in CI; nothing is deployed or loaded until he picks a window.
- **No averages of ours.** No state or national average is made from county
  or plan rows.

## What the files showed (checkpoint 0, 2026-12-23)

Slice 1, 19 landscape files, 907 MB in all:

- 1.2 million plan rows. States with files: 36 in 2014, 39 in 2017, 29 in 2027.
- County codes start in plan year 2017. Before that, names are matched exactly
  within the state. The matcher was run on the 2,726 counties CMS names *and*
  codes in its Open Enrollment files, and every one landed on CMS's own code.
- The 2019 file and those from 2022 print their record count in the first row;
  it equals the rows held in all seven, and the loader checks it.
- **Compared with CMS's own county appendix (2025 edition), 55 county-years in
  the samples:** lowest bronze, silver and gold at 40 agree 55 of 55 each;
  second-lowest silver 48 of 55 at 21 and at 40; insurers 52 of 55. Four of the
  seven silver differences are 2014-2015, the years without the
  essential-benefit share; the other three are 4 cents or less.

Slices 2 and 3:

- The 2015 and 2016 county enrollment files hold counts only. Average tax
  credit starts in the 2017 file.
- AHRQ publishes 1996-2020 as one web page per table and year, and 2021-2025 as
  one workbook per state. Deductible tables start in 2002.

**Decision, slice 1:** plan rows are not stored in silver. The county figures
name their plan and source row, and the captured file holds every plan, so a
plan-level table can be replayed later without a download. It would have added
about 1.2 million wide rows that nothing reads.

**Size and memory, measured here on synthetic rows at full size** (not on the
real files): 1.19 million figures take 515 MB with indexes; a workbook of
134,912 rows, the 2023 size, parses in 101 seconds with a 0.39 GB peak. With
the captured files the first load is about 1.4 GB on disk.

**Read on OFFICE_LAB, 2026-12-23:** all 19 complete files, one at a time, in
about six and a half minutes. The largest took 46 seconds and 596 MB of memory. The
first read refused the 2017 file for 200 repeated plan rows and could not place
ten misspelled 2014 county names; both are handled, and both files were read
again. Every county name of 2014 to 2016 was then placed on the Census 2020
county list, Idaho's 44 included. How the figures compare with CMS's own
tables is in the operations guide.

**Slice 2, read 2026-12-23:** all 22 complete open enrollment files parse, 154,797
figures. They are published by the same source and DAG as slice 1, as separate
measures. Loaded from the real files into a scratch database here: 26 seconds,
91 MB of memory, 48 MB of figures, 17 MB of captured files. Eleven county-years
under a retired county code (Shannon SD, Wade Hampton AK) stay unplaced unless
the warehouse geography holds that code.

**Slice 3, read 2026-12-23:** all 440 files parse, 11,440 figures: 180 pages for
1996-2020 and 260 workbooks for 2021-2025. Its own source, `AHRQ_MEPS_IC`,
because the publisher and the layout differ. AHRQ states a share, a
contribution and a premium separately; the share agrees with the other two to
0.1 point in all 2,872 cases, which checks that the right tables and rows were
read. Two 2024 workbooks (Georgia, North Carolina) carry a wrong title over
Table II; another table in each names the state and states the same totals.

## Checkpoints

0. **Read the real files.** `probe_health_premiums.py` on OFFICE_LAB: layout of
   every year, row counts, states per year, table titles for every MEPS year.
   Record here what differs from the table above. Compare second-lowest silver
   with the CMS appendix for the years it covers.
1. **Slice 1, Marketplace listed premiums by county.** Capture, a county
   table of the selected premiums (lowest bronze, lowest silver,
   second-lowest silver, lowest gold, by published age), issuer and plan
   counts, coverage table, quality rules, glossary, API, Parquet export. One PR.
2. **Slice 2, what buyers paid.** County and state. One PR.
3. **Slice 3, employer premiums.** State and nation, standard errors kept. One PR.
4. **Deploy and load** in a window Nick chooses (the stack is off by default), then check named figures against the publisher's own pages.

The website card is not part of this plan until Nick asks for it.

## Left out

- **State-run exchanges' own plan files** (CMS publishes them per state,
  2016-2026). They would fill the county gaps, but come as separate rate,
  service-area and plan files per state and need our own join. Worth its own
  plan once slice 1 shows how large the gap is.
- Small-business (SHOP), dental-only and off-exchange plans.
- Medicare and Medicaid.

## Acceptance criteria

- Each slice replays offline from a small fixture cut from the real file into
  gold, with a suppressed cell missing and a state outside the file reported as
  not published.
- A rerun over unchanged files writes zero rows.
- Every declared measure is in the glossary, answers through
  `/api/v1/observations`, and is in the Parquet export.
- After the load, the figures named in the evidence section match the
  publisher's page, with the query and output recorded here.
