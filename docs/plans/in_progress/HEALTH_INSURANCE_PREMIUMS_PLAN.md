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
healthcare premium data"). Checkpoint 0 is in progress: the publishers' pages
have been read, the files have not. Everything under "Sources" marked
*(page)* is what a publisher's page says; nothing here is confirmed against a
file until checkpoint 0 closes.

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
- **Second-lowest silver is a selection, and says so.** It is the
  second-lowest listed silver premium in the county at the stated age: one
  published number picked by a stated rule. It is not labelled the official
  benchmark, because the tax-credit benchmark counts only the essential health
  benefits part of a premium and depends on where in a county a plan is sold.
  Checkpoint 0 measures how often it equals CMS's own figure.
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

## Checkpoints

0. **Read the real files.** `probe_health_premiums.py` on OFFICE_LAB: layout of
   every year, row counts, states per year, table titles for every MEPS year.
   Record here what differs from the table above. Compare second-lowest silver
   with the CMS appendix for the years it covers.
1. **Slice 1, Marketplace listed premiums by county.** Capture, silver plan
   rows, a county table of the selected premiums (lowest bronze, lowest silver,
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
