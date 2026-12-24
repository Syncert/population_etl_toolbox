---
id: household-debt
depends_on: []
parallel_safe: true
complexity: medium
verify:
  - python -m pytest tests/unit -q -k "nyfed or hhdc"
  - ruff format --check . ; ruff check .
  - RUN_INTEGRATION_TESTS=1 python -m pytest -m "integration and database" tests/integration/database -k "nyfed or hhdc" -q
  - python -m pytest tests/dags -m dag -q
---

# What households owe, and how much of it is late

## Status

Requested by Nick on 2026-12-24 ("Time use, household debt and suicide
homicide and gun deaths are all good. I authorize loads and pipelines being
built"). Slice 1 is built and tested offline: source `NYFED_HHDC`, DAG
`nyfed_hhdc_ingest`. Nothing is deployed or loaded; the load window is
arranged with the game project.

## Source

The Federal Reserve Bank of New York's Household Debt and Credit data, drawn
from the New York Fed Consumer Credit Panel, a sample of Equifax credit
reports. Free, no key. Two workbooks, both read on OFFICE_LAB on 2026-12-24
by `/mnt/project-files/household_debt/PROBE_NYFED_HHDC.py` (the cloud cannot
reach `newyorkfed.org`):

| File | Places | Periods |
| --- | --- | --- |
| `hhd_c_report_2026q3.xlsx`, the data under the Quarterly Report's charts; every quarter's file stays posted (2019 Q4 and 2025 Q4 checked) | Nation | 2003 Q1 to the report's quarter, restated each time |
| `area_report_by_year.xlsx`, State Level Household Debt Statistics 2003-2025 (February 2026) | 50 states, DC, Puerto Rico (rows stop part way), nation | Fourth quarter of each year |

Smallest geography: **state**. There is no county file. The regional
snapshots (`RHDCS-Export-Q42018.xls`) covered New York, New Jersey and
Connecticut only and stopped in 2018: left out. `pre2003_data.xlsx` (national
1999-2002, a different layout per sheet, no student loans) is left out of
slice 1.

## Reuse terms (checked 2026-12-24)

Page: <https://www.newyorkfed.org/privacy/termsofuse>. The New York Fed grants
a non-exclusive licence to use, copy and distribute its content, on these
conditions:

- Keep the copyright notice and source identifiers. Default notice: "© [year]
  Federal Reserve Bank of New York. Content from the New York Fed subject to
  the Terms of Use at newyorkfed.org." For Consumer Credit Panel data the
  source line is **"New York Fed Consumer Credit Panel / Equifax"** (the
  workbooks print the same line).
- Mark modified content as modified and do not attribute the change to the
  New York Fed.
- Pass on the same terms; no more restrictive ones.
- Do not use the New York Fed's name in advertising.

No restriction specific to the Equifax-derived figures. So republishing is
allowed. Every gold row carries an `attribution` column (source line plus the
notice with the edition's own year), served by the API as a dimension and
copied by the Parquet export.

## Rules

- **As published.** The file's own number, its text kept as `value_source`.
  A blank cell is `missing`, `not_published`, never zero.
- **The two files never stand in for each other.** The New York Fed says the
  state file's national row need not match the report; its measures have
  their own keys.
- **Per capita means per consumer with a credit report**, 18 and older, and
  says so in every measure's basis.
- **Fourth-quarter snapshots stay quarters.** State figures are served as Q4,
  never as a year.
- **No sums of ours.** DQ-HHDC-004 only checks that the file's own total and
  stage shares agree with its parts.

## Slices

1. **Done (offline).** Report pages 3, 11, 12, 13, 14 and the whole state
   workbook: 44 measures, about 15,400 figures. Capture-first, refusal of a
   changed layout, unchanged-read skip, 404 for a report not posted yet,
   DQ-HHDC-001 to 004, neutral API dispatch, Parquet export, ETL-147 and
   EXT-038.
2. *Not asked.* Report pages 17 (new foreclosures and bankruptcies) and 18
   (third-party collections), national only.
3. *Not asked.* `pre2003_data.xlsx`, 1999-2002.

## Load

One manual trigger after deploy (the DAG arrives paused; unpausing starts the
monthly schedule): two files, about 1.1 MB, a few seconds. Then
`glossary_harvest` for `gold_nyfed_hhdc` and the analytics export for
`nyfed_hhdc`. Operations: `docs/user-guides/NYFED_HHDC_PIPELINE_OPERATIONS.md`.
