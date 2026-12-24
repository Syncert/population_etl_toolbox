# Household debt pipeline operations (New York Fed)

The `nyfed_hhdc_ingest` DAG loads what households owe and how much of it is
late, from the Federal Reserve Bank of New York's Household Debt and Credit
data. Both files are drawn from the New York Fed Consumer Credit Panel, a
sample of Equifax credit reports. No credential is needed.

## Reuse terms and the required source line

Read on 2026-12-24 at <https://www.newyorkfed.org/privacy/termsofuse>: the New
York Fed grants a non-exclusive licence to use, copy and distribute its
content. Anything published from these figures must:

- carry the source line **"New York Fed Consumer Credit Panel / Equifax"** and
  the copyright notice "© <year> Federal Reserve Bank of New York. Content
  from the New York Fed subject to the Terms of Use at newyorkfed.org.";
- say so when a figure was changed (rounded, combined, charted from a
  calculation), and not attribute the change to the New York Fed;
- pass on the same terms, and not use the New York Fed's name in advertising.

The terms set no further limit on the Equifax-derived figures. Every gold row
has an `attribution` column with the source line and the notice for its own
edition's year; the API serves it as the `attribution` dimension and the
Parquet export copies it. Keep it with any figure taken out of the warehouse.

## What is loaded

| File | Places | Periods | Measures |
| --- | --- | --- | --- |
| Quarterly Report on Household Debt and Credit, data workbook (`hhd_c_report_<year>q<quarter>.xlsx`) | Nation | Every quarter from 2003 Q1 | Balance by loan type and total (`balance_*`, trillions of dollars); share of all debt current, 30, 60, 90, 120+ days late and severely derogatory (`balance_share_*`); share 90+ days late by loan type (`pct_balance_90plus_*`); share newly 30+ and newly 90+ days late by loan type (`pct_balance_new_30plus_*`, `pct_balance_new_90plus_*`) |
| State Level Household Debt Statistics (`area_report_by_year.xlsx`) | 50 states, DC, Puerto Rico, nation | Fourth quarter of each year from 2003 | Debt per consumer with a credit report: auto, credit card, mortgage (no HELOC), student loan, total (`per_capita_*`); share 90+ days late: auto, credit card, mortgage, student loan incl. default (`state_pct_balance_90plus_*`); consumers counted (`consumers_with_credit_report`) |

44 measures. The report pages read are 3, 11, 12, 13 and 14; the other pages
(accounts, originations by credit score, foreclosures and bankruptcies, ages,
the 11 select states) stay in the captured file and are not served.

## Limits of the figures

- **The two files are not the same estimate.** The New York Fed says the state
  file leaves out the territories and other areas and has sampling variation
  of its own, so its national row need not match the report. Its measures
  have their own keys and are never mixed with the report's.
- **Per capita is per consumer with an Equifax credit report, aged 18 or
  older**, not per resident.
- **State figures are fourth-quarter snapshots**, not yearly averages, and are
  served as that quarter.
- **No county or city figures.** The New York Fed publishes none for the
  whole country; its regional snapshots covered New York, New Jersey and
  Connecticut only and stopped in 2018.
- A blank cell is `missing`, `not_published`: student loans in the 2003 flow
  tables, and Puerto Rico's later years.
- A number is the file's stored binary value as a decimal: `8.88` where the
  file stores `8.8800000000000008`, but `0.47000000000000003` where that is a
  different stored value. `value_source` keeps the file's text.
- Each report restates every quarter since 2003, so a figure for an old
  quarter can change when a newer report arrives. The newest capture is
  served; every earlier one stays in `observation_revision`.

## Schedule, first load and new quarters

The DAG runs at 15:00 UTC on the 15th of each month. Each run reads:

1. the state workbook (recorded `unchanged`, and storing nothing, unless the
   New York Fed replaced it), and
2. every quarter's report that ended at least 30 days before the run and is
   newer than the newest report published, starting at 2026 Q3. A report not
   posted yet answers 404, stores nothing and is asked for again next month.

A first run reads two files, about 1.1 MB, and stores about 15,400 figures.
`{"history": true}` also re-reads the newest published report. Files go
through the one-slot `nyfed_hhdc_files` pool. Create it if deployment has not:

```text
airflow pools set nyfed_hhdc_files 1 "New York Fed household debt workbooks (serialized)"
```

## When a file is refused

A file is refused whole when a registered sheet, header, quarter, year or
place is missing, a place is unknown or repeated, or a number cell holds text.
The task fails, `DQ-HHDC-003` fails until a later read is published, and the
next run asks again.

```sql
SELECT file.file_scope, file.release_label, entry.error_code, entry.error_summary
FROM control.nyfed_hhdc_file AS file
JOIN silver_nyfed_hhdc.quarantine AS entry ON entry.run_id = file.run_id
ORDER BY file.created_at DESC;
```

`DQ-HHDC-004` warns when a report's stated total differs from its six loan
types by more than 0.001 trillion, or its delinquency stages from 100 percent
by more than 0.03 point. All 95 quarters of the 2026 Q3 report agree.

## A changed layout

Report workbooks before 2026 Q3 lay their sheets out differently and are not
registered; none is needed, because each new report restates the history. If
a new report is refused for its layout, read it with
`tests/external/test_nyfed_hhdc_source_contracts.py` and adjust
`silver_nyfed_hhdc/parse.py` and its contract version together.
