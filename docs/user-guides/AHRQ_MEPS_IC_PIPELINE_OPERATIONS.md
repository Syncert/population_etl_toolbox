# Employer premium pipeline operations (MEPS Insurance Component)

The `ahrq_meps_ic_ingest` DAG loads what private-sector employers' health
plans cost, from the yearly employer survey of the Agency for Healthcare
Research and Quality (AHRQ), the Medical Expenditure Panel Survey, Insurance
Component. No credential is needed.

## What is loaded

| Measure | AHRQ table | From |
| --- | --- | --- |
| `single_premium`, `family_premium`: average yearly premium, employer's and employee's part together | II.C.1, II.D.1 | 1996 |
| `single_employee_contribution`, `family_employee_contribution`: what the employee pays of it | II.C.2, II.D.2 | 1996 |
| `single_employee_share`, `family_employee_share`: the same in percent, as AHRQ states it | II.C.3, II.D.3 | 1996 |
| `individual_deductible`, `family_deductible`: average deductible of plans that have one | II.F.2, II.F.3 | 2002 |

Every figure is AHRQ's, for employers of every size, with its standard error.
The columns by employer size stay in the captured files.

`src/data_ingestion_toolbox/ahrq_meps_ic/registry.py` names 440 files: 180 web
pages, one per table and year, for 1996 to 2020, and 260 workbooks, one per
place and year, from 2021.

## Limits of the figures

- They are survey estimates. Two figures closer than their standard errors
  suggest may not differ.
- **No 2007.** The survey was not held for that year. Nothing is filled in.
- **Before 2003 some states are missing.** AHRQ showed 40 to 43 states and
  pooled the rest. Those states are `missing`, `not_shown_separately`; the
  pooled figure is not served.
- `--` or `suppressed` in a file is `missing`, `suppressed`.
- `*` beside a figure means it does not meet AHRQ's standard of reliability or
  precision. The value is served with that note (five figures, 1996 to 2003).
- Government employers are not in these tables.
- They are not Marketplace premiums. A yearly employer premium and a monthly
  Marketplace premium are different measures of different plans.

## Two workbooks with a wrong title

AHRQ's 2024 workbook for Georgia titles Table II "State of Florida", and North
Carolina's is titled "c". In both, Table V names the right state and states the
same totals. They are read for that reason, and each figure carries a note.
Any other title that does not match the file refuses it. When AHRQ corrects
the two files they are read as usual; the exception then does nothing.

## Schedule, first load and resuming

The DAG runs at 16:00 UTC on the 13th of each month. Each run reads the newest
survey year, because AHRQ has replaced files after posting them, and every
year of which a file was never published. A first run therefore reads all 29
years. Each file commits on its own; a run that is stopped goes on next time
with the years it had not finished. `{"history": true}` re-reads every year.

Years are read one at a time through the one-slot `ahrq_meps_ic_files` pool,
one request a second. Create it if deployment has not:

```text
airflow pools set ahrq_meps_ic_files 1 "MEPS employer premium tables, one survey year at a time (serialized)"
```

A read whose bytes repeat the last published file is recorded `unchanged` and
stores nothing.

## When a file is refused

A file is refused whole when its title, year, place, columns or numbers are not
what the registry says. `DQ-MEPS-003` fails while the newest read of any file
is refused or unfinished; the next scheduled run asks for that year again.

```sql
SELECT file.survey_year, file.file_scope, entry.error_code, entry.error_summary
FROM control.ahrq_meps_ic_file AS file
JOIN silver_ahrq_meps_ic.quarantine AS entry ON entry.run_id = file.run_id
ORDER BY file.created_at DESC;
```

`DQ-MEPS-004` warns when the share AHRQ states differs by more than 0.1 point
from the contribution over the premium it states. All 2,872 pairs agreed when
the files were first read.

## Adding a survey year

AHRQ posts the next year in summer. Raise `LAST_YEAR` in `registry.py`, run
`pytest tests/external/test_ahrq_meps_ic_source_contracts.py`, and deploy. The
next scheduled run loads it.
