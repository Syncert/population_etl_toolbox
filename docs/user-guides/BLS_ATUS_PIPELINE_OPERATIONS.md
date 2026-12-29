# American Time Use Survey pipeline operations

The `bls_atus_ingest` DAG loads how people aged 15 and over in the United
States spend the day, and how much of it they spend alone or with others,
from the Bureau of Labor Statistics' American Time Use Survey (ATUS). It reads
the published series of BLS's LABSTAT `tu` database through
`https://api.bls.gov/publicAPI/v2/timeseries/data/`, with the BLS key the BLS
loader already uses (`BLS_API_KEY`).

## What is loaded

`src/data_ingestion_toolbox/bls_atus/series.py` lists the series, each with
the title BLS gave it in its series list (`tu.series`). Every figure is BLS's
national annual estimate (period `A01`) as the API states it. BLS's catalog
part of the answer names what each series measures, and the gold views carry
it as columns: `activity`, `sex`, `age`, `labor_force_status`,
`household_children`, `days`, and the unit (`hours per day`, `percent`,
`thousands of people`).

Nothing is computed. The survey's microdata is not read, so no figure here is
ours; every one can be found on bls.gov under its series id.

## Limits of the figures

- **National only.** The survey publishes no state, county or city estimate.
- **No 2020.** BLS stopped collecting from mid-March to mid-May 2020 and
  publishes no annual 2020 estimate. The API answers `-` with footnote M; the
  figure is `missing`, `not_published`, with that footnote, never zero.
- They are survey estimates from about 8,000 interviews a year. Two figures
  close together may not differ; BLS publishes the standard errors separately.
- "Alone" counts waking time with nobody present, as respondents report it.
  ATUS does not ask who was present during sleep, grooming and some other
  personal activities, so those are outside the "who" series.

## Schedule, API cost, first load and resuming

The DAG runs at 14:00 UTC on the 15th of each month, away from `bls_ingest`
on the 1st, because both spend the same key's 500 requests a day. The API
answers at most 50 series and 20 years a request, so the series are read in
batches of 50 over two windows, 2003-2022 and 2023-2042. A request costs one
of the 500.

| Run | Windows | Requests |
| --- | --- | --- |
| First load | 2003 and 2023 | 2 x ceil(series / 50) |
| Every later run | 2023 (the newest) | ceil(series / 50) |

The `plan_windows` task logs the count. A full `bls_ingest` uses about 344.

Each request commits on its own; a stopped run goes on next time with the
windows it had not finished. `{"history": true}` re-reads both windows. A read
whose bytes repeat the last published answer is recorded `unchanged` and
stores nothing. A revised estimate is stored beside the first, and gold serves
the newest.

When BLS answers that the key's allowance for the day is spent, the request
stops at once (`daily_threshold`), nothing is stored, and the task fails; run
it again the next day. BLS echoes the key in that message, so its text is never
logged or kept.

## When an answer is refused

An answer is refused whole when it leaves out a series it was asked for,
repeats one, names one not asked for, states a period that is not annual, a
year outside the window or twice, or a value that is neither a number nor `-`.
`DQ-ATUS-003` fails while the newest read of any request is refused or
unfinished; the next scheduled run asks again.

```sql
SELECT request.window_start, request.batch_no, entry.error_code, entry.error_summary
FROM control.bls_atus_request AS request
JOIN silver_bls_atus.quarantine AS entry ON entry.run_id = request.run_id
ORDER BY request.created_at DESC;
```

A series BLS retires makes its batch fail with `series_left_out`: take it out
of `series.py`.

`DQ-ATUS-004` warns when a registered series is missing from gold or BLS's
catalog gives it a title other than the one it had when it was chosen. That
means BLS redefined it; check the series on bls.gov before serving it on.

## Changing the series list

The series were chosen once from BLS's `tu.series` and `tu.actcode`, which
download.bls.gov refuses to the scheduler. They were downloaded by hand into
`manual_downloads/bls/` (the ADR-0015 exception for BLS lists) and run through
`scripts/select_bls_atus_series.py`, which writes `series.py`. The loader
itself never reads those lists. To add series, download them again, edit the
selection rules in the script, regenerate, and keep the request count beside
`bls_ingest` under 500.
