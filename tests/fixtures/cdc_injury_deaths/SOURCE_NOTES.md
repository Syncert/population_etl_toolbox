# CDC Mapping Injury, Overdose, and Violence fixtures

Real rows, cut from CDC's own datasets on data.cdc.gov as read on 2026-12-24
(rowsUpdatedAt 2026-12-07) through the SODA 2.1 resource address with
`$select=:*, *`, the loader's own request (the extra system columns
`:created_at`, `:updated_at` and `:version` were removed). Rows are in `:id`
order, the order the loader asks for.

| File | Dataset | Rows kept |
| --- | --- | --- |
| `county_rows.json` | County, `psx4-wq38` (131,934 rows) | Dane WI (55025), Adams WI (55001), Holmes MS (28051: counts shown as "10-50" with a modeled rate), Skagway AK (02230: a 0 count with an unstable rate), Fairfield CT (09001): every intent and period, 210 rows |
| `state_rows.json` | State, `fpsi-y8tj` (2,142 rows) | Wisconsin, Vermont (counts "1-9" with rate -999), District of Columbia: 126 rows |
| `nation_rows.json` | National, `t6u2-f84c` | all 592 rows: months from January 2019, years 2019-2025, the trailing twelve months |
| `*_view.json` | the view documents | `id`, `name`, `rowsUpdatedAt`, `description` and the column list only |

Checked from the full files (VERIFIED on the probe rows, 2026-12-24): every
county row with `rate_m = 1` has count "1-9", "10-50" or "0"; every state row
with count "1-9" has rate -999; national monthly rates are stated at a yearly
pace (January 2019 homicides: 1,574 deaths, rate 5.6).
