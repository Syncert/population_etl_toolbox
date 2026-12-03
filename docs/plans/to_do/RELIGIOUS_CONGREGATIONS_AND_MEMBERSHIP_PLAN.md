---
id: religious-congregations-and-membership
depends_on: []
parallel_safe: true
complexity: high
verify:
  - python -m pytest tests/unit/religion_census tests/unit/api -q
  - ruff format --check . ; ruff check .
  - RUN_INTEGRATION_TESTS=1 python -m pytest -m "integration and database" tests/integration/database -k "religion_census" -q
  - python -m pytest tests/dags -m dag -q
---

# Every county and state shows its congregations and religious adherents, 1952 to 2020

## Status

To do. Requested by Nick on 2026-12-03: religious affiliation history, from
tract to nation, as far back as possible. Nick chose the U.S. Religion
Census (ASARB) line of studies as the source (2026-12-03 03:10Z). The
1906-1936 federal Census of Religious Bodies and Pew are held until he asks.

Open question to Nick (decision card, 2026-12-03): publishing on the site and
API while ASARB's terms say "no redistribution or reposting without
permission" (2000, 2010, 2020 studies). Recommended: load now, keep the
2000-2020 measures out of the API and site until ASARB grants permission.

## Why there is nothing below county

The decennial Census has asked no religion question since 1936, and federal
law has barred a mandatory one since 1976. No free source publishes religious
affiliation below county. Under the coarser-true-level rule, tract and place
pages show their county's figures, labelled as county figures. Nothing is
estimated down to tracts.

## Sources checked (2026-12-03)

The cloud and Nick's device VM both get a proxy 403 for thearda.com, usreligioncensus.org
and osf.io. The pages were read in the desktop app's browser, and files are fetched
on OFFICE_LAB (probe `/mnt/project-files/religion/usrc_access_probe.py`).

ARDA's Downloads tab for each file links to OSF (`https://osf.io/download/<id>`).
No login, form or terms checkbox. Every file is offered as SPSS, Stata, Excel and
ASCII, plus codebooks. OSF also serves public file metadata with hashes at
`https://api.osf.io/v2/files/<id>/`, which the loader uses for change detection.

| Study | ARDA file (county / state) | County rows | County vars | Groups | Publisher | Terms on file page |
| --- | --- | --- | --- | --- | --- | --- |
| 1952 | CMS52CNT / CMS52ST | 3,075 | 234 | 114 of 251 invited | NCC | none shown |
| 1971 | CMS71CNT / CMS71ST | 3,141 | 167 | Yearbook bodies that agreed | Glenmary | none shown |
| 1980 | CMS80CNT / CMS80ST | 3,141 | 326 | not stated on file page | Glenmary | may not be sold |
| 1990 | CMS90CNT / CMS90ST | 3,141 | 402 | 133 of 246 invited (15 declined, 80 no answer) | Glenmary | may not be sold |
| 2000 | RCMSCY / RCMSST | 3,142 | 471 | 149 | ASARB | ASARB: no reposting |
| 2010 | RCMSCY10 / RCMSST10 | 3,149 | 568 | 236 of 296 invited | ASARB | ASARB: no reposting |
| 2020 | RCMSCY20 / RCMSST20 | 3,143 | 838 | 372 (217 adherents + congregations, 155 congregations only) | ASARB | ASARB: no reposting |

Not used:
- ARDA longitudinal file 1980-2010 (RCMSMGCY). It re-codes groups across
  years, and ARDA warns against using it without reading its documentation.
  The standalone files are the as-published figures.
- USRC 2020 Excel summaries. These are used only for the published national 2020 totals,
  which are not in the ARDA files.
- PRRI county figures, because they are modelled.

## Rules that shape the design

- **As published.** Each study year is its own release. Groups are stored with the codes and
  names that year's file uses. They are not harmonised across years, because
  group mergers and splits make cross-year group lines misleading.
- **Coverage note on every figure.** Each year states how many groups the file
  holds and how many reported adherents. It also states which groups did not take part
  (for example, most historically African American denominations before 2010).
  Totals are "adherents of the groups that reported", never "religious people".
- **No national total except where published.** 2020 national totals come
  from the USRC summaries. Other years show state and county only. States are not
  summed into a nation, because the state files include different groups.
- **Counties as published.** Old FIPS codes (for example Virginia cities later merged,
  or Alaska boroughs) keep their published geo id. Where that id no longer
  exists, the figure is still served, with a note.

## Slice 1: Adapter `religion_census` (capture, silver)

- `config.py`: the 14 ARDA file ids with their OSF ids for Stata and codebook,
  plus the USRC 2020 summaries URL. Toolbox UA, 1 s pacing.
- Capture: GET OSF metadata, then the `.dta` and the codebook, and keep the raw bytes with a
  checksum. A rerun with the same OSF hash skips the file (churn rule).
- Silver, wide to long, non-null cells only:
  - `silver_religion_census.study_group`: (study_year, group_code, group_name,
    reports_adherents, reports_congregations, family where the file publishes one).
    It is read from Stata variable labels.
  - `silver_religion_census.county_group`: (study_year, geo_id, group_code,
    congregations, adherents, members) plus the file's own published county totals and
    rates (TOTCNG, TOTADH, TOTRATE and the family totals EVAN/MPRT/BPRT/CATH/ORTH/OTH
    where present).
  - `silver_religion_census.state_group`: the same at state level.
  - `silver_religion_census.nation_total`: the 2020 USRC national totals.
- Fixtures: one trimmed `.dta` per era (1952, 1990, 2020) from the probe files.

## Slice 2: Gold and DQ

- Measures, as published only: `congregations_total`, `adherents_total`,
  `adherents_per_1000_residents` (the file's own rate, not recomputed),
  family adherents and congregations (2000+ only), and per-group congregations
  and adherents.
- DQ: row counts per year equal the file's case count. County group adherents sum
  to the published TOTADH within rounding (WARN if not, shown as published).
  No negatives. Every geo id resolves to a current or historical county.
- Lineage row per fact. Glossary publisher with the coverage text per year.

## Slice 3: API and site (gated on the licence decision)

- Observation dispatch entry, and a "Religion" card in the People chapter: total
  adherents per 1,000 residents across the seven studies, the largest groups in
  the latest year, and the year's coverage note. Tract and place pages show
  "County figures: no source publishes religion below county".
- The 2000-2020 measures stay out of the API and site until Nick confirms ASARB's
  permission. 1952-1990 carry no reposting restriction on their ARDA pages,
  only "may not be sold".

## Order and size

Slices 1 and 2 are one PR, and Slice 3 is a second one. The load is 14 files. Using the measured
~1,300 bytes per silver fact, about 1 to 2 million non-null group cells means
roughly 2 GB in silver. That estimate is checked after the first load.

## Acceptance criteria

- All seven study years load at county and state from OSF on OFFICE_LAB, with
  the national 2020 totals.
- A rerun with unchanged OSF hashes writes no rows.
- Dane County (55025) 2020 adherents total equals the value in the 2020 file.
- Coverage note present for every year. No figure below county, and no harmonised
  group series.
