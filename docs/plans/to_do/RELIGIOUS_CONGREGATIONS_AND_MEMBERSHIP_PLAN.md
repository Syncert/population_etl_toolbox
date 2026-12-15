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

Decided by Nick (2026-12-03 03:34Z): **load now, publish after permission.**
The 2000, 2010 and 2020 studies (ASARB's terms: "no redistribution or
reposting without permission") are loaded into silver and kept out of gold,
the API and the site until ASARB's permission is recorded. Nick is emailing
ASARB. 1952-1990 are served. Serving a held study later is a one-line
registry change (`publication` to `served`) and a redeploy.

Slices 1 and 2 are built in one PR (ETL-139). Slice 3 (the site card) follows.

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
- ARDA's 2020 Stata files (RCMSCY20, RCMSST20). Their rates are labelled
  "per 1,000 population" but hold per-100 values (Dane County's total rate
  reads about 40, where adherents divided by population gives about 400 per
  1,000), and the state file's national row is empty. 2020 is read from
  ASARB's own two workbooks instead (summaries: nation, state and county;
  group detail: each group by nation, state and county), as the publisher
  printed them. ASARB stores shares as fractions; they are kept as fractions.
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

## Slices 1 and 2 as built (ETL-139)

- `religion_census/registry.py`: 13 studies (county and state files for
  1952-2010, and 2020 from ASARB's workbooks), 26 files, each with its area
  columns, family variables, participation note and `publication`.
- Capture: every file every run, 1 s apart, toolbox UA; a body that is not the
  registered kind is refused; a release that repeats the published bytes is
  `unchanged` (CHURN RULE).
- `utility/stata.py`: a dependency-free reader for Stata formats 114/115.
  Missing codes are no value; text is strict UTF-8 then Windows-1252.
- Silver: `study`, `study_group` (each study's own codes and names, family or
  body), `area` (resolved to the shared geography or kept `unmapped`),
  `figure` (one row per study, area, group, measure and release, with the
  study's own cell text), `quarantine`. Variables are classified from the
  codebook's full labels (the `.dta` cuts labels at 80 characters). A
  codebook that disagrees with its file sets the file aside and quarantines
  the release.
- Measures, as published only: congregations, members, adherents,
  adherents per 1,000 (the file's own rate), 2020 shares of population and of
  all adherents (fractions), congregations per 100,000 and the study's
  population. Nothing is recomputed.
- Gold: `observation_revision` / `observation_latest` (served studies only),
  `study_coverage`, `measure_export`, and the glossary publisher with
  `religion:<measure>:all` and `religion:<measure>:group` metrics.
- DQ: DQ-RELIGION-001 (grain), -002 (value present iff valid), -003 (rows set
  aside, WARN).
- Fixtures: 1952-1990 cut to Wisconsin, Adams and Dane with published
  values. Nothing of the 2000-2020 files is checked in (Nick, 2026-12-03:
  the repository is public). Tests register a held stand-in study (the 1990
  state file again) and build two 2020-layout workbooks in code with made-up
  groups and figures. The 2000 and 2010 files are parsed only on OFFICE_LAB.

## Slice 3: API and site (gated on the licence decision)

- Observation dispatch entry, and a "Religion" card in the People chapter: total
  adherents per 1,000 residents across the seven studies, the largest groups in
  the latest year, and the year's coverage note. Tract and place pages show
  "County figures: no source publishes religion below county".
- The 2000-2020 measures stay out of the API and site until Nick confirms ASARB's
  permission. 1952-1990 carry no reposting restriction on their ARDA pages,
  only "may not be sold".

## Order and size

Slices 1 and 2 are one PR, and Slice 3 is a second one. The load is 26 files. Using the measured
~1,300 bytes per silver fact, about 1 to 2 million non-null group cells means
roughly 2 GB in silver. That estimate is checked after the first load.

## Acceptance criteria

- All seven study years load at county and state on OFFICE_LAB, with the
  national 2020 totals.
- A rerun with unchanged files writes no rows.
- Dane County (55025) 2020 adherents total equals the value in ASARB's 2020
  county summary.
- No 2000-2020 figure is reachable through gold or the API until permission is
  recorded.
- Coverage note present for every year. No figure below county, and no harmonised
  group series.
