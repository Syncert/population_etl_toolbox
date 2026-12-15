# Religion census fixtures

Cut on 2026-12-03 by `tests/support/religion_census_fixture_builder.py`
from the files the OFFICE_LAB source probe read that day (plain GETs, toolbox
user agent): ARDA's Stata files and description-only codebooks from OSF
(`https://osf.io/download/<id>`).

- `CMS52*`, `CMS71*`, `CMS80*`, `CMS90*` (`.dta`, `_codebook.txt`) — ARDA's
  Churches and Church Membership files for 1952, 1971, 1980 and 1990. Each
  Stata file keeps its own header, every variable, its labels and formats;
  only the observations are cut, to Wisconsin (state files) and to Adams
  (55001) and Dane (55025) counties (county files). **Values are as
  published.** Dane County: 99,758 members in 1952; 170,694 adherents in
  1971, 176,944 in 1980 and 203,300 in 1990. The codebooks are unchanged.

Nothing of the 2000, 2010 or 2020 studies is here. ASARB does not allow them
to be reposted without permission and this repository is public. Tests
register their own studies (`tests/support/religion_census.py`): the 1990
state file again as a stand-in study awaiting permission, and two small
workbooks in the 2020 layout built in code with made-up groups (901, 902)
and figures.
