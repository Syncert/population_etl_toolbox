# HealthCare.gov plan landscape fixtures

CMS's own rows for a few counties, with every column of the file they come
from. The files were fetched on OFFICE_LAB from
`https://data.healthcare.gov/datafile/` on 2026-12-23, because the cloud build
host cannot reach that site. Each fixture is a new workbook written from the
kept rows: the header row, column order, premium numbers and text are CMS's;
fonts, filters and the instructions page's text are not kept.

| File | Plan year | Counties kept |
| --- | --- | --- |
| `Individual_Market_Medical_8_11_14.zip` | 2014 | Shannon SD (35 rows; no county codes, no essential-benefit share) |
| `NM_Individual_Market_Medical_8_11_14.zip` | 2014, New Mexico's own file | Bernalillo NM (45) |
| `PY2016_Med-Indi-Land-07-29-2016.zip` | 2016 | Shannon SD, Menominee WI (33; first year with the essential-benefit share) |
| `PY2017_Medi-Indi-Land-08_11_2017.zip` | 2017 | Shannon SD, Menominee WI (23; first year with county codes; the ZIP keeps a `__MACOSX` member) |
| `Individual_Market_Medical_07_25_2019.xlsx` | 2019 | Oglala Lakota SD, Menominee WI (24; not zipped; banner row) |
| `py2026/individual_market_medical.zip` | 2026 | Oglala Lakota SD, Dane WI, Menominee WI (110; banner row) |

The banner row of the 2019 and 2026 files states how many records the file
holds. Its number is changed here to the rows kept.
