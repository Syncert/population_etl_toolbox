# American Time Use Survey fixtures

BLS's own answers from `https://api.bls.gov/publicAPI/v2/timeseries/data/`,
asked on OFFICE_LAB on 2026-12-24 (the cloud build host cannot reach BLS)
with the keyed request this source makes: `catalog` on, one series. The key
is in no file. Only the `startyear`/`endyear` of the second request differ:
it asked 2023-2025, the loader asks 2023-2042, and BLS answers the years it
has either way.

| File | What it shows |
| --- | --- |
| `2003.json` | 2003-2022 of `TUU10101AA01011987` (average hours per day working); 2020 is `-` with BLS footnote M |
| `2023.json` | 2023-2025 of the same series |

`tests/support/bls_atus.py` answers any other registered series with a
made-up entry of the same shape, so the fixtures keep working as the series
list grows.
