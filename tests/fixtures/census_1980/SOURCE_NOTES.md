# 1980 Census STF 3A cuts (county-household-vehicles)

Source: U.S. Census Bureau, 1980 Census Summary Tape File 3A, as archived at
https://www2.census.gov/census_1980/stf3a/ (one zip per state). Public domain.
Layout: STF 3 data dictionary of 1982-09-24 (record length 11,619, CRLF).

Downloaded 2026-12-21 on the operator's machine:

- stf3axwi.zip, sha256 551c18f85f31ee44bbe91d75249b2a068afbf5fedaf56cc05faee583bbd00fe2
- stf3axdc.zip, sha256 9f83d510c8e05410595dc431083944738295a9eb7c108642868fdcb267604bb0

Each cut keeps whole records, byte for byte, re-zipped under the archive's
own member name (STF3AXWI.TXT, STF3AXDC.TXT):

- stf3axwi-cut.zip: the Wisconsin state record (SUMRYLVL 04), Adams (001)
  and Dane (025) counties (11), and Adams's first MCD record (12, which the
  reader skips). Wisconsin: 174,298 households with no vehicle; 611,096 /
  608,055 / 258,812 with 1 / 2 / 3 or more (1,652,261 in all).
- stf3axdc-cut.zip: the District of Columbia state and county records:
  95,657 with no vehicle; 109,255 / 38,253 / 9,978 with 1 / 2 / 3 or more
  (253,143 in all).
