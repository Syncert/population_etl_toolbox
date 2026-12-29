# New York Fed household debt fixtures

The New York Fed's own workbooks, fetched on OFFICE_LAB from
`https://www.newyorkfed.org` on 2026-12-24 by a read-only probe, because the
cloud build host cannot reach that site. Every figure is the New York Fed's.
Source: New York Fed Consumer Credit Panel / Equifax. © 2026 Federal Reserve
Bank of New York. Content from the New York Fed subject to the Terms of Use at
newyorkfed.org (https://www.newyorkfed.org/privacy/termsofuse).

| File | What it is |
| --- | --- |
| `hhd_c_report_2026q3.xlsx` | The data workbook of the Quarterly Report on Household Debt and Credit, 2026 Q3 (November 2026), cut to the six sheets the loader reads: `TABLE OF CONTENTS` and `Page 3`, `11`, `12`, `13` and `14 Data`. The other sheets and the charts were removed from the zip; the kept sheets' XML is byte-for-byte the original's (sha256 of the whole original: `f6370608a1e0dcf5e2781afc812fa789ac4d55cae6036361bbf42d41976b72a3`). It parses to the same 3,230 figures as the original. |
| `area_report_by_year.xlsx` | The State Level Household Debt Statistics 2003-2025 workbook (February 2026), unchanged (sha256 `10dbcbeee92e7c9acb7d7a37dd90d0cb26dd4b7a01b7e6f3ba2253e03275cfca`): 12,190 figures, 53 places. Puerto Rico's rows stop part way. |
