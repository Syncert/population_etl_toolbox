# MEPS Insurance Component fixtures

AHRQ's own state tables, fetched on OFFICE_LAB from `https://meps.ahrq.gov` on
2026-12-23, because the cloud build host cannot reach that site. Every row and
every figure is AHRQ's.

A page keeps its data table whole, with its text and table structure; styling
tags, tag attributes and the page around the table are not kept. A workbook is
written again from every row of its `Table II` sheet; the other sheets are not
kept. Each kept file parses to the same figures as the file it comes from.

| File | What it shows |
| --- | --- |
| `1996/tiic2.htm` | 40 states and one row for the rest together; marks of low reliability in their own cells (WA, WV) |
| `1999/tiic2.htm` | Unclosed cells and spacing cells; `10 - 24 employees` |
| `2002/tiif2.htm` | First deductible year; 43 states and one row for the rest; a marked figure (HI) |
| `2020/tiid1.htm` | Last page year; every state |
| `2021/Wisconsin2021.xlsx` | First workbook year |
| `2024/Georgia2024.xlsx` | A wrong title: the table says Florida. Its `Table V` sheet, which says Georgia, is kept too |
| `2025/UnitedStates2025.xlsx`, `2025/Wisconsin2025.xlsx` | Newest year |
