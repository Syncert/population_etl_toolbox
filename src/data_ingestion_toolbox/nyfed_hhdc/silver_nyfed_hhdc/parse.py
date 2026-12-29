"""Read one New York Fed household debt workbook into its figures.

Nothing here computes a figure. A number cell keeps the file's own text as
``value_source``; its value is the shortest decimal that is the same binary
number Excel stores (``8.8800000000000008`` is ``8.88``, ``6.129123390112173``
keeps every digit), which is the number the New York Fed published. A formula
cell (the report's Total column) is read by its cached value, as written.

Report workbook: each registered sheet is found by its title in the first
cell (sheet names have moved between editions), must have the unit line and
every registered column header, and must list every quarter from 2003 Q1 to
the report's own quarter, in order, with nothing after. A blank cell is a
figure the New York Fed does not state (student loans before 2004 in the flow
tables) and is ``missing`` with ``not_published``.

State workbook: each registered sheet must have a ``state`` header row of
``Q4_<year>`` columns from 2003, every year in order and the same years in
every sheet, and a row for each of the 50 states, the District of Columbia and
``allUS``; Puerto Rico's row is read where it is present. A blank cell is
``missing`` with ``not_published``. The cover sheet names the edition and the
month it was posted; its years must agree with the sheets.

Anything else -- a missing sheet, header, place or quarter, a repeated row,
text where a number belongs -- refuses the whole file, with the reason.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from decimal import Decimal

from data_ingestion_toolbox.utility.workbook import (
    Cell,
    WorkbookError,
    read_sheet,
    sheet_names,
)

from ..measures import REPORT_TABLES, STATE_TABLES, Table
from ..registry import (
    NATION,
    PLACE_BY_CODE,
    REQUIRED_PLACES,
    HhdcFile,
    Place,
    ReportWorkbook,
)

NOT_PUBLISHED = "not_published"
FIRST_YEAR = 2003

_QUARTER = re.compile(r"^(\d\d):Q([1-4])$")
_STATE_YEAR = re.compile(r"^Q4_(\d{4})$")
_MONTH_YEAR = re.compile(
    r"\b(January|February|March|April|May|June|July|August|September|October|November|"
    r"December) (\d{4})\b"
)
_EDITION = re.compile(r"State Level Household Debt Statistics (\d{4})-(\d{4})")


class HhdcFileError(ValueError):
    """The file as a whole is not what was registered."""

    def __init__(self, code: str, summary: str) -> None:
        self.code = code
        super().__init__(summary)


@dataclass(frozen=True)
class Quarantined:
    error_code: str
    error_summary: str


@dataclass(frozen=True)
class Figure:
    place: Place
    metric_key: str
    year: int
    quarter: int
    value: Decimal | None
    value_source: str | None
    missing_reason: str | None

    @property
    def value_status(self) -> str:
        return "missing" if self.value is None else "valid"


@dataclass(frozen=True)
class ParsedFile:
    figures: tuple[Figure, ...]
    place_count: int
    #: The edition as the file names it, and the year of its copyright notice.
    edition: str | None = None
    edition_year: int | None = None
    quarantined: Quarantined | None = None

    @property
    def rejected(self) -> bool:
        return self.quarantined is not None


def _norm(text: str) -> str:
    return " ".join(text.split()).casefold()


def _number(cell: Cell, *, where: str) -> Decimal:
    if cell.kind != "number":
        raise HhdcFileError("unreadable_number", f"{where}: {cell.value[:40]!r}")
    try:
        stored = float(cell.value)
    except ValueError as exc:
        raise HhdcFileError(
            "unreadable_number", f"{where}: {cell.value[:40]!r}"
        ) from exc
    if not math.isfinite(stored):
        raise HhdcFileError("unreadable_number", f"{where}: {cell.value[:40]!r}")
    value = Decimal(repr(stored))
    # ``5125500.0`` is the whole number the file stores.
    return value.quantize(Decimal(1)) if value == value.to_integral_value() else value


def _rows(raw_bytes: bytes, sheet: str) -> list[tuple[int, dict[int, Cell]]]:
    return [(number, cells) for number, cells in read_sheet(raw_bytes, sheet) if cells]


def _text(cells: dict[int, Cell], column: int) -> str:
    cell = cells.get(column)
    return cell.value.strip() if cell is not None and cell.kind == "text" else ""


def _figure(
    place: Place, key: str, year: int, quarter: int, cell: Cell | None, where: str
) -> Figure:
    if cell is None or (cell.kind == "text" and not cell.value.strip()):
        return Figure(place, key, year, quarter, None, None, NOT_PUBLISHED)
    return Figure(
        place, key, year, quarter, _number(cell, where=where), cell.value, None
    )


# -- the quarterly report ------------------------------------------------------


def _find_report_sheets(raw_bytes: bytes) -> dict[str, str]:
    """Registered title -> the sheet whose first cell states it."""
    wanted = {_norm(table.title): table.title for table in REPORT_TABLES}
    found: dict[str, str] = {}
    for name in sheet_names(raw_bytes):
        for _number_, cells in read_sheet(raw_bytes, name):
            if cells:
                title = _norm(_text(cells, 1))
                if title in wanted:
                    if wanted[title] in found:
                        raise HhdcFileError(
                            "repeated_table", f"two sheets titled {title!r}"
                        )
                    found[wanted[title]] = name
                break
    missing = [table.title for table in REPORT_TABLES if table.title not in found]
    if missing:
        raise HhdcFileError("table_missing", f"no sheet titled {missing[0]!r}")
    return found


def _report_edition(raw_bytes: bytes) -> tuple[str, int]:
    names = sheet_names(raw_bytes)
    if "TABLE OF CONTENTS" not in names:
        raise HhdcFileError("edition_missing", "no TABLE OF CONTENTS sheet")
    for _row, cells in _rows(raw_bytes, "TABLE OF CONTENTS")[:8]:
        for cell in cells.values():
            match = (
                _MONTH_YEAR.fullmatch(cell.value.strip())
                if cell.kind == "text"
                else None
            )
            if match:
                return (
                    f"Quarterly Report on Household Debt and Credit, {match.group(0)}",
                    int(match.group(2)),
                )
    raise HhdcFileError("edition_missing", "the contents sheet names no month")


def _read_report_table(
    raw_bytes: bytes, sheet: str, table: Table, item: ReportWorkbook
) -> list[Figure]:
    rows = _rows(raw_bytes, sheet)
    if not any(
        _norm(_text(cells, 1)) == _norm(table.unit_line or "") for _r, cells in rows[:4]
    ):
        raise HhdcFileError(
            "unit_changed", f"{sheet}: unit line is not {table.unit_line!r}"
        )
    header_row = None
    columns: dict[str, int] = {}
    for number, cells in rows[:8]:
        labels = {
            _norm(cell.value): column for column, cell in cells.items() if column > 1
        }
        if all(_norm(header) in labels for header, _key, _label in table.columns):
            header_row = number
            columns = {
                header: labels[_norm(header)] for header, _key, _label in table.columns
            }
            break
    if header_row is None:
        raise HhdcFileError("columns_changed", f"{sheet}: registered columns not found")
    figures: list[Figure] = []
    expected = (FIRST_YEAR, 1)
    last = (item.year, item.quarter)
    finished = False
    for number, cells in rows:
        if number <= header_row:
            continue
        label = _text(cells, 1)
        match = _QUARTER.match(label)
        if match is None:
            if label or any(column in cells for column in columns.values()):
                raise HhdcFileError(
                    "unexpected_row", f"{sheet} row {number}: {label[:40]!r}"
                )
            continue
        year, quarter = 2000 + int(match.group(1)), int(match.group(2))
        if finished:
            raise HhdcFileError(
                "quarter_mismatch",
                f"{sheet} row {number}: {label} is past the report's quarter {item.release_label}",
            )
        if (year, quarter) != expected:
            raise HhdcFileError(
                "quarters_out_of_order",
                f"{sheet} row {number}: {label} after {expected}",
            )
        for header, key, _label in table.columns:
            figures.append(
                _figure(
                    NATION,
                    key,
                    year,
                    quarter,
                    cells.get(columns[header]),
                    f"{sheet} row {number} {header}",
                )
            )
        finished = (year, quarter) == last
        expected = (year + 1, 1) if quarter == 4 else (year, quarter + 1)
    if not finished:
        raise HhdcFileError(
            "quarter_mismatch",
            f"{sheet} does not end at the report's quarter {item.release_label}",
        )
    return figures


def _parse_report(item: ReportWorkbook, raw_bytes: bytes) -> ParsedFile:
    edition, edition_year = _report_edition(raw_bytes)
    sheets = _find_report_sheets(raw_bytes)
    figures: list[Figure] = []
    for table in REPORT_TABLES:
        figures.extend(_read_report_table(raw_bytes, sheets[table.title], table, item))
    return ParsedFile(tuple(figures), 1, edition, edition_year)


# -- the state workbook ---------------------------------------------------------


def _state_edition(raw_bytes: bytes) -> tuple[str, int, int]:
    if "Cover Sheet" not in sheet_names(raw_bytes):
        raise HhdcFileError("edition_missing", "no Cover Sheet")
    text = " ".join(
        cell.value
        for _row, cells in _rows(raw_bytes, "Cover Sheet")
        for cell in cells.values()
    )
    edition = _EDITION.search(text)
    posted = _MONTH_YEAR.search(text)
    if edition is None or posted is None or int(edition.group(1)) != FIRST_YEAR:
        raise HhdcFileError(
            "edition_missing", "the cover names no 2003-<year> edition and month"
        )
    name = f"{edition.group(0)}, {posted.group(0)}"
    return name, int(edition.group(2)), int(posted.group(2))


def _read_state_table(
    raw_bytes: bytes, table: Table
) -> tuple[list[Figure], int, set[str]]:
    rows = _rows(raw_bytes, table.title)
    header = next(
        ((number, cells) for number, cells in rows if _text(cells, 1) == "state"), None
    )
    if header is None:
        raise HhdcFileError("columns_changed", f"{table.title}: no 'state' header row")
    header_row, header_cells = header
    years: dict[int, int] = {}
    for column in sorted(header_cells):
        if column == 1:
            continue
        match = _STATE_YEAR.match(header_cells[column].value.strip())
        if match is None:
            raise HhdcFileError(
                "columns_changed",
                f"{table.title}: header {header_cells[column].value[:20]!r}",
            )
        years[column] = int(match.group(1))
    ordered = list(years.values())
    if not ordered or ordered != list(range(FIRST_YEAR, FIRST_YEAR + len(ordered))):
        raise HhdcFileError(
            "columns_changed", f"{table.title}: years are not 2003 on, in order"
        )
    (_header, key, _label) = table.columns[0]
    figures: list[Figure] = []
    seen: set[str] = set()
    for number, cells in rows:
        if number <= header_row:
            continue
        code = _text(cells, 1)
        if not code:
            if any(column in cells for column in years):
                raise HhdcFileError(
                    "unexpected_row", f"{table.title} row {number}: no place"
                )
            continue
        place = PLACE_BY_CODE.get(code)
        if place is None:
            raise HhdcFileError(
                "unknown_place", f"{table.title} row {number}: {code[:20]!r}"
            )
        if code in seen:
            raise HhdcFileError("repeated_place", f"{table.title}: {code} twice")
        seen.add(code)
        extra = [column for column in cells if column > 1 and column not in years]
        if extra:
            raise HhdcFileError(
                "unexpected_cell", f"{table.title} row {number}: past the years"
            )
        for column, year in years.items():
            figures.append(
                _figure(
                    place,
                    key,
                    year,
                    4,
                    cells.get(column),
                    f"{table.title} {code} {year}",
                )
            )
    missing = sorted(REQUIRED_PLACES - seen)
    if missing:
        raise HhdcFileError("place_missing", f"{table.title}: no row for {missing[0]}")
    return figures, ordered[-1], seen


def _parse_state(raw_bytes: bytes) -> ParsedFile:
    edition, last_year, posted_year = _state_edition(raw_bytes)
    names = set(sheet_names(raw_bytes))
    figures: list[Figure] = []
    places: set[str] = set()
    for table in STATE_TABLES:
        if table.title not in names:
            raise HhdcFileError("table_missing", f"no sheet {table.title!r}")
        read, through, seen = _read_state_table(raw_bytes, table)
        if through != last_year:
            raise HhdcFileError(
                "years_disagree",
                f"{table.title} ends {through}, the cover says {last_year}",
            )
        figures.extend(read)
        places |= seen
    return ParsedFile(tuple(figures), len(places), edition, posted_year)


def parse_file(item: HhdcFile, raw_bytes: bytes) -> ParsedFile:
    """Every figure of a registered file, or the reason the file is refused."""
    try:
        if isinstance(item, ReportWorkbook):
            return _parse_report(item, raw_bytes)
        return _parse_state(raw_bytes)
    except WorkbookError as exc:
        return ParsedFile(
            (), 0, quarantined=Quarantined(exc.code, f"{item.key}: {exc.code}")
        )
    except HhdcFileError as exc:
        return ParsedFile((), 0, quarantined=Quarantined(exc.code, str(exc)))
