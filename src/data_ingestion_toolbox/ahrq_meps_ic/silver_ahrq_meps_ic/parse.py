"""Read one MEPS Insurance Component file into its figures.

Only the ``Total`` column, employers of every size, is read; the captured
file keeps the columns by employer size. AHRQ states each figure and its
standard error; nothing here is computed.

``--`` on a page, or ``suppressed`` in a workbook, marks a figure AHRQ
withholds for a high standard error or because no value was reported. ``*``
beside a figure means it does not meet AHRQ's standard of reliability or
precision: the figure is kept with that note.

Before 2003 the survey did not state every state. The pages end with one row
for the "States not shown separately" together; each of those states is
recorded as missing for that reason, and the row itself, which belongs to no
place, is not a figure here.

Two 2024 workbooks, Georgia's and North Carolina's, carry a wrong title over
this table. They are read because another table of the same workbook names the
state, and their figures carry a note that says so.

A file whose title, columns, places or numbers are not as expected is refused
whole, and the reason is recorded.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from decimal import Decimal
from html.parser import HTMLParser

from data_ingestion_toolbox.utility.workbook import WorkbookError, read_sheet

from ..measures import Measure, measures_for_year
from ..registry import (
    NATION,
    PLACE_BY_NAME,
    STATES,
    MepsFile,
    Place,
    PlaceWorkbook,
    TablePage,
)

SUPPRESSED = "suppressed"
NOT_SHOWN = "not_shown_separately"
_WITHHELD = frozenset({"--", "suppressed"})

RELIABILITY_NOTE = (
    "AHRQ marks this figure as not meeting its standard of reliability or precision."
)

COLUMNS = (
    "Total",
    "Less than 10 employees",
    "10-24 employees",
    "25-99 employees",
    "100-999 employees",
    "1000 or more employees",
    "Less than 50 employees",
    "50 or more employees",
)
_PAGE_HEADER = ("Division and State", *COLUMNS)
_WORKBOOK_HEADER = (
    "Table No.",
    "Table Description",
    *COLUMNS,
    *(f"Std. Err. {name}" for name in COLUMNS),
)
_SHEET = "Table II"
#: The sheet of the same workbook that names the place again.
_SECOND_SHEET = "Table V"
#: Workbooks whose Table II title AHRQ got wrong: file -> the title as it
#: stands. Read on 2026-12-23; their other tables name the right state and
#: state the same totals.
_WRONG_TITLES = {
    "2024:GA": "Table II. State of Florida, private-sector data by firm size, 2024",
    "2024:NC": "c",
}
_REST = "States not shown separately"

_NUMBER = re.compile(r"^([0-9][0-9,]*(?:\.[0-9]+)?|\.[0-9]+)(%?) ?(\*?)$")
_PAGE_TITLE = re.compile(
    r"^Table (?P<number>II\.[A-Z]\.[0-9]+) ?(?:\([0-9]{4}\))? (?P<text>.+)$"
)
_STANDARD_ERROR = re.compile(r"^standard errors? for (?P<text>.+)$", re.IGNORECASE)


class MepsFileError(ValueError):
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
    value: Decimal | None
    #: The file's own text; empty for a state the file does not show.
    value_source: str | None
    missing_reason: str | None
    standard_error: Decimal | None
    standard_error_source: str | None
    footnote: str | None

    @property
    def value_status(self) -> str:
        return "missing" if self.value is None else "valid"


@dataclass(frozen=True)
class ParsedFile:
    figures: tuple[Figure, ...]
    #: Places the file states figures for.
    place_count: int
    quarantined: Quarantined | None = None

    @property
    def rejected(self) -> bool:
        return self.quarantined is not None


def _number(text: str, *, percent: bool, where: str) -> tuple[Decimal | None, bool]:
    """The number a cell states, and whether AHRQ marks it unreliable."""
    if text in _WITHHELD:
        return None, False
    match = _NUMBER.match(text)
    if match is None or bool(match.group(2)) != percent:
        raise MepsFileError("unreadable_number", f"{where}: {text[:40]!r}")
    return Decimal(match.group(1).replace(",", "")), bool(match.group(3))


def _figure(measure: Measure, place: Place, value_text: str, error_text: str) -> Figure:
    where = f"table {measure.table_number}, {place.name}"
    percent = measure.unit == "percent"
    value, flagged = _number(value_text, percent=percent, where=where)
    error, _ = _number(error_text, percent=percent, where=f"{where}, standard error")
    if percent and value is not None and value > 100:
        raise MepsFileError("impossible_share", f"{where}: {value_text}")
    return Figure(
        place,
        measure.metric_key,
        value,
        value_text,
        None if value is not None else SUPPRESSED,
        error,
        error_text,
        RELIABILITY_NOTE if flagged else None,
    )


def _check_title(measure: Measure, number: str, text: str) -> None:
    if (
        number != measure.table_number
        or not text.lower().startswith(measure.title_start.lower())
        or measure.coverage_word not in text.lower()
    ):
        raise MepsFileError(
            "unexpected_table", f"table {number} is titled {text[:120]!r}"
        )


class _Rows(HTMLParser):
    """The rows of a page's tables, each a list of its cells' text."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.rows: list[list[str]] = []
        self._open: list[list[str] | None] = []

    def _close_row(self) -> None:
        row = self._open[-1]
        if row:
            self.rows.append([" ".join(cell.split()) for cell in row])
        self._open[-1] = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "table":
            self._open.append(None)
        elif not self._open:
            return
        elif tag in ("tr", "caption"):
            self._close_row()
            self._open[-1] = [""] if tag == "caption" else []
        elif tag in ("td", "th"):
            row = self._open[-1]
            if row is None:
                row = self._open[-1] = []
            row.append("")

    def handle_endtag(self, tag: str) -> None:
        if self._open and tag in ("tr", "caption", "table"):
            self._close_row()
            if tag == "table":
                self._open.pop()

    def handle_data(self, data: str) -> None:
        if self._open and self._open[-1]:
            self._open[-1][-1] += data


def _cells(row: list[str]) -> list[str]:
    """A row's cells, without the empty ones a page uses for spacing."""
    cells: list[str] = []
    for cell in row:
        if cell == "*" and cells:
            # Some years give the mark a cell of its own.
            cells[-1] += "*"
        elif cell:
            cells.append(cell)
    return cells


def _read_page(item: TablePage, payload: bytes) -> tuple[Figure, ...]:
    reader = _Rows()
    # The pages declare ISO-8859-1; browsers read that as Windows-1252.
    reader.feed(payload.decode("cp1252"))
    reader.close()

    #: "value" and "error" -> {place name: the Total column's text}.
    totals: dict[str, dict[str, str]] = {}
    current: dict[str, str] | None = None
    for row in reader.rows:
        cells = _cells(row)
        if not cells:
            continue
        title = _PAGE_TITLE.match(cells[0]) if len(cells) == 1 else None
        if title is not None:
            text = title.group("text")
            error = _STANDARD_ERROR.match(text)
            _check_title(
                item.measure,
                title.group("number"),
                error.group("text") if error else text,
            )
            if f"United States, {item.year}" not in text:
                raise MepsFileError("unexpected_year", f"titled {cells[0][-60:]!r}")
            kind = "error" if error else "value"
            if kind in totals:
                raise MepsFileError("repeated_table", f"two {kind} tables")
            current = totals[kind] = {}
        elif cells[0] == _PAGE_HEADER[0]:
            # "10 - 24 employees" in 1999 to 2001.
            header = tuple(cell.replace(" - ", "-") for cell in cells)
            if current is None or header != _PAGE_HEADER:
                raise MepsFileError("unexpected_columns", f"columns are {cells[:9]}")
        elif cells[0] in PLACE_BY_NAME or cells[0] == _REST:
            if current is None or len(cells) != len(_PAGE_HEADER):
                raise MepsFileError(
                    "unexpected_row", f"{cells[0]} has {len(cells) - 1} figures"
                )
            if cells[0] in current:
                raise MepsFileError("repeated_place", f"two rows for {cells[0]}")
            current[cells[0]] = cells[1]
        elif len(cells) > 1:
            raise MepsFileError("unknown_place", f"a row for {cells[0][:60]!r}")

    values, errors = totals.get("value", {}), totals.get("error", {})
    if NATION.name not in values:
        raise MepsFileError("table_missing", "no row for the United States")
    if values.keys() != errors.keys():
        raise MepsFileError(
            "tables_disagree", "the figures and standard errors list different places"
        )
    unshown = [state for state in STATES if state.name not in values]
    if bool(unshown) != (_REST in values):
        raise MepsFileError(
            "places_missing", f"{len(unshown)} states have no row of their own"
        )
    return (
        *(
            _figure(item.measure, PLACE_BY_NAME[name], text, errors[name])
            for name, text in values.items()
            if name != _REST
        ),
        *(
            Figure(
                state, item.measure.metric_key, None, None, NOT_SHOWN, None, None, None
            )
            for state in unshown
        ),
    )


def _named_again(item: PlaceWorkbook, payload: bytes) -> bool:
    """Whether the workbook's second title names the place and year asked for."""
    _number_of_row, row = next(read_sheet(payload, _SECOND_SHEET), (0, {}))
    title = row[1].value if 1 in row else ""
    return title.startswith(
        f"Table V. State of {item.place.name}, "
    ) and title.strip().endswith(str(item.year))


def _read_workbook(item: PlaceWorkbook, payload: bytes) -> tuple[Figure, ...]:
    wanted = {measure.table_number: measure for measure in measures_for_year(item.year)}
    found: dict[str, Figure] = {}
    header_seen = False
    note: str | None = None
    for row_number, row in read_sheet(payload, _SHEET):
        cells = {number: " ".join(cell.value.split()) for number, cell in row.items()}
        if row_number == 1:
            title = re.sub(r"\s*,\s*", ", ", cells.get(1, ""))
            expected = (
                f"Table II. State of {item.place.name}, private-sector data by "
                f"firm size, {item.year}"
            )
            if title != expected:
                if _WRONG_TITLES.get(item.key) != title or not _named_again(
                    item, payload
                ):
                    raise MepsFileError("unexpected_place", f"titled {title[:120]!r}")
                note = (
                    f"AHRQ's workbook for {item.place.name} titles this table "
                    f"{title!r}; its other tables name {item.place.name}."
                )
            continue
        if row_number == 2:
            header = tuple(
                cells.get(n, "") for n in range(1, len(_WORKBOOK_HEADER) + 1)
            )
            if header != _WORKBOOK_HEADER:
                raise MepsFileError("unexpected_columns", f"columns are {header[:4]}")
            header_seen = True
            continue
        measure = wanted.get(cells.get(1, ""))
        if measure is None:
            continue
        if not header_seen or measure.table_number in found:
            raise MepsFileError("repeated_table", f"table {measure.table_number}")
        _check_title(measure, measure.table_number, cells.get(2, ""))
        found[measure.table_number] = _figure(
            measure,
            item.place,
            cells.get(3, ""),
            cells.get(3 + len(COLUMNS), ""),
        )
    if found.keys() != wanted.keys():
        raise MepsFileError(
            "table_missing", f"no table {sorted(wanted.keys() - found.keys())}"
        )
    if note is not None:
        return tuple(
            replace(figure, footnote=" ".join(filter(None, (figure.footnote, note))))
            for figure in found.values()
        )
    return tuple(found.values())


def parse_file(item: MepsFile, payload: bytes) -> ParsedFile:
    """The figures of one captured file, or why it was refused."""
    try:
        figures = (
            _read_page(item, payload)
            if isinstance(item, TablePage)
            else _read_workbook(item, payload)
        )
    except MepsFileError as exc:
        return ParsedFile((), 0, Quarantined(exc.code, str(exc)))
    except (WorkbookError, UnicodeDecodeError) as exc:
        code = getattr(exc, "code", "undecodable")
        return ParsedFile((), 0, Quarantined(str(code), "the file cannot be read"))
    return ParsedFile(
        figures,
        len({f.place for f in figures if f.missing_reason != NOT_SHOWN}),
    )
