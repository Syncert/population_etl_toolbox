"""Parse one study's captured files into areas, groups and figures.

ARDA study files (1952-2010): the Stata dataset gives each area's row and the
codebook each variable's full label, in the same order. A label names one
figure (churches or congregations, members, adherents, a rate of adherence
per 1,000, or the population) and the group it is for; the study's own
totals name "all denominations" (or no group). The group is keyed by the
variable name without its figure ending (``SBC_M`` and ``SBC_C`` are both
``SBC``), so one group's figures stay together even where ARDA truncated or
annotated one of its labels. A variable that names no figure and is not one
of the study's registered area variables sets the whole file aside: a new
column is never guessed at.

A group's figures in an area are written only when at least one of them is
published and not zero; a group with nothing in the area (the older files
write zeros for every group in every county) writes nothing there. Totals
and the population are always written as published.

The 2020 ASARB workbooks are read sheet by sheet: totals by nation, state and
county from the summaries, and each group by area from the group detail. A
group's adherent figures are empty where it reported congregations only;
they are kept as ``not_reported``, never zero.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

from data_ingestion_toolbox.utility.stata import Dataset, StataFormatError, read_dta
from data_ingestion_toolbox.utility.workbook import WorkbookError, read_sheet

from ..registry import (
    NAME_SUFFIXES,
    STATE_NAME_FIPS,
    USRC_GROUP_COLUMNS,
    USRC_GROUP_SHEETS,
    USRC_SUMMARY_COLUMNS,
    USRC_SUMMARY_SHEETS,
    AreaColumns,
    Study,
)

ALL_GROUPS = "ALL"
ALL_GROUPS_LABEL = "All reporting groups"


@dataclass(frozen=True)
class Area:
    geo_level: str
    source_area: str
    area_name: str | None
    geo_id: str


@dataclass(frozen=True)
class Group:
    group_key: str
    group_label: str
    group_kind: str  # all, family or body
    group_note: str | None = None
    denomination_code: str | None = None


@dataclass(frozen=True)
class Figure:
    geo_level: str
    source_area: str
    group_key: str
    measure_id: str
    source_variable: str
    source_row_index: int
    value_source: str | None
    value: Decimal | None
    value_status: str  # valid or not_reported


@dataclass(frozen=True)
class SetAside:
    file_key: str
    source_row_index: int
    error_code: str
    error_summary: str


@dataclass
class ParsedStudy:
    study_key: str
    areas: dict[tuple[str, str], Area] = field(default_factory=dict)
    groups: dict[str, Group] = field(default_factory=dict)
    figures: list[Figure] = field(default_factory=list)
    set_aside: list[SetAside] = field(default_factory=list)
    #: Area rows read across the study's data files.
    row_count: int = 0
    text_encoding: str | None = None

    @property
    def whole_file_set_aside(self) -> bool:
        return any(item.source_row_index == 0 for item in self.set_aside)


# --------------------------------------------------------------------------
# Labels
# --------------------------------------------------------------------------

_FIGURES: tuple[tuple[str, re.Pattern[str]], ...] = (
    # ARDA's 2000 codebook misspells two rates: "Rate of populations per
    # 1000" and "Rates of aherence".
    (
        "adherents_per_1000",
        re.compile(
            r"rates? of (a?d?herence|aherence|populations?)\b"
            r"(\s+per\s+1,?000(\s+population)?)?",
            re.IGNORECASE,
        ),
    ),
    (
        "congregations",
        re.compile(r"(total\s+)?number\s+of\s+(churches|congregations)", re.IGNORECASE),
    ),
    ("members", re.compile(r"(total\s+)?(number\s+of\s+)?members\b", re.IGNORECASE)),
    (
        "adherents",
        re.compile(r"(total\s+)?(number\s+of\s+)?adherents\b", re.IGNORECASE),
    ),
    ("study_population", re.compile(r"\bpop[uo]lation\b", re.IGNORECASE)),
)
_ALL = re.compile(
    r"^\(?all\s+(denominations(/groups)?|churches|members|adherents|denom\w*)\)?$",
    re.IGNORECASE,
)
_DENOMINATION_CODE = re.compile(
    r"(?:--|—)?\s*Denomination\s+Code\s*(\d*)", re.IGNORECASE
)
_YEAR = re.compile(r"\(?\b(18|19|20)\d\d\b\)?,?")
_EDGES = re.compile(r"^[\s\-—–,;:]+|[\s\-—–,;:]+$")
_NOTE = re.compile(r";\s*\(*\s*(Note:.*)$", re.IGNORECASE | re.DOTALL)


@dataclass(frozen=True)
class Variable:
    name: str
    measure_id: str
    group_key: str
    group_label: str
    group_note: str | None
    denomination_code: str | None


def read_codebook(raw_bytes: bytes) -> tuple[list[tuple[int, str, str]], str]:
    """(position, name, label) for each codebook entry, and the text encoding."""
    for encoding in ("utf-8", "cp1252"):
        try:
            text = raw_bytes.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    else:
        raise ValueError("undecodable_codebook")
    text = text.replace("\r\n", "\n")
    entries = [
        (int(number), name, " ".join(label.split()))
        for number, name, label in re.findall(
            r"^(\d+)\) (\S+)\n(.*?)(?=\n\s*\n|\Z)", text, re.MULTILINE | re.DOTALL
        )
    ]
    return entries, encoding


def _figure_of(label: str, name: str) -> tuple[str, re.Match[str] | None] | None:
    found: list[tuple[int, str, re.Match[str]]] = []
    for measure_id, pattern in _FIGURES:
        match = pattern.search(label)
        if match is not None:
            found.append((match.start(), measure_id, match))
    if found:
        _start, measure_id, match = min(found, key=lambda item: item[0])
        return measure_id, match
    bare = re.sub(r"_20\d\d$", "", name)
    for measure_id, suffixes in NAME_SUFFIXES.items():
        for suffix in sorted(suffixes, key=len, reverse=True):
            if len(suffix) > 1 and bare.lower().endswith(suffix):
                return measure_id, None
    return None


def _group_key(name: str, measure_id: str) -> str:
    """The variable name without its figure ending: ``SBC_M`` -> ``SBC``."""
    bare = re.sub(r"_20\d\d$", "", name)
    for suffix in sorted(NAME_SUFFIXES.get(measure_id, ()), key=len, reverse=True):
        match = re.fullmatch(rf"(.+?)[_@-]?{suffix}(\d?)", bare, re.IGNORECASE)
        if match is not None:
            stem = match.group(1) + (f"#{match.group(2)}" if match.group(2) else "")
            return stem.upper().replace("-", "_").replace("@", "_")
    return bare.upper()


def classify(name: str, label: str) -> Variable | None:
    """The figure and group a variable holds, or None when it names no figure."""
    figure = _figure_of(label, name)
    if figure is None:
        return None
    measure_id, match = figure
    if measure_id == "study_population":
        return Variable(name, measure_id, ALL_GROUPS, ALL_GROUPS_LABEL, None, None)
    rest = (
        label if match is None else f"{label[: match.start()]} {label[match.end() :]}"
    )
    code_match = _DENOMINATION_CODE.search(rest)
    code = code_match.group(1) or None if code_match else None
    rest = _DENOMINATION_CODE.sub("", rest)
    note_match = _NOTE.search(rest)
    note = note_match.group(1).strip().rstrip(")").strip() if note_match else None
    if note_match:
        rest = rest[: note_match.start()]
    rest = _YEAR.sub("", rest)
    rest = re.sub(r"(--|—)", " -- ", rest)
    parts = [_EDGES.sub("", part) for part in rest.split(" -- ")]
    parts = [part for part in parts if part]
    group_label = " -- ".join(parts)
    if (
        not group_label
        or _ALL.match(group_label)
        or (
            match is not None
            and match.group(0).lower().startswith("total")
            and not parts
        )
    ):
        return Variable(name, measure_id, ALL_GROUPS, ALL_GROUPS_LABEL, None, None)
    if any(_ALL.match(part) for part in parts):
        return Variable(name, measure_id, ALL_GROUPS, ALL_GROUPS_LABEL, None, None)
    return Variable(
        name,
        measure_id,
        _group_key(name, measure_id),
        group_label,
        note,
        code,
    )


# --------------------------------------------------------------------------
# Values
# --------------------------------------------------------------------------


def _text_of(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, float):
        if value.is_integer():
            return str(int(value))
        return repr(value)
    return str(value)


def _decimal(text: str | None) -> Decimal | None:
    if text is None or text == "":
        return None
    try:
        number = Decimal(text)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def county_geo_id(fips: str) -> str:
    return f"state:{fips[:2]}|county:{fips[2:]}"


def state_geo_id(fips: str) -> str:
    return f"state:{fips}"


NATION_GEO_ID = "us:1"


def _area_of(
    record: Mapping[str, object], columns: AreaColumns
) -> tuple[str, str | None, str] | None:
    """(source area text, area name, geo id) for an ARDA row, or None."""
    name = record.get(columns.name) if columns.name else None
    name_text = str(name).strip() if isinstance(name, str) and name.strip() else None
    if columns.level == "county":
        if columns.fips:
            raw = record.get(columns.fips)
            if not isinstance(raw, int) or not 1000 <= raw <= 99999:
                return None
            fips = f"{raw:05d}"
        else:
            state = record.get(columns.state or "")
            county = record.get(columns.county or "")
            if not isinstance(state, int) or not isinstance(county, int):
                return None
            if not 1 <= state <= 99 or not 0 <= county <= 999:
                return None
            fips = f"{state:02d}{county:03d}"
        return fips, name_text, county_geo_id(fips)
    if columns.state_name:
        raw_name = record.get(columns.state_name)
        if not isinstance(raw_name, str):
            return None
        fips = STATE_NAME_FIPS.get(raw_name.strip().upper())
        if fips is None:
            return None
        return fips, raw_name.strip(), state_geo_id(fips)
    raw = record.get(columns.state or "")
    if not isinstance(raw, int) or not 1 <= raw <= 99:
        return None
    fips = f"{raw:02d}"
    return fips, name_text, state_geo_id(fips)


def _keep_group_figures(figures: Iterable[Figure]) -> Iterator[Figure]:
    """A group's figures in one area, unless none is published and non-zero."""
    figures = list(figures)
    if any(f.value is not None and f.value != 0 for f in figures):
        yield from figures


def parse_arda_study(
    registered: Study, *, dta_bytes: bytes, codebook_bytes: bytes
) -> ParsedStudy:
    """Parse one ARDA Stata file with its codebook."""
    parsed = ParsedStudy(registered.study_key)
    file_key = next(f.file_key for f in registered.files if f.kind == "dta")
    columns = registered.areas
    if columns is None:
        raise ValueError(f"{registered.study_key} registers no area columns")
    try:
        dataset: Dataset = read_dta(dta_bytes)
    except StataFormatError as exc:
        parsed.set_aside.append(SetAside(file_key, 0, "unreadable_stata", exc.code))
        return parsed
    try:
        entries, codebook_encoding = read_codebook(codebook_bytes)
    except ValueError:
        parsed.set_aside.append(
            SetAside(file_key, 0, "unreadable_codebook", "codebook text unreadable")
        )
        return parsed
    parsed.text_encoding = dataset.text_encoding
    parsed.row_count = dataset.observation_count
    if len(entries) != len(dataset.variables) or any(
        _normal(name) != _normal(variable.name)
        for (_n, name, _l), variable in zip(entries, dataset.variables, strict=False)
    ):
        parsed.set_aside.append(
            SetAside(
                file_key,
                0,
                "codebook_mismatch",
                f"codebook lists {len(entries)} variables, the file {len(dataset.variables)}",
            )
        )
        return parsed

    area_variables = {
        name
        for name in (
            columns.fips,
            columns.state,
            columns.county,
            columns.name,
            columns.state_name,
        )
        if name
    } | set(registered.id_variables)
    readers: list[Variable] = []
    for (_n, _name, label), variable in zip(entries, dataset.variables, strict=True):
        if (
            variable.name in area_variables
            or variable.name in registered.skipped_variables
        ):
            continue
        if variable.kind == "str":
            continue
        classified = classify(variable.name, label)
        if classified is None:
            parsed.set_aside.append(
                SetAside(
                    file_key,
                    0,
                    "unregistered_variable",
                    f"{variable.name} names no registered figure",
                )
            )
            return parsed
        readers.append(classified)

    seen: set[tuple[str, str]] = set()
    for reader in readers:
        if (reader.group_key, reader.measure_id) in seen:
            parsed.set_aside.append(
                SetAside(
                    file_key,
                    0,
                    "repeated_figure",
                    f"{reader.name} repeats {reader.group_key} {reader.measure_id}",
                )
            )
            return parsed
        seen.add((reader.group_key, reader.measure_id))
        if reader.group_key not in parsed.groups or (
            reader.measure_id == "congregations"
        ):
            kind = (
                "all"
                if reader.group_key == ALL_GROUPS
                else "family"
                if reader.group_key in registered.families
                else "body"
            )
            previous = parsed.groups.get(reader.group_key)
            parsed.groups[reader.group_key] = Group(
                reader.group_key,
                reader.group_label,
                kind,
                reader.group_note or (previous.group_note if previous else None),
                reader.denomination_code
                or (previous.denomination_code if previous else None),
            )
        elif reader.group_note and not parsed.groups[reader.group_key].group_note:
            group = parsed.groups[reader.group_key]
            parsed.groups[reader.group_key] = Group(
                group.group_key,
                group.group_label,
                group.group_kind,
                reader.group_note,
                group.denomination_code,
            )
    del codebook_encoding

    level = columns.level
    for row_index, record in enumerate(dataset.records(), start=1):
        area = _area_of(record, columns)
        if area is None:
            parsed.set_aside.append(
                SetAside(file_key, row_index, "unreadable_area", "no area code")
            )
            continue
        source_area, area_name, geo_id = area
        if (level, source_area) in parsed.areas:
            parsed.set_aside.append(
                SetAside(file_key, row_index, "repeated_area", source_area)
            )
            continue
        parsed.areas[(level, source_area)] = Area(level, source_area, area_name, geo_id)
        by_group: dict[str, list[Figure]] = {}
        for reader in readers:
            text = _text_of(record[reader.name])
            if text is None:
                continue
            by_group.setdefault(reader.group_key, []).append(
                Figure(
                    level,
                    source_area,
                    reader.group_key,
                    reader.measure_id,
                    reader.name,
                    row_index,
                    text,
                    _decimal(text),
                    "valid",
                )
            )
        for group_key, figures in by_group.items():
            if group_key == ALL_GROUPS:
                parsed.figures.extend(figures)
            else:
                parsed.figures.extend(_keep_group_figures(figures))
    return parsed


def _normal(name: str) -> str:
    return name.upper().replace("@", "_").replace("-", "_")


# --------------------------------------------------------------------------
# 2020 ASARB workbooks
# --------------------------------------------------------------------------


def _cell_text(cells: Mapping[int, object], column: int | None) -> str | None:
    if column is None:
        return None
    cell = cells.get(column)
    if cell is None:
        return None
    text = getattr(cell, "value", None)
    if text is None:
        return None
    text = str(text).strip()
    return text or None


def _rows(raw: bytes, sheet: str) -> Iterator[tuple[int, dict[int, object]]]:
    yield from read_sheet(raw, sheet)


def _usrc_area(
    level: str, cells: Mapping[int, object], header: Mapping[str, int]
) -> tuple[str, str | None, str] | None:
    if level == "nation":
        return "US", "United States", NATION_GEO_ID
    if level == "state":
        code = _cell_text(cells, header.get("State Code") or header.get("StateCode"))
        if code is None or not re.fullmatch(r"\d{1,2}", code):
            return None
        fips = code.zfill(2)
        return fips, _cell_text(cells, header.get("State Name")), state_geo_id(fips)
    code = _cell_text(cells, header.get("FIPS"))
    if code is None or not re.fullmatch(r"\d{4,5}", code):
        return None
    fips = code.zfill(5)
    name = _cell_text(cells, header.get("County Name"))
    state = _cell_text(cells, header.get("State Name"))
    label = f"{name}, {state}" if name and state else name
    return fips, label, county_geo_id(fips)


def parse_usrc_2020(
    registered: Study, *, summaries: bytes, group_detail: bytes
) -> ParsedStudy:
    """Parse ASARB's 2020 summaries and group-detail workbooks."""
    parsed = ParsedStudy(registered.study_key, text_encoding="utf-8")
    parsed.groups[ALL_GROUPS] = Group(ALL_GROUPS, ALL_GROUPS_LABEL, "all")
    jobs = (
        [("usrc2020:summaries", summaries, level, sheet, USRC_SUMMARY_COLUMNS, False)
         for level, sheet in USRC_SUMMARY_SHEETS]
        + [("usrc2020:group_detail", group_detail, level, sheet, USRC_GROUP_COLUMNS, True)
           for level, sheet in USRC_GROUP_SHEETS]
    )  # fmt: skip
    for file_key, raw, level, sheet, measure_columns, by_group in jobs:
        try:
            rows = list(_rows(raw, sheet))
        except WorkbookError as exc:
            parsed.set_aside.append(
                SetAside(file_key, 0, "unreadable_workbook", f"{sheet}: {exc.code}")
            )
            return parsed
        if not rows:
            parsed.set_aside.append(SetAside(file_key, 0, "empty_sheet", sheet))
            return parsed
        header_row, header_cells = rows[0]
        header = {
            _cell_text(header_cells, column): column
            for column in header_cells
            if _cell_text(header_cells, column)
        }
        measures = {
            name: column for name, column in header.items() if name in measure_columns
        }
        required = {"Congregations", "Adherents"}
        if not required <= set(measures) or (
            by_group and not {"Group Code", "Group Name"} <= set(header)
        ):
            parsed.set_aside.append(
                SetAside(
                    file_key, 0, "unexpected_header", f"{sheet} header row {header_row}"
                )
            )
            return parsed
        for row_number, cells in rows[1:]:
            if not any(_cell_text(cells, column) for column in cells):
                continue
            if _cell_text(cells, min(cells)) in ("Total", "Totals"):
                # ASARB's own sum of the rows above: the nation's total is
                # read from the national summary, as published there.
                continue
            parsed.row_count += 1
            area = _usrc_area(level, cells, header)
            if area is None:
                parsed.set_aside.append(
                    SetAside(
                        file_key,
                        row_number,
                        "unreadable_area",
                        f"{sheet} row {row_number}",
                    )
                )
                continue
            source_area, area_name, geo_id = area
            parsed.areas.setdefault(
                (level, source_area), Area(level, source_area, area_name, geo_id)
            )
            if by_group:
                group_key = _cell_text(cells, header["Group Code"])
                group_label = _cell_text(cells, header["Group Name"])
                if group_key is None or group_label is None:
                    parsed.set_aside.append(
                        SetAside(
                            file_key,
                            row_number,
                            "unreadable_group",
                            f"{sheet} row {row_number}",
                        )
                    )
                    continue
                parsed.groups.setdefault(
                    group_key, Group(group_key, group_label, "body")
                )
            else:
                group_key = ALL_GROUPS
            bad = False
            row_figures: list[Figure] = []
            for name, column in measures.items():
                text = _cell_text(cells, column)
                value = _decimal(text)
                if text is not None and value is None:
                    bad = True
                    break
                row_figures.append(
                    Figure(
                        level,
                        source_area,
                        group_key,
                        measure_columns[name],
                        f"{sheet}!{name}",
                        row_number,
                        text,
                        value,
                        "valid" if value is not None else "not_reported",
                    )
                )
            if bad:
                parsed.set_aside.append(
                    SetAside(
                        file_key,
                        row_number,
                        "unreadable_figure",
                        f"{sheet} row {row_number}",
                    )
                )
                continue
            parsed.figures.extend(row_figures)
    return parsed
