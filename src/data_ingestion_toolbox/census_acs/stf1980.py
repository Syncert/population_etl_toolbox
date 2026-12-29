"""The 1980 census Summary Tape File 3A as the Bureau archived it (county-household-vehicles).

The 1980 summary files are not on the Data API. The Bureau keeps STF 3A at
`www2.census.gov/census_1980/stf3a/` as one zip per state
(`stf3ax{postal}.zip`) holding one text file (`STF3AX{POSTAL}.TXT`): one
fixed-width record of 11,619 characters per geography, CRLF-terminated,
laid out in the STF 3 data dictionary of 1982-09-24 (positions 1-based).

Only the vehicles-available tables are read, for the state and its
counties:

- Table 121 (begins at 9625, five cells of 9): occupied housing units with
  no vehicle available, by race of householder; cell 1 is the total.
- Table 123 (begins at 9679, three cells of 9): occupied housing units with
  a vehicle available, by vehicles: 1, 2, and 3 or more. Footnote 28:
  "Vehicles include automobiles, trucks, and vans."

Each is stored under the ACS estimate that measures the same thing
(B08201, household size by vehicles available, whose universe is
households: an occupied housing unit is a household). The 1980 file has no
cell for 3 vehicles or for 4 or more on their own, only "3 or more", which
no single ACS estimate measures, so it is kept in the total and not stored
alone. `SUPFLG08` = 1 marks both tables withheld (fewer than 10 occupied
units, or complementary suppression); such a value is a `sentinel`, never
a zero.

This module reads bytes only. It does no network or database work, so a
captured file replays exactly.
"""

from __future__ import annotations

import io
import zipfile
from dataclasses import dataclass
from decimal import Decimal

#: The 1980 file read, and the census year its rows are stored as.
DATASET_1980 = "dec1980stf3"
YEAR_1980 = 1980

#: Where the Bureau keeps the 1980 STF 3A files, one zip per state.
ARCHIVE_ROOT_1980 = "https://www2.census.gov/census_1980/stf3a"

#: The length of every record (the data dictionary's record 01).
RECORD_LENGTH = 11619

#: The summary levels read, by `SUMRYLVL`: the state, and State/County.
SUMMARY_LEVELS: dict[str, str] = {"04": "state", "11": "county"}

#: The 50 states and DC by postal code, with their FIPS code (the
#: dictionary's `STATE`, position 34). Puerto Rico's 1980 file is not read.
STATES_1980: dict[str, str] = {
    "al": "01", "ak": "02", "az": "04", "ar": "05", "ca": "06", "co": "08",
    "ct": "09", "de": "10", "dc": "11", "fl": "12", "ga": "13", "hi": "15",
    "id": "16", "il": "17", "in": "18", "ia": "19", "ks": "20", "ky": "21",
    "la": "22", "me": "23", "md": "24", "ma": "25", "mi": "26", "mn": "27",
    "ms": "28", "mo": "29", "mt": "30", "ne": "31", "nv": "32", "nh": "33",
    "nj": "34", "nm": "35", "ny": "36", "nc": "37", "nd": "38", "oh": "39",
    "ok": "40", "or": "41", "pa": "42", "ri": "44", "sc": "45", "sd": "46",
    "tn": "47", "tx": "48", "ut": "49", "vt": "50", "va": "51", "wa": "53",
    "wv": "54", "wi": "55", "wy": "56",
}  # fmt: skip


class Stf1980FormatError(ValueError):
    """A captured 1980 file is not the STF 3A layout this module reads."""


def _field(record: bytes, begin: int, size: int) -> str:
    """The text at a 1-based dictionary position."""
    return record[begin - 1 : begin - 1 + size].decode("latin-1")


#: Header fields read, as (begin, size) from the data dictionary.
FILEID = (1, 5)
SUMRYLVL = (10, 2)
STATE = (34, 2)
COUNTY = (40, 3)
AREANAME = (145, 60)
SUPFLG08 = (212, 1)

#: The cells read, by name, as (begin, size): `TAB121.1` is table 121 cell 1.
CELLS: dict[str, tuple[int, int]] = {
    "TAB121.1": (9625, 9),
    "TAB123.1": (9679, 9),
    "TAB123.2": (9688, 9),
    "TAB123.3": (9697, 9),
}


@dataclass(frozen=True)
class Measure1980:
    """One ACS estimate as the declared sum of 1980 cells."""

    acs_variable: str
    cells: tuple[str, ...]
    label: str

    @property
    def source_header(self) -> str:
        return "+".join(self.cells)


#: The reviewed pairings, in column order (labels as ACS B08201 has them).
MEASURES_1980: tuple[Measure1980, ...] = (
    Measure1980(
        "B08201_001E",
        ("TAB121.1", "TAB123.1", "TAB123.2", "TAB123.3"),
        "Households (occupied housing units), by vehicles available",
    ),
    Measure1980("B08201_002E", ("TAB121.1",), "No vehicle available"),
    Measure1980("B08201_003E", ("TAB123.1",), "1 vehicle available"),
    Measure1980("B08201_004E", ("TAB123.2",), "2 vehicles available"),
)

#: The title a 1980 value is labelled with.
TITLE_1980 = "1980 Census Summary Tape File 3A"


@dataclass(frozen=True)
class Geography1980:
    """One state or county record of a 1980 STF 3A file."""

    record_index: int
    geo_level: str
    state_fips: str
    county_fips: str | None
    name: str
    suppressed: bool
    cells: dict[str, str]


def member_text(zip_payload: bytes, postal: str) -> bytes:
    """The one text file a state's zip holds; refuses any other shape."""
    expected = f"STF3AX{postal.upper()}.TXT"
    try:
        archive = zipfile.ZipFile(io.BytesIO(zip_payload))
    except zipfile.BadZipFile as exc:
        raise Stf1980FormatError(f"stf3ax{postal}.zip is not a zip") from exc
    names = [name for name in archive.namelist() if not name.endswith("/")]
    if [name.upper() for name in names] != [expected]:
        raise Stf1980FormatError(
            f"stf3ax{postal}.zip holds {names}, not [{expected!r}]"
        )
    return archive.read(names[0])


def parse_state_file(payload: bytes, postal: str) -> list[Geography1980]:
    """The state and county records of one state's STF 3A text file.

    Every record must be 11,619 characters of `STF3A` for the state the file
    is named for; anything else refuses, since a shifted position would read
    another table's numbers. A file with no state record, or two, refuses.
    """
    fips = STATES_1980.get(postal.lower())
    if fips is None:
        raise ValueError(f"{postal!r} is not a state the 1980 load reads")
    lines = payload.split(b"\r\n")
    if lines and lines[-1] == b"":
        lines.pop()
    kept: list[Geography1980] = []
    for index, record in enumerate(lines):
        if len(record) != RECORD_LENGTH:
            raise Stf1980FormatError(
                f"{postal} record {index} is {len(record)} characters, not {RECORD_LENGTH}"
            )
        if _field(record, *FILEID) != "STF3A":
            raise Stf1980FormatError(f"{postal} record {index} is not STF3A")
        level = SUMMARY_LEVELS.get(_field(record, *SUMRYLVL))
        if level is None:
            continue
        state = _field(record, *STATE)
        if state != fips:
            raise Stf1980FormatError(
                f"{postal} record {index} is for state {state!r}, not {fips!r}"
            )
        county = _field(record, *COUNTY).strip() or None
        if (level == "county") != (county is not None):
            raise Stf1980FormatError(
                f"{postal} record {index} {level} county {county!r}"
            )
        kept.append(
            Geography1980(
                record_index=index,
                geo_level=level,
                state_fips=state,
                county_fips=county,
                name=_field(record, *AREANAME).strip(),
                suppressed=_field(record, *SUPFLG08) == "1",
                cells={name: _field(record, *where) for name, where in CELLS.items()},
            )
        )
    if sum(1 for item in kept if item.geo_level == "state") != 1:
        raise Stf1980FormatError(
            f"{postal} file does not hold exactly one state record"
        )
    counties = [item.county_fips for item in kept if item.geo_level == "county"]
    if len(set(counties)) != len(counties):
        raise Stf1980FormatError(f"{postal} file repeats a county")
    return kept


@dataclass(frozen=True)
class Value1980:
    acs_variable: str
    source_header: str
    value_source: str
    value: Decimal | None
    value_status: str


def measure_values(geography: Geography1980) -> list[Value1980]:
    """Every declared measure of one record, in `MEASURES_1980` order.

    A withheld record (`SUPFLG08` = 1) is a `sentinel` for every measure. A
    sum is taken only when every cell is a whole number; otherwise the
    measure is `invalid`, never a partial sum.
    """
    values: list[Value1980] = []
    for measure in MEASURES_1980:
        parts = [geography.cells[cell] for cell in measure.cells]
        source = "+".join(part.strip() for part in parts)
        if geography.suppressed:
            status, value = "sentinel", None
        elif all(part.strip().isdigit() for part in parts):
            status, value = "valid", sum((Decimal(p) for p in parts), Decimal(0))
        else:
            status, value = "invalid", None
        values.append(
            Value1980(
                measure.acs_variable, measure.source_header, source, value, status
            )
        )
    return values


def geo_id(geography: Geography1980) -> str:
    """The warehouse's id of a record's geography."""
    if geography.geo_level == "state":
        return f"state:{geography.state_fips}"
    return f"state:{geography.state_fips}|county:{geography.county_fips}"


def revision_values(geographies: list[Geography1980]) -> list[dict[str, object]]:
    """`silver_census.observation_revision` rows for one state's 1980 file.

    Shaped as the 1990 replay's rows are: the ACS estimate as
    `variable_name`, the summed cells as `source_header`, the cells' text as
    `value_source`. `source_row_index` is the record's line in the file and
    `source_column_index` the measure's position, so a row is traceable.
    """
    rows: list[dict[str, object]] = []
    for geography in geographies:
        for column_index, value in enumerate(measure_values(geography)):
            rows.append(
                {
                    "source_row_index": geography.record_index,
                    "source_column_index": column_index,
                    "source_header": value.source_header,
                    "dataset": DATASET_1980,
                    "year": YEAR_1980,
                    "geo_level": geography.geo_level,
                    "us_source": None,
                    "state_fips_source": geography.state_fips,
                    "county_fips_source": geography.county_fips,
                    "place_fips_source": None,
                    "tract_code_source": None,
                    "cbsa_source": None,
                    "variable_name": value.acs_variable,
                    "table_id": value.acs_variable.split("_", 1)[0],
                    "measure_type": "E",
                    "value_source": value.value_source,
                    "value": value.value,
                    "value_status": value.value_status,
                }
            )
    return rows


def state_zip_url(postal: str) -> str:
    return f"{ARCHIVE_ROOT_1980}/stf3ax{postal.lower()}.zip"
