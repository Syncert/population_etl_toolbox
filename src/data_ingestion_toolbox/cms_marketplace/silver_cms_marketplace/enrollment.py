"""Read one open enrollment file into its figures by county or by state.

CMS states each figure itself; nothing here is computed. A file is a ZIP that
holds a CSV from 2020 on and a workbook before that, with one row per county
or state. Column names change between the two and a little from year to year,
so columns are found by name.

``*`` marks a figure CMS withholds because it counts ten people or fewer, or
would reveal one that does. ``NR`` marks one a state-run exchange did not
report. Both are kept as missing with that reason, never as zero.

The state file ends with totals, of which "All" platforms is the national
row. Its plan selections are the sum of the states', so a file whose states
do not add up to it is refused. The county file's total covers HealthCare.gov
states only: it is not served as a national figure, but the counties may not
exceed it, and must equal it when none is withheld.

A row that cannot be read refuses the whole file, and is recorded.
"""

from __future__ import annotations

import csv
import io
import re
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal

from data_ingestion_toolbox.cms_ltc.registry import USPS_TO_FIPS
from data_ingestion_toolbox.utility.workbook import (
    WorkbookError,
    read_sheet,
    sheet_names,
)

from ..measures import (
    CONSUMERS_WITH_TAX_CREDIT,
    PLAN_SELECTIONS,
    enrollment_measures_for,
)
from ..registry import ENROLLMENT_COUNTY, EnrollmentFile
from .parse import (
    MAX_REPORTED_ROWS,
    LandscapeFileError,
    LandscapeRowError,
    Quarantined,
)

SUPPRESSED = "suppressed"
NOT_REPORTED = "not_reported"
_MISSING = {"*": SUPPRESSED, "NR": NOT_REPORTED}

NATION = "us:1"
HEALTHCARE_GOV = "HC.gov"
#: CMS wrote "SBM" and "SBE" in different years for the same thing.
STATE_EXCHANGE = frozenset({"SBM", "SBE"})
ALL_PLATFORMS = frozenset({"All", "All Platforms"})

STATE_EXCHANGE_NOTE = (
    "Reported by the state's own exchange. CMS does not validate these figures "
    "and says definitions may differ from HealthCare.gov states."
)

_COUNTS = frozenset({PLAN_SELECTIONS, CONSUMERS_WITH_TAX_CREDIT})
_NUMBER = re.compile(r"^\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)$")
_FIPS = re.compile(r"^[0-9]{5}$")
_SHEET = re.compile(r"(premium and fa|\(2\) financial assistance)$")

#: field -> the lower-case headers it is found under.
_COLUMNS: dict[str, tuple[str, ...]] = {
    "state": ("state_abrvtn", "state abbr.", "state"),
    "county": ("county_fips_cd", "cnty_fips_cd", "county fips code"),
    "name": ("county name", "state name"),
    "platform": ("pltfrm", "platform"),
    PLAN_SELECTIONS: (
        "cnsmr",
        "total number of consumers who have selected a marketplace plan",
        "total number of consumers who have selected an exchange plan",
    ),
    CONSUMERS_WITH_TAX_CREDIT: ("aptc_cnsmr", "consumers with aptc"),
    "average_premium": ("avg_prm", "average premium"),
    "average_premium_after_tax_credit": (
        "avg_prm_aftr_aptc",
        "average premium after aptc",
    ),
    "average_tax_credit": (
        "aptc_cnsmr_avg_aptc",
        "average aptc among consumers receiving aptc",
        "average aptc",
    ),
    "average_premium_after_tax_credit_of_recipients": (
        "aptc_cnsmr_avg_prm_aftr_aptc",
        "average premium after aptc among consumers receiving aptc",
    ),
}

_Row = tuple[int, dict[int, str]]


@dataclass(frozen=True)
class EnrollmentPlace:
    geo_type: str
    geo_id: str
    #: The file's own code: five digits, a postal code, or ``US``.
    source_code: str
    #: The file's own name; the CSV files give none.
    name: str | None
    #: Empty for the nation, which covers both kinds of exchange.
    platform: str | None = None


@dataclass(frozen=True)
class EnrollmentFigure:
    place: EnrollmentPlace
    metric_key: str
    value: Decimal | None
    value_source: str
    missing_reason: str | None
    source_row_index: int

    @property
    def value_status(self) -> str:
        return "missing" if self.value is None else "valid"

    @property
    def footnote(self) -> str | None:
        return STATE_EXCHANGE_NOTE if self.place.platform in STATE_EXCHANGE else None


@dataclass(frozen=True)
class ParsedEnrollment:
    places: tuple[EnrollmentPlace, ...]
    figures: tuple[EnrollmentFigure, ...]
    quarantined: tuple[Quarantined, ...]
    #: County or state rows; the nation's is a total, not one of them.
    row_count: int
    rejected: bool = False


def _rows(payload: bytes) -> Iterator[_Row]:
    """The rows of the ZIP's CSV, or of the premium sheet of its workbook."""
    try:
        archive = zipfile.ZipFile(io.BytesIO(payload))
    except zipfile.BadZipFile as exc:
        raise LandscapeFileError("not_a_zip", "the file is not a ZIP") from exc
    with archive:
        names = [
            name for name in archive.namelist() if not name.startswith("__MACOSX/")
        ]
        members = [name for name in names if name.lower().endswith(".csv")] or [
            name for name in names if name.lower().endswith(".xlsx")
        ]
        if len(members) != 1:
            raise LandscapeFileError(
                "table_missing", f"the ZIP holds {len(members)} tables, not one"
            )
        content = archive.read(members[0])
    if members[0].lower().endswith(".csv"):
        try:
            text = content.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = content.decode("cp1252")
        for number, line in enumerate(csv.reader(io.StringIO(text)), start=1):
            yield number, dict(enumerate(line))
        return
    sheets = [name for name in sheet_names(content) if _SHEET.search(name.lower())]
    if len(sheets) != 1:
        raise LandscapeFileError(
            "table_missing", f"{len(sheets)} sheets look like the premium table"
        )
    for number, cells in read_sheet(content, sheets[0]):
        yield number, {column: cell.value for column, cell in cells.items()}


def _header(rows: Iterator[_Row], required: set[str]) -> dict[str, int]:
    _number, cells = next(rows, (0, {}))
    found: dict[str, int] = {}
    for column, text in cells.items():
        found.setdefault(" ".join(text.split()).lower(), column)
    columns = {
        name: next(found[header] for header in headers if header in found)
        for name, headers in _COLUMNS.items()
        if any(header in found for header in headers)
    }
    absent = sorted(required - set(columns))
    if absent:
        raise LandscapeFileError(
            "columns_missing", f"the file has no column for {', '.join(absent)}"
        )
    return columns


def _figure(metric_key: str, text: str) -> tuple[Decimal | None, str | None]:
    """(value, why it is missing)."""
    if text in _MISSING:
        return None, _MISSING[text]
    match = _NUMBER.match(text)
    if match is None:
        raise LandscapeRowError("figure_unreadable", f"{metric_key} is {text!r}")
    digits = match.group(1).replace(",", "")
    # A workbook stores 514.17 as 514.16999999999996; the shortest number with
    # the same stored value is the one CMS entered and Excel shows.
    value = Decimal(repr(float(digits)) if "." in digits else digits)
    if metric_key in _COUNTS and value != value.to_integral_value():
        raise LandscapeRowError("count_not_whole", f"{metric_key} is {text!r}")
    return value, None


def _refused(
    code: str, summary: str, row_count: int = 0, rows: tuple[Quarantined, ...] = ()
) -> ParsedEnrollment:
    return ParsedEnrollment(
        places=(),
        figures=(),
        quarantined=(Quarantined(0, code, summary), *rows[:MAX_REPORTED_ROWS]),
        row_count=row_count,
        rejected=True,
    )


def parse_enrollment(item: EnrollmentFile, payload: bytes) -> ParsedEnrollment:
    """Every figure of one open enrollment file, or why it was refused."""
    by_county = item.scope == ENROLLMENT_COUNTY
    measures = [
        measure.metric_key
        for measure in enrollment_measures_for(item.plan_year, by_county=by_county)
    ]
    places: dict[str, EnrollmentPlace] = {}
    figures: list[EnrollmentFigure] = []
    quarantined: list[Quarantined] = []
    selections: dict[str, Decimal | None] = {}
    #: Plan selections of people whose county CMS does not know.
    unknown = Decimal(0)
    total: Decimal | None = None
    try:
        rows = _rows(payload)
        columns = _header(
            rows, {"state", "county" if by_county else "platform", *measures}
        )
        for index, cells in rows:

            def text(name: str, cells: dict[int, str] = cells) -> str:
                column = columns.get(name)
                return "" if column is None else " ".join(cells.get(column, "").split())

            if not text(PLAN_SELECTIONS):
                # Blank rows and the notes under the table.
                continue
            state, county, platform = text("state"), text("county"), text("platform")
            try:
                is_total = "Total" in (state, county) or county == "Unsuppressed Total"
                if by_county and is_total:
                    total, _reason = _figure(PLAN_SELECTIONS, text(PLAN_SELECTIONS))
                    continue
                if by_county and state == "XX":
                    count, _reason = _figure(PLAN_SELECTIONS, text(PLAN_SELECTIONS))
                    unknown += count or 0
                    continue
                if is_total:
                    if platform not in ALL_PLATFORMS:
                        continue
                    place = EnrollmentPlace("nation", NATION, "US", None)
                    total, _reason = _figure(PLAN_SELECTIONS, text(PLAN_SELECTIONS))
                elif state not in USPS_TO_FIPS:
                    raise LandscapeRowError("state_unknown", f"{state!r}")
                elif by_county:
                    if not _FIPS.match(county) or not county.startswith(
                        USPS_TO_FIPS[state]
                    ):
                        raise LandscapeRowError(
                            "county_code_invalid", f"{county!r} is not in {state}"
                        )
                    place = EnrollmentPlace(
                        "county",
                        f"state:{county[:2]}|county:{county[2:]}",
                        county,
                        text("name") or None,
                        HEALTHCARE_GOV,
                    )
                else:
                    if platform != HEALTHCARE_GOV and platform not in STATE_EXCHANGE:
                        raise LandscapeRowError("platform_unknown", f"{platform!r}")
                    place = EnrollmentPlace(
                        "state",
                        f"state:{USPS_TO_FIPS[state]}",
                        state,
                        text("name") or None,
                        platform,
                    )
                if place.geo_id in places:
                    raise LandscapeRowError(
                        "place_repeated", f"{place.source_code} is listed twice"
                    )
                read = [(key, text(key), *_figure(key, text(key))) for key in measures]
            except LandscapeRowError as exc:
                quarantined.append(Quarantined(index, exc.code, exc.summary))
                continue
            places[place.geo_id] = place
            for key, source, value, reason in read:
                figures.append(
                    EnrollmentFigure(place, key, value, source, reason, index)
                )
                if key == PLAN_SELECTIONS and place.geo_type != "nation":
                    selections[place.geo_id] = value
    except LandscapeFileError as exc:
        return _refused(exc.code, exc.summary)
    except WorkbookError as exc:
        return _refused(exc.code, "the workbook cannot be read")
    row_count = len(selections)
    if quarantined:
        return _refused(
            "rows_unreadable",
            f"{len(quarantined)} rows cannot be read",
            row_count,
            tuple(quarantined),
        )
    if not selections:
        return _refused("no_rows", "the table has no rows")
    if total is None:
        return _refused("total_missing", "the table has no total row", row_count)
    listed = sum((value or Decimal(0) for value in selections.values()), unknown)
    if listed > total or (listed != total and None not in selections.values()):
        return _refused(
            "total_disagrees",
            f"the file states {total} plan selections and lists {listed}",
            row_count,
        )
    return ParsedEnrollment(
        places=tuple(places.values()),
        figures=tuple(figures),
        quarantined=(),
        row_count=row_count,
    )
