"""The registered New York Fed household debt workbooks.

The quarterly report's workbook is named for its quarter
(``hhd_c_report_2026q3.xlsx``) and every one stays posted; each restates the
nation from 2003 Q1 to its own quarter, so only the newest is needed. The
state workbook has one address and is replaced each February with a year
more. Only report workbooks from ``FIRST_REPORT`` on are registered: earlier
ones lay their sheets out differently and add nothing a newer one lacks.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import ClassVar

from .config import BASE_URL, REPORT_CONTRACT_VERSION, STATE_CONTRACT_VERSION
from .measures import REPORT, STATE

#: The first report whose layout the parser was written against (read 2026-12-24).
FIRST_REPORT = (2026, 3)


@dataclass(frozen=True)
class Place:
    #: The code the state workbook uses; ``allUS`` for the nation.
    code: str
    geo_id: str

    @property
    def geo_type(self) -> str:
        return "nation" if self.geo_id == "us:1" else "state"


NATION = Place("allUS", "us:1")
_STATE_FIPS = {
    "AL": "01", "AK": "02", "AZ": "04", "AR": "05", "CA": "06", "CO": "08", "CT": "09",
    "DE": "10", "DC": "11", "FL": "12", "GA": "13", "HI": "15", "ID": "16", "IL": "17",
    "IN": "18", "IA": "19", "KS": "20", "KY": "21", "LA": "22", "ME": "23", "MD": "24",
    "MA": "25", "MI": "26", "MN": "27", "MS": "28", "MO": "29", "MT": "30", "NE": "31",
    "NV": "32", "NH": "33", "NJ": "34", "NM": "35", "NY": "36", "NC": "37", "ND": "38",
    "OH": "39", "OK": "40", "OR": "41", "PA": "42", "RI": "44", "SC": "45", "SD": "46",
    "TN": "47", "TX": "48", "UT": "49", "VT": "50", "VA": "51", "WA": "53", "WV": "54",
    "WI": "55", "WY": "56", "PR": "72",
}  # fmt: skip
STATES: tuple[Place, ...] = tuple(
    Place(code, f"state:{fips}") for code, fips in sorted(_STATE_FIPS.items())
)
PLACE_BY_CODE: dict[str, Place] = {item.code: item for item in (*STATES, NATION)}
#: Places every state workbook must state: Puerto Rico's rows stop part way.
REQUIRED_PLACES = frozenset(item.code for item in (*STATES, NATION)) - {"PR"}


@dataclass(frozen=True, order=True)
class ReportWorkbook:
    """The data under one quarter's report charts: the nation, every quarter."""

    year: int
    quarter: int

    file_scope: ClassVar[str] = REPORT
    parser_contract: ClassVar[str] = REPORT_CONTRACT_VERSION
    media_type: ClassVar[str] = (
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )

    @property
    def release_label(self) -> str:
        return f"{self.year}Q{self.quarter}"

    @property
    def key(self) -> str:
        return f"{REPORT}:{self.release_label}"

    @property
    def url(self) -> str:
        return f"{BASE_URL}/hhd_c_report_{self.year}q{self.quarter}.xlsx"

    def following(self) -> ReportWorkbook:
        if self.quarter == 4:
            return ReportWorkbook(self.year + 1, 1)
        return ReportWorkbook(self.year, self.quarter + 1)

    @property
    def quarter_end(self) -> date:
        after = self.following()
        return date(after.year, 3 * after.quarter - 2, 1) - timedelta(days=1)


@dataclass(frozen=True)
class StateWorkbook:
    """Every state's fourth quarter, every year: one address, replaced yearly."""

    file_scope: ClassVar[str] = STATE
    parser_contract: ClassVar[str] = STATE_CONTRACT_VERSION
    media_type: ClassVar[str] = (
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )
    release_label: ClassVar[str] = "current"

    @property
    def key(self) -> str:
        return f"{STATE}:{self.release_label}"

    @property
    def url(self) -> str:
        return f"{BASE_URL}/area_report_by_year.xlsx"


STATE_WORKBOOK = StateWorkbook()
HhdcFile = ReportWorkbook | StateWorkbook


def reports_due(through: date, *, lag_days: int) -> tuple[ReportWorkbook, ...]:
    """Registered reports whose quarter ended at least ``lag_days`` before ``through``."""
    due: list[ReportWorkbook] = []
    item = ReportWorkbook(*FIRST_REPORT)
    while item.quarter_end + timedelta(days=lag_days) <= through:
        due.append(item)
        item = item.following()
    return tuple(due)


def get_file(file_scope: str, release_label: str) -> HhdcFile:
    """The file a control row names: ``report``/``2026Q3`` or ``state``/``current``."""
    if file_scope == STATE and release_label == StateWorkbook.release_label:
        return STATE_WORKBOOK
    if file_scope == REPORT and len(release_label) == 6 and release_label[4] == "Q":
        year, quarter = int(release_label[:4]), int(release_label[5])
        if 1 <= quarter <= 4 and (year, quarter) >= FIRST_REPORT:
            return ReportWorkbook(year, quarter)
    raise ValueError(f"unregistered household debt file: {file_scope}:{release_label}")
