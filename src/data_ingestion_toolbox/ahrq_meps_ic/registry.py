"""The registered MEPS Insurance Component files.

AHRQ publishes 1996 to 2020 as one web page per table and year, each listing
the nation and the states, and 2021 on as one workbook per state (and one for
the nation) and year, each holding every table. The survey was not held for
2007. A new survey year is added here once AHRQ has posted it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar

from .config import (
    PAGE_BASE_URL,
    PAGE_CONTRACT_VERSION,
    WORKBOOK_BASE_URL,
    WORKBOOK_CONTRACT_VERSION,
)
from .measures import Measure, measures_for_year

FIRST_YEAR = 1996
LAST_PAGE_YEAR = 2020
LAST_YEAR = 2025
#: The survey was not held for these years.
NOT_SURVEYED = frozenset({2007})


@dataclass(frozen=True)
class Place:
    #: The postal code; ``US`` for the nation.
    code: str
    #: The name as AHRQ writes it.
    name: str
    geo_id: str

    @property
    def geo_type(self) -> str:
        return "nation" if self.code == "US" else "state"


NATION = Place("US", "United States", "us:1")
STATES: tuple[Place, ...] = (
    Place("AL", "Alabama", "state:01"),
    Place("AK", "Alaska", "state:02"),
    Place("AZ", "Arizona", "state:04"),
    Place("AR", "Arkansas", "state:05"),
    Place("CA", "California", "state:06"),
    Place("CO", "Colorado", "state:08"),
    Place("CT", "Connecticut", "state:09"),
    Place("DE", "Delaware", "state:10"),
    Place("DC", "District of Columbia", "state:11"),
    Place("FL", "Florida", "state:12"),
    Place("GA", "Georgia", "state:13"),
    Place("HI", "Hawaii", "state:15"),
    Place("ID", "Idaho", "state:16"),
    Place("IL", "Illinois", "state:17"),
    Place("IN", "Indiana", "state:18"),
    Place("IA", "Iowa", "state:19"),
    Place("KS", "Kansas", "state:20"),
    Place("KY", "Kentucky", "state:21"),
    Place("LA", "Louisiana", "state:22"),
    Place("ME", "Maine", "state:23"),
    Place("MD", "Maryland", "state:24"),
    Place("MA", "Massachusetts", "state:25"),
    Place("MI", "Michigan", "state:26"),
    Place("MN", "Minnesota", "state:27"),
    Place("MS", "Mississippi", "state:28"),
    Place("MO", "Missouri", "state:29"),
    Place("MT", "Montana", "state:30"),
    Place("NE", "Nebraska", "state:31"),
    Place("NV", "Nevada", "state:32"),
    Place("NH", "New Hampshire", "state:33"),
    Place("NJ", "New Jersey", "state:34"),
    Place("NM", "New Mexico", "state:35"),
    Place("NY", "New York", "state:36"),
    Place("NC", "North Carolina", "state:37"),
    Place("ND", "North Dakota", "state:38"),
    Place("OH", "Ohio", "state:39"),
    Place("OK", "Oklahoma", "state:40"),
    Place("OR", "Oregon", "state:41"),
    Place("PA", "Pennsylvania", "state:42"),
    Place("RI", "Rhode Island", "state:44"),
    Place("SC", "South Carolina", "state:45"),
    Place("SD", "South Dakota", "state:46"),
    Place("TN", "Tennessee", "state:47"),
    Place("TX", "Texas", "state:48"),
    Place("UT", "Utah", "state:49"),
    Place("VT", "Vermont", "state:50"),
    Place("VA", "Virginia", "state:51"),
    Place("WA", "Washington", "state:53"),
    Place("WV", "West Virginia", "state:54"),
    Place("WI", "Wisconsin", "state:55"),
    Place("WY", "Wyoming", "state:56"),
)
PLACES: tuple[Place, ...] = (NATION, *STATES)
PLACE_BY_NAME: dict[str, Place] = {item.name: item for item in PLACES}


@dataclass(frozen=True)
class TablePage:
    """One table of one year, for every place."""

    year: int
    measure: Measure

    parser_contract: ClassVar[str] = PAGE_CONTRACT_VERSION
    media_type: ClassVar[str] = "text/html"

    @property
    def scope(self) -> str:
        return self.measure.page_code

    @property
    def key(self) -> str:
        return f"{self.year}:{self.scope}"

    @property
    def path(self) -> str:
        return f"{self.year}/{self.scope}.htm"

    @property
    def url(self) -> str:
        return f"{PAGE_BASE_URL}/{self.path}"


@dataclass(frozen=True)
class PlaceWorkbook:
    """Every table of one year, for one place."""

    year: int
    place: Place

    parser_contract: ClassVar[str] = WORKBOOK_CONTRACT_VERSION
    media_type: ClassVar[str] = (
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )

    @property
    def scope(self) -> str:
        return self.place.code

    @property
    def key(self) -> str:
        return f"{self.year}:{self.scope}"

    @property
    def path(self) -> str:
        return f"{self.year}/{self.place.name.replace(' ', '')}{self.year}.xlsx"

    @property
    def url(self) -> str:
        return f"{WORKBOOK_BASE_URL}/{self.path}"


MepsFile = TablePage | PlaceWorkbook


def registered_years() -> tuple[int, ...]:
    return tuple(
        year for year in range(FIRST_YEAR, LAST_YEAR + 1) if year not in NOT_SURVEYED
    )


def files_for_year(year: int) -> tuple[MepsFile, ...]:
    if year not in registered_years():
        return ()
    if year <= LAST_PAGE_YEAR:
        return tuple(TablePage(year, item) for item in measures_for_year(year))
    return tuple(PlaceWorkbook(year, place) for place in PLACES)


REGISTERED_FILES: tuple[MepsFile, ...] = tuple(
    item for year in registered_years() for item in files_for_year(year)
)
_BY_KEY = {item.key: item for item in REGISTERED_FILES}


def get_file(key: str) -> MepsFile:
    """The registered file ``2019:tiic1`` or ``2025:WI`` names."""
    try:
        return _BY_KEY[key]
    except KeyError as exc:
        raise ValueError(f"unregistered MEPS file: {key!r}") from exc
