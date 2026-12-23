"""The registered Marketplace files: plan landscapes and open enrollment.

**Plan landscape files** list the plans on sale and their listed premiums.

One file covers every federal-platform state for a plan year. Five extra
files in 2014 and 2015 carry states that CMS posted on their own. The URLs
are the ones listed on ``https://www.healthcare.gov/health-plan-information/``;
CMS renames them from year to year, so each is written out.

**Open enrollment files** count who selected a plan and state what they paid,
before and after the premium tax credit: one file by county (HealthCare.gov
states, from 2015) and one by state (every state, from 2017) for each year.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar

from .config import (
    ENROLLMENT_BASE_URL,
    ENROLLMENT_CONTRACT_VERSION,
    EARLY_ENROLLMENT_BASE_URL,
    LANDSCAPE_BASE_URL,
    LANDSCAPE_CONTRACT_VERSION,
)

#: The file that covers every federal-platform state of its plan year.
FEDERAL = "federal"
#: The scopes of the two open enrollment files of a year.
ENROLLMENT_COUNTY = "enrollment_county"
ENROLLMENT_STATE = "enrollment_state"


@dataclass(frozen=True)
class LandscapeFile:
    plan_year: int
    #: ``federal``, or the postal code of a state CMS posted on its own.
    scope: str
    path: str

    parser_contract: ClassVar[str] = LANDSCAPE_CONTRACT_VERSION

    @property
    def key(self) -> str:
        return f"{self.plan_year}:{self.scope}"

    @property
    def url(self) -> str:
        return f"{LANDSCAPE_BASE_URL}/{self.path}"


@dataclass(frozen=True)
class EnrollmentFile:
    plan_year: int
    #: ``enrollment_county`` or ``enrollment_state``.
    scope: str
    path: str

    parser_contract: ClassVar[str] = ENROLLMENT_CONTRACT_VERSION

    @property
    def key(self) -> str:
        return f"{self.plan_year}:{self.scope}"

    @property
    def url(self) -> str:
        base = (
            EARLY_ENROLLMENT_BASE_URL if self.plan_year < 2020 else ENROLLMENT_BASE_URL
        )
        return f"{base}/{self.path}"


MarketplaceFile = LandscapeFile | EnrollmentFile


LANDSCAPE_FILES: tuple[LandscapeFile, ...] = (
    LandscapeFile(2014, FEDERAL, "Individual_Market_Medical_8_11_14.zip"),
    LandscapeFile(2014, "ID", "ID_Individual_Market_Medical_8_11_14.zip"),
    LandscapeFile(2014, "NM", "NM_Individual_Market_Medical_8_11_14.zip"),
    LandscapeFile(2015, FEDERAL, "PY2015_Med-Indi-Land-08-13-2015.zip"),
    LandscapeFile(2015, "NM", "PY2015_NM-Med-Indi-Land-08-13-2015.zip"),
    LandscapeFile(2015, "NV", "PY2015_NV-Med-Indi-Land-08-13-2015.zip"),
    LandscapeFile(2015, "OR", "PY2015_OR-Med-Indi-Land-08-13-2015.zip"),
    LandscapeFile(2016, FEDERAL, "PY2016_Med-Indi-Land-07-29-2016.zip"),
    LandscapeFile(2017, FEDERAL, "PY2017_Medi-Indi-Land-08_11_2017.zip"),
    LandscapeFile(2018, FEDERAL, "PY2018_Medi-Indi-Land-07_26_2018.xlsx.zip"),
    LandscapeFile(2019, FEDERAL, "Individual_Market_Medical_07_25_2019.xlsx"),
    LandscapeFile(2020, FEDERAL, "Individual_Market_Medical_07_27_2020.xlsx.zip"),
    LandscapeFile(2021, FEDERAL, "py2021_medi-indi-land-08_04_2021.zip"),
    *(
        LandscapeFile(year, FEDERAL, f"py{year}/individual_market_medical.zip")
        for year in range(2022, 2028)
    ),
)

ENROLLMENT_FILES: tuple[EnrollmentFile, ...] = (
    EnrollmentFile(
        2015, ENROLLMENT_COUNTY, "2015_oep_county-level_public_use_file.zip"
    ),
    EnrollmentFile(
        2016, ENROLLMENT_COUNTY, "2016_oep_county-level_public_use_file.zip"
    ),
    EnrollmentFile(
        2017, ENROLLMENT_COUNTY, "2017_oep_county-level_public_use_file.zip"
    ),
    EnrollmentFile(2017, ENROLLMENT_STATE, "2017_oep_state-level_public_use_file.zip"),
    EnrollmentFile(2018, ENROLLMENT_COUNTY, "2018_oe_county.zip"),
    EnrollmentFile(2018, ENROLLMENT_STATE, "2018_oe_state.zip"),
    EnrollmentFile(2019, ENROLLMENT_COUNTY, "2019oepcountylevelpublicusefile.zip"),
    EnrollmentFile(2019, ENROLLMENT_STATE, "2019oepstatelevelpublicusefile.zip"),
    *(
        EnrollmentFile(year, scope, f"{year}-oep-{level}-level-public-use-file.zip")
        for year in range(2020, 2027)
        for scope, level in (
            (ENROLLMENT_COUNTY, "county"),
            (ENROLLMENT_STATE, "state"),
        )
    ),
)

REGISTERED_FILES: tuple[MarketplaceFile, ...] = (*LANDSCAPE_FILES, *ENROLLMENT_FILES)

_BY_KEY = {item.key: item for item in REGISTERED_FILES}


def get_file(key: str) -> MarketplaceFile:
    return _BY_KEY[key]


def registered_years() -> list[int]:
    return sorted({item.plan_year for item in REGISTERED_FILES})


def files_for_year(plan_year: int) -> list[MarketplaceFile]:
    return [item for item in REGISTERED_FILES if item.plan_year == plan_year]
