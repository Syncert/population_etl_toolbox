"""The registered HealthCare.gov plan landscape files.

One file covers every federal-platform state for a plan year. Five extra
files in 2014 and 2015 carry states that CMS posted on their own. The URLs
are the ones listed on ``https://www.healthcare.gov/health-plan-information/``;
CMS renames them from year to year, so each is written out.
"""

from __future__ import annotations

from dataclasses import dataclass

from .config import LANDSCAPE_BASE_URL

#: The file that covers every federal-platform state of its plan year.
FEDERAL = "federal"


@dataclass(frozen=True)
class LandscapeFile:
    plan_year: int
    #: ``federal``, or the postal code of a state CMS posted on its own.
    scope: str
    path: str

    @property
    def key(self) -> str:
        return f"{self.plan_year}:{self.scope}"

    @property
    def url(self) -> str:
        return f"{LANDSCAPE_BASE_URL}/{self.path}"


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

_BY_KEY = {item.key: item for item in LANDSCAPE_FILES}


def get_file(key: str) -> LandscapeFile:
    return _BY_KEY[key]


def registered_years() -> list[int]:
    return sorted({item.plan_year for item in LANDSCAPE_FILES})


def files_for_year(plan_year: int) -> list[LandscapeFile]:
    return [item for item in LANDSCAPE_FILES if item.plan_year == plan_year]
