"""The figures read out of the MEPS Insurance Component state tables.

Each is a figure AHRQ states for private-sector employers of every size; none
is computed here. Kept equal to ``gold_ahrq_meps_ic.measure_definition`` by a
unit test.
"""

from __future__ import annotations

from dataclasses import dataclass

DOLLARS_PER_YEAR = "dollars per year"
PERCENT = "percent"

#: The first survey year whose tables state deductibles.
FIRST_DEDUCTIBLE_YEAR = 2002


@dataclass(frozen=True)
class Measure:
    metric_key: str
    #: AHRQ's table number, the same in every year.
    table_number: str
    label: str
    unit: str
    #: What the table's own title starts with, and the word that tells single
    #: from family coverage. A file that says otherwise is refused.
    title_start: str
    coverage_word: str
    first_year: int = 1996

    @property
    def page_code(self) -> str:
        """``II.C.1`` -> ``tiic1``, the page name AHRQ uses."""
        return "t" + self.table_number.replace(".", "").lower()


MEASURES: tuple[Measure, ...] = (
    Measure(
        "single_premium",
        "II.C.1",
        "Average total premium for single coverage",
        DOLLARS_PER_YEAR,
        "Average total single premium (in dollars)",
        "single",
    ),
    Measure(
        "single_employee_contribution",
        "II.C.2",
        "Average employee contribution for single coverage",
        DOLLARS_PER_YEAR,
        "Average total employee contribution (in dollars)",
        "single",
    ),
    Measure(
        "single_employee_share",
        "II.C.3",
        "Share of premiums paid by employees with single coverage",
        PERCENT,
        "Percent of total premiums contributed",
        "single",
    ),
    Measure(
        "family_premium",
        "II.D.1",
        "Average total premium for family coverage",
        DOLLARS_PER_YEAR,
        "Average total family premium (in dollars)",
        "family",
    ),
    Measure(
        "family_employee_contribution",
        "II.D.2",
        "Average employee contribution for family coverage",
        DOLLARS_PER_YEAR,
        "Average total employee contribution (in dollars)",
        "family",
    ),
    Measure(
        "family_employee_share",
        "II.D.3",
        "Share of premiums paid by employees with family coverage",
        PERCENT,
        "Percent of total premiums contributed",
        "family",
    ),
    Measure(
        "individual_deductible",
        "II.F.2",
        "Average individual deductible for single coverage",
        DOLLARS_PER_YEAR,
        "Average individual deductible (in dollars)",
        "single",
        FIRST_DEDUCTIBLE_YEAR,
    ),
    Measure(
        "family_deductible",
        "II.F.3",
        "Average family deductible for family coverage",
        DOLLARS_PER_YEAR,
        "Average family deductible (in dollars)",
        "family",
        FIRST_DEDUCTIBLE_YEAR,
    ),
)

BY_PAGE: dict[str, Measure] = {item.page_code: item for item in MEASURES}


def measures_for_year(year: int) -> tuple[Measure, ...]:
    """The measures a survey year's tables state."""
    return tuple(item for item in MEASURES if year >= item.first_year)
