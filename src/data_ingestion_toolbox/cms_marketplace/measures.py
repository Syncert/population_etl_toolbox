"""The county figures read out of a plan landscape file.

A landscape file lists every plan sold in a county. The served figures are
the premiums of a few of those plans, as CMS lists them, plus the two counts
CMS itself publishes for selected counties (issuers) or that follow from the
list (plans). An open enrollment file states what the people who selected a
plan paid, before and after the premium tax credit. Kept equal to ``gold_cms_marketplace.measure_definition`` by a
unit test.
"""

from __future__ import annotations

from dataclasses import dataclass

#: The ages every landscape file states an individual premium for.
AGES: tuple[int, ...] = (21, 27, 30, 40, 50, 60)

#: The age whose premiums decide which silver plan is second-lowest when a
#: figure is not itself a premium at some age (deductible, spending limit).
BENCHMARK_AGE = 40

#: Metal levels as the files write them. An expanded bronze plan is a bronze
#: plan with a wider allowed range of cost sharing, and CMS counts it as one.
BRONZE = frozenset({"Bronze", "Expanded Bronze"})
SILVER = frozenset({"Silver"})
GOLD = frozenset({"Gold"})
METAL_LEVELS = BRONZE | SILVER | GOLD | {"Platinum", "Catastrophic"}

#: The first plan year whose file states the essential-health-benefit share
#: of each premium, which CMS ranks silver plans by.
FIRST_EHB_YEAR = 2016

DOLLARS_PER_MONTH = "dollars per month"
DOLLARS_PER_YEAR = "dollars per year"


@dataclass(frozen=True)
class Measure:
    metric_key: str
    measure_id: str
    #: The age the premium is listed for; None for a figure with no age.
    age: int | None
    label: str
    unit: str
    first_year: int = 2014


def premium_key(measure_id: str, age: int) -> str:
    return f"{measure_id}:age_{age}"


_PREMIUMS: tuple[tuple[str, str, int], ...] = (
    ("lowest_bronze_premium", "Lowest-cost bronze plan: listed monthly premium", 2014),
    ("lowest_silver_premium", "Lowest-cost silver plan: listed monthly premium", 2014),
    (
        "second_lowest_silver_premium",
        "Second-lowest-cost silver plan: listed monthly premium",
        2014,
    ),
    (
        "second_lowest_silver_ehb_premium",
        "Second-lowest-cost silver plan: monthly premium for essential health benefits",
        FIRST_EHB_YEAR,
    ),
    ("lowest_gold_premium", "Lowest-cost gold plan: listed monthly premium", 2014),
)

SECOND_SILVER_DEDUCTIBLE = "second_lowest_silver_medical_deductible"
SECOND_SILVER_SPENDING_LIMIT = "second_lowest_silver_out_of_pocket_maximum"
ISSUER_COUNT = "issuers"
PLAN_COUNT = "plans"

MEASURES: tuple[Measure, ...] = (
    *(
        Measure(
            premium_key(measure_id, age),
            measure_id,
            age,
            f"{label}, age {age}",
            DOLLARS_PER_MONTH,
            first_year,
        )
        for measure_id, label, first_year in _PREMIUMS
        for age in AGES
    ),
    Measure(
        SECOND_SILVER_DEDUCTIBLE,
        SECOND_SILVER_DEDUCTIBLE,
        None,
        "Second-lowest-cost silver plan: medical deductible, one person",
        DOLLARS_PER_YEAR,
    ),
    Measure(
        SECOND_SILVER_SPENDING_LIMIT,
        SECOND_SILVER_SPENDING_LIMIT,
        None,
        "Second-lowest-cost silver plan: medical out-of-pocket maximum, one person",
        DOLLARS_PER_YEAR,
    ),
    Measure(
        ISSUER_COUNT,
        ISSUER_COUNT,
        None,
        "Insurers selling individual medical plans on HealthCare.gov",
        "insurers",
    ),
    Measure(
        PLAN_COUNT,
        PLAN_COUNT,
        None,
        "Individual medical plans listed on HealthCare.gov",
        "plans",
    ),
)


def measures_for_year(plan_year: int) -> tuple[Measure, ...]:
    """The measures a plan year's file can state."""
    return tuple(item for item in MEASURES if plan_year >= item.first_year)


@dataclass(frozen=True)
class EnrollmentMeasure:
    """A figure CMS states for a place in an open enrollment file."""

    metric_key: str
    label: str
    unit: str
    first_county_year: int
    first_state_year: int = 2017
    age: None = None

    @property
    def measure_id(self) -> str:
        return self.metric_key


PLAN_SELECTIONS = "plan_selections"
CONSUMERS_WITH_TAX_CREDIT = "consumers_with_tax_credit"

ENROLLMENT_MEASURES: tuple[EnrollmentMeasure, ...] = (
    EnrollmentMeasure(
        PLAN_SELECTIONS,
        "People who selected a Marketplace plan in open enrollment",
        "people",
        2015,
    ),
    EnrollmentMeasure(
        CONSUMERS_WITH_TAX_CREDIT,
        "People who selected a Marketplace plan with a premium tax credit",
        "people",
        2015,
    ),
    EnrollmentMeasure(
        "average_premium",
        "Average premium per person before tax credits",
        DOLLARS_PER_MONTH,
        2018,
    ),
    EnrollmentMeasure(
        "average_premium_after_tax_credit",
        "Average premium per person after tax credits",
        DOLLARS_PER_MONTH,
        2018,
    ),
    EnrollmentMeasure(
        "average_tax_credit",
        "Average premium tax credit of people receiving one",
        DOLLARS_PER_MONTH,
        2017,
    ),
    EnrollmentMeasure(
        "average_premium_after_tax_credit_of_recipients",
        "Average premium after tax credits of people receiving one",
        DOLLARS_PER_MONTH,
        2018,
    ),
)

#: Every measure the source publishes.
ALL_MEASURES: tuple[Measure | EnrollmentMeasure, ...] = (
    *MEASURES,
    *ENROLLMENT_MEASURES,
)


def enrollment_measures_for(
    plan_year: int, *, by_county: bool
) -> tuple[EnrollmentMeasure, ...]:
    """The measures a year's county or state enrollment file states."""
    return tuple(
        item
        for item in ENROLLMENT_MEASURES
        if plan_year >= (item.first_county_year if by_county else item.first_state_year)
    )
