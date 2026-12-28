"""Per-capita and share values: the declared derived product of ADR-0009.

A derived row always says what was divided by what: both inputs with their
own release, period, value and margin of error, the pairing's identity and
version, the universe the result describes, and how its margin of error was
computed. A provider's own rate is served as the provider's (``derived:
false``), with the provider's row as its one input. A county crime rate
computed from agency reports (ADR-0012) carries its coverage on every row.
"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel

from apps.api.schemas.labels import PlainLabelled

RatioKind = Literal[
    "share", "per_capita", "ratio", "provider_rate", "agency_rate", "time_cost"
]
PairingStatus = Literal["approved", "draft", "needs_review", "deprecated"]
#: How a derived margin of error was reached (ADR-0009 rule 4).
#:
#: ``proportion`` and ``ratio`` are the Census Bureau's formulas for a derived
#: proportion and ratio; ``ratio_fallback`` is the ratio formula used where
#: the proportion formula's radicand is negative, as the Bureau instructs;
#: ``unavailable`` means an input's margin is not published; ``provider``
#: means the provider's own published margin is served; ``none`` means the
#: inputs carry no sampling error the API knows of.
MarginMethod = Literal[
    "proportion", "ratio", "ratio_fallback", "unavailable", "provider", "none"
]
#: Why a row has no value (ADR-0009 rule 2). Never zero.
#: The last four are a county agency rate's refusals (ADR-0012 rule 3 and
#: its amendment: ``agencies_not_loaded`` when an agency the directory links
#: to the county alone has no loaded reports, so coverage cannot be judged).
UnavailableReason = Literal[
    "different_period",
    "denominator_missing",
    "denominator_zero",
    "suppressed_input",
    "no_reporting_agency",
    "only_multi_county_agencies",
    "coverage_below_floor",
    "agencies_not_loaded",
    "partial_input",
]


class DerivedRatioPairing(BaseModel):
    """One reviewed pairing from ``docs/semantics/derived_ratios.json``."""

    ratio_id: str
    kind: RatioKind
    derived: bool
    label: str
    unit: str
    scale: int
    numerator: str
    denominator: Optional[str] = None
    provider_rate: Optional[str] = None
    #: ``agency_rate`` only: the provider rate it reads beside, and its levels.
    reads_beside: Optional[str] = None
    geo_levels: list[str] = []
    #: ``time_cost`` only: the week the wage is divided by, the levels a
    #: wage may be read at, and the price's BLS area code.
    hours_per_week: Optional[int] = None
    wage_geo_levels: list[str] = []
    area: Optional[str] = None
    #: Further lines of the numerator's own ACS table added to it before
    #: dividing (the Bureau's profile-table arithmetic); empty for most.
    numerator_addends: list[str] = []
    dataset: Optional[str] = None
    denominator_label: str
    universe: str
    numerator_is_subset: bool
    status: PairingStatus
    version: int
    reviewer: str
    served: bool
    refusal_reason: Optional[str] = None
    limitations: list[str]
    citations: list[str]


class DerivedRatioCatalogResponse(BaseModel):
    total: int
    items: list[DerivedRatioPairing]


class DerivedRatioInput(PlainLabelled):
    """One served provider row a derived value was computed from."""

    metric_code: str
    metric_display_name: Optional[str] = None
    release: Optional[str] = None
    period_start: Optional[str] = None
    period_end: Optional[str] = None
    value: Optional[str] = None
    value_status: Optional[str] = None
    margin_of_error: Optional[str] = None
    #: True when a null published margin was taken as zero because the
    #: Bureau controls this estimate at this geography level.
    margin_of_error_controlled: bool = False
    #: A sum the source made from schools (NCES): how many of the place's
    #: schools the sum covers and how many it does not, so a ratio over the
    #: schools that reported says how many those are.
    schools_with_value: Optional[str] = None
    schools_without_value: Optional[str] = None


class DerivedRatioCoverage(BaseModel):
    """Whom a county agency rate covers (ADR-0012 rule 3), all FBI figures.

    ``covered_population`` is the reporting agencies' FBI population, the
    rate's denominator; ``linked_population`` is every agency serving only
    this county that has a published population, reporting or not; the
    share is one over the other, and under ``coverage_floor`` the month is
    refused. The agencies are ORIs, as the FBI identifies them.
    """

    covered_population: Optional[str] = None
    linked_population: Optional[str] = None
    coverage_share: Optional[str] = None
    coverage_floor: str
    contributing_agencies: list[str]
    excluded_multi_county_agencies: list[str]
    non_reporting_agencies: list[str]
    unknown_population_agencies: list[str]
    #: Agencies linked to this county alone whose reports were never loaded.
    #: Any of them refuses the month (``agencies_not_loaded``).
    not_loaded_agencies: list[str] = []
    #: Agencies behind this month's rate that reported a tenth or less of
    #: their usual month, when together they make up a tenth or more of the
    #: county's usual offenses (ADR-0012 amendment, 2026-12-28). The rate
    #: stays as computed from the published figures; the note says so.
    low_report_agencies: list[str] = []
    low_report_note: Optional[str] = None


class DerivedRatioObservation(BaseModel):
    ratio_id: str
    derived: bool
    pairing_status: PairingStatus
    pairing_version: int
    geo_id: Optional[str] = None
    geo_level: Optional[str] = None
    geo_name: Optional[str] = None
    period_start: Optional[str] = None
    period_end: Optional[str] = None
    release: Optional[str] = None
    value: Optional[str] = None
    unit: str
    scale: int
    margin_of_error: Optional[str] = None
    margin_of_error_method: MarginMethod
    unavailable_reason: Optional[UnavailableReason] = None
    numerator: Optional[DerivedRatioInput] = None
    denominator: Optional[DerivedRatioInput] = None
    provider_rate: Optional[DerivedRatioInput] = None
    coverage: Optional[DerivedRatioCoverage] = None
    #: ``time_cost`` only: the wage's area, which is the reader's and not the
    #: price's, and whether the wage is the price's own calendar year or the
    #: newest year QCEW has published (ADR-0009 amendment, 2026-11-06).
    wage_geo_id: Optional[str] = None
    wage_geo_name: Optional[str] = None
    wage_year: Optional[Literal["same_year", "newest_published_year"]] = None


class DerivedRatioListResponse(BaseModel):
    """A page of one pairing's values, in the numerator's own served order."""

    ratio: DerivedRatioPairing
    scope: str
    release: Optional[str] = None
    total: int
    limit: int
    offset: int
    items: list[DerivedRatioObservation]
