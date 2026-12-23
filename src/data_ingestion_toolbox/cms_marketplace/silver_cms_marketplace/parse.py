"""Read one landscape file into its county figures.

The file is a workbook, inside a ZIP except for 2019, with one row per plan
and county. Its header moves and its column names change spacing, hyphens and
case from year to year, so columns are found by name with those set aside.
Files from 2019 and 2022 on open with a banner row stating how many records
they hold; a file whose rows do not add up to its own banner is refused.

Which plan is second-lowest follows CMS: silver plans are ranked by the part
of the premium that pays for essential health benefits, the share the files
state from plan year 2016. The 2014 and 2015 files state no share, so those
years rank by the listed premium. The premium served as "listed" is always
the plan's own listed premium.

A row that cannot be read refuses the whole file: the lowest premium of a
list with a plan missing from it may be the wrong plan's. The unreadable rows
are recorded, so the operator sees what the parser has to learn.

The one repeat that is accepted is the 2017 file's: 200 plan rows there are
listed twice in the same county, and nothing the loader reads differs between
the two. Such a plan is counted once. Two rows of one plan that differ in
anything read here still refuse the file.

Nothing is estimated. A county with no bronze plan has a missing bronze
figure that says so; it never borrows a neighbour's or another year's.
"""

from __future__ import annotations

import io
import re
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass, replace
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from data_ingestion_toolbox.cms_ltc.registry import USPS_TO_FIPS
from data_ingestion_toolbox.utility.workbook import (
    Cell,
    WorkbookError,
    read_sheet,
    sheet_names,
)

from ..measures import (
    AGES,
    BENCHMARK_AGE,
    BRONZE,
    FIRST_EHB_YEAR,
    GOLD,
    ISSUER_COUNT,
    METAL_LEVELS,
    PLAN_COUNT,
    SECOND_SILVER_DEDUCTIBLE,
    SECOND_SILVER_SPENDING_LIMIT,
    SILVER,
    premium_key,
)
from ..registry import FEDERAL, LandscapeFile

CENT = Decimal("0.01")
#: FIPS county codes are in the files from this plan year on.
FIRST_FIPS_YEAR = 2017
#: How far down a header may sit; it is row 1 or 2 in every file read.
HEADER_SEARCH_ROWS = 10
#: Unreadable rows recorded one by one; the file's own entry counts them all.
MAX_REPORTED_ROWS = 200

_PLAN_ID = re.compile(r"^[0-9]{5}[A-Z]{2}[0-9]{7}$")
_FIPS = re.compile(r"^[0-9]{5}$")
_RATING_AREA = re.compile(r"^Rating Area ([0-9]{1,3})$")
_MONEY = re.compile(r"^\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)$")

NO_PLAN = "no_plan_listed"
ONE_SILVER = "one_silver_plan_listed"
NOT_AN_AMOUNT = "not_a_dollar_amount"


class LandscapeFileError(ValueError):
    """The whole file cannot be read; ``code`` says why."""

    def __init__(self, code: str, summary: str) -> None:
        self.code = code
        self.summary = summary
        super().__init__(f"{code}: {summary}")


class LandscapeRowError(ValueError):
    """One row cannot be read; ``code`` says why."""

    def __init__(self, code: str, summary: str) -> None:
        self.code = code
        self.summary = summary
        super().__init__(f"{code}: {summary}")


@dataclass(frozen=True)
class Plan:
    """The part of one plan row the county figures need."""

    source_row_index: int
    plan_id: str
    plan_name: str
    issuer_name: str
    metal_level: str
    rating_area: int
    #: Listed monthly premium by age, as (the file's own text, dollars).
    premiums: dict[int, tuple[str, Decimal]]
    ehb_share: Decimal | None
    medical_deductible: str | None
    drug_deductible: str | None
    medical_spending_limit: str | None
    drug_spending_limit: str | None


@dataclass(frozen=True)
class CountyKey:
    state_code: str
    county_name: str
    #: The file's own five-digit code; None before plan year 2017.
    county_fips: str | None


@dataclass(frozen=True)
class CountyFigure:
    county: CountyKey
    metric_key: str
    value: Decimal | None
    value_source: str | None
    missing_reason: str | None = None
    #: The plan the figure is read from; None for a count.
    plan: Plan | None = None
    footnote: str | None = None

    @property
    def value_status(self) -> str:
        return "missing" if self.value is None else "valid"


@dataclass(frozen=True)
class Quarantined:
    source_row_index: int
    error_code: str
    error_summary: str


@dataclass(frozen=True)
class ParsedFile:
    figures: tuple[CountyFigure, ...]
    #: Every rating area each county's plans are priced for.
    rating_areas: dict[CountyKey, tuple[int, ...]]
    quarantined: tuple[Quarantined, ...]
    row_count: int
    #: The record count the file states about itself, where it has one.
    stated_row_count: int | None = None
    rejected: bool = False
    #: Rows that repeat a plan of the same county in everything read here.
    repeated_row_count: int = 0


def _normalise(header: str) -> str:
    """Lower case, spaces collapsed, none around a hyphen."""
    return re.sub(r"\s*-\s*", "-", " ".join(header.split())).lower()


#: field -> the normalised headers it is found under.
_COLUMNS: dict[str, tuple[str, ...]] = {
    "state": ("state code", "state"),
    "county": ("county name", "county"),
    "fips": ("fips county code",),
    "metal": ("metal level",),
    "issuer": ("issuer name",),
    "plan_id": ("plan id (standard component)",),
    "plan_name": ("plan marketing name",),
    "rating_area": ("rating area",),
    "ehb": ("ehb percent of total premium",),
    "medical_deductible": ("medical deductible-individual-standard",),
    "drug_deductible": ("drug deductible-individual-standard",),
    "medical_spending_limit": ("medical maximum out of pocket-individual-standard",),
    "drug_spending_limit": ("drug maximum out of pocket-individual-standard",),
    **{f"age_{age}": (f"premium adult individual age {age}",) for age in AGES},
}


def _required(plan_year: int) -> set[str]:
    required = set(_COLUMNS)
    if plan_year < FIRST_FIPS_YEAR:
        required.discard("fips")
    if plan_year < FIRST_EHB_YEAR:
        required.discard("ehb")
    return required


def _workbook(payload: bytes) -> bytes:
    """The workbook itself: the payload, or the one workbook inside it."""
    try:
        archive = zipfile.ZipFile(io.BytesIO(payload))
    except zipfile.BadZipFile as exc:
        raise LandscapeFileError("not_a_zip", "the file is not a ZIP") from exc
    with archive:
        names = archive.namelist()
        if "xl/workbook.xml" in names:
            return payload
        members = [
            name
            for name in names
            if name.lower().endswith(".xlsx") and not name.startswith("__MACOSX/")
        ]
        if len(members) != 1:
            raise LandscapeFileError(
                "workbook_missing", f"the ZIP holds {len(members)} workbooks, not one"
            )
        try:
            return archive.read(members[0])
        except (zipfile.BadZipFile, NotImplementedError) as exc:
            raise LandscapeFileError(
                "unreadable_member", f"{members[0]} cannot be unpacked"
            ) from exc


def _plan_sheet(workbook: bytes) -> str:
    """The one sheet that is not the instructions page."""
    names = [
        name
        for name in sheet_names(workbook)
        if "medical" in name.lower() and "instruction" not in name.lower()
    ]
    if len(names) != 1:
        raise LandscapeFileError(
            "plan_sheet_missing", f"{len(names)} sheets look like the plan list"
        )
    return names[0]


def _header(
    rows: Iterator[tuple[int, dict[int, Cell]]], plan_year: int
) -> tuple[dict[str, int], int | None]:
    """(field -> column number, the banner's record count)."""
    stated: int | None = None
    for position, (_number, cells) in enumerate(rows):
        if position >= HEADER_SEARCH_ROWS:
            break
        found: dict[str, int] = {}
        for column, cell in cells.items():
            found.setdefault(_normalise(cell.value), column)
        if "displayed records" in found:
            count = cells.get(found["displayed records"] - 1)
            if count is None or not count.value.strip().isdigit():
                raise LandscapeFileError(
                    "banner_unreadable", "the banner row states no record count"
                )
            stated = int(count.value)
            continue
        if "metal level" not in found:
            continue
        columns = {
            name: next(found[header] for header in headers if header in found)
            for name, headers in _COLUMNS.items()
            if any(header in found for header in headers)
        }
        absent = sorted(_required(plan_year) - set(columns))
        if absent:
            raise LandscapeFileError(
                "columns_missing", f"the file has no column for {', '.join(absent)}"
            )
        return columns, stated
    raise LandscapeFileError("header_missing", "no row names the plan columns")


def _share(text: str) -> Decimal:
    """``99.25%``, ``0.9925`` and ``1`` all as a share of one."""
    stripped = text.strip()
    percent = stripped.endswith("%")
    try:
        value = Decimal(stripped.rstrip("%").strip())
    except InvalidOperation as exc:
        raise LandscapeRowError(
            "ehb_share_unreadable", f"{text!r} is not a share"
        ) from exc
    share = value / 100 if percent else value
    if not 0 < share <= 1:
        raise LandscapeRowError("ehb_share_out_of_range", f"{text!r} is not a share")
    return share


def _money(text: str | None) -> Decimal | None:
    match = _MONEY.match(text.strip()) if text else None
    return Decimal(match.group(1).replace(",", "")) if match else None


def _premium(text: str) -> Decimal:
    """A listed premium in dollars and cents.

    The files store some as binary floating point (``271.22000000000003``);
    a premium is a whole number of cents, and the file's own text is kept
    beside it.
    """
    try:
        value = Decimal(text.strip().lstrip("$").replace(",", ""))
    except InvalidOperation as exc:
        raise LandscapeRowError(
            "premium_unreadable", f"{text!r} is not a premium"
        ) from exc
    if not value.is_finite() or value <= 0:
        raise LandscapeRowError("premium_unreadable", f"{text!r} is not a premium")
    return value.quantize(CENT, ROUND_HALF_UP)


def _read_row(
    index: int, cells: dict[int, Cell], columns: dict[str, int], item: LandscapeFile
) -> tuple[CountyKey, Plan]:
    def text(name: str) -> str | None:
        cell = cells.get(columns[name]) if name in columns else None
        value = " ".join(cell.value.split()) if cell else ""
        return value or None

    state = (text("state") or "").upper()
    if state not in USPS_TO_FIPS:
        raise LandscapeRowError("state_unknown", f"{state!r} is not a state")
    if item.scope != FEDERAL and state != item.scope:
        raise LandscapeRowError(
            "state_unexpected", f"{state} is in the file for {item.scope}"
        )
    county = text("county")
    if county is None:
        raise LandscapeRowError("county_missing", "the row names no county")
    fips = None
    if item.plan_year >= FIRST_FIPS_YEAR:
        fips = (text("fips") or "").zfill(5)
        if not _FIPS.match(fips) or not fips.startswith(USPS_TO_FIPS[state]):
            raise LandscapeRowError(
                "county_code_invalid", f"{fips!r} is not a county of {state}"
            )
    metal = (text("metal") or "").title()
    if metal not in METAL_LEVELS:
        raise LandscapeRowError("metal_level_unknown", f"{metal!r}")
    plan_id = (text("plan_id") or "").upper()
    if not _PLAN_ID.match(plan_id):
        raise LandscapeRowError("plan_id_invalid", f"{plan_id!r}")
    area = _RATING_AREA.match(text("rating_area") or "")
    if area is None:
        raise LandscapeRowError("rating_area_unreadable", f"{text('rating_area')!r}")
    premiums: dict[int, tuple[str, Decimal]] = {}
    for age in AGES:
        stated = text(f"age_{age}")
        # A child-only plan lists no adult premium, and "++" marks one the
        # issuer had yet to file.
        if stated is not None and stated != "++":
            premiums[age] = (stated, _premium(stated))
    share = text("ehb")
    # Only silver plans are ranked by it, and some catastrophic plans state none.
    if (
        item.plan_year >= FIRST_EHB_YEAR
        and metal in SILVER
        and share is None
        and premiums
    ):
        raise LandscapeRowError("ehb_share_missing", "no essential-benefit share")
    return CountyKey(state, county, fips), Plan(
        source_row_index=index,
        plan_id=plan_id,
        plan_name=text("plan_name") or "",
        issuer_name=text("issuer") or "",
        metal_level=metal,
        rating_area=int(area.group(1)),
        premiums=premiums,
        ehb_share=_share(share) if share is not None else None,
        medical_deductible=text("medical_deductible"),
        drug_deductible=text("drug_deductible"),
        medical_spending_limit=text("medical_spending_limit"),
        drug_spending_limit=text("drug_spending_limit"),
    )


def ehb_premium(plan: Plan, age: int) -> Decimal:
    """The part of the premium that pays for essential health benefits."""
    if plan.ehb_share is None:
        raise ValueError(f"plan {plan.plan_id} states no essential-benefit share")
    return (plan.premiums[age][1] * plan.ehb_share).quantize(CENT, ROUND_HALF_UP)


def _by_listed_premium(plans: list[Plan], age: int) -> list[Plan]:
    return sorted(
        (plan for plan in plans if age in plan.premiums),
        key=lambda plan: (plan.premiums[age][1], plan.plan_id),
    )


def _by_benchmark_rule(plans: list[Plan], age: int, plan_year: int) -> list[Plan]:
    """Silver plans in the order CMS ranks them (module docstring)."""
    ranked = _by_listed_premium(plans, age)
    if plan_year < FIRST_EHB_YEAR:
        return ranked
    return sorted(ranked, key=lambda plan: ehb_premium(plan, age))


def _amount(
    county: CountyKey,
    metric_key: str,
    plan: Plan,
    amount: str | None,
    drug_amount: str | None,
    noun: str,
) -> CountyFigure:
    value = _money(amount)
    separate = _money(drug_amount)
    return CountyFigure(
        county,
        metric_key,
        value,
        amount,
        missing_reason=None if value is not None else NOT_AN_AMOUNT,
        plan=plan,
        footnote=(
            f"Prescription drugs have a separate {noun} of {drug_amount}."
            if separate is not None
            else None
        ),
    )


def county_figures(
    county: CountyKey, plans: list[Plan], plan_year: int
) -> list[CountyFigure]:
    """Every figure of one county, in the order the measures are registered."""

    def lowest(measure_id: str, metals: frozenset[str]) -> Iterator[CountyFigure]:
        offered = [plan for plan in plans if plan.metal_level in metals]
        for age in AGES:
            ranked = _by_listed_premium(offered, age)
            key = premium_key(measure_id, age)
            if ranked:
                source, value = ranked[0].premiums[age]
                yield CountyFigure(county, key, value, source, plan=ranked[0])
            else:
                yield CountyFigure(county, key, None, None, missing_reason=NO_PLAN)

    silver = [plan for plan in plans if plan.metal_level in SILVER]
    second: dict[int, Plan | None] = {}
    reason: dict[int, str | None] = {}
    for age in AGES:
        ranked = _by_benchmark_rule(silver, age, plan_year)
        second[age] = ranked[1] if len(ranked) > 1 else None
        reason[age] = None if len(ranked) > 1 else (ONE_SILVER if ranked else NO_PLAN)

    figures = [
        *lowest("lowest_bronze_premium", BRONZE),
        *lowest("lowest_silver_premium", SILVER),
    ]
    for age in AGES:
        plan = second[age]
        key = premium_key("second_lowest_silver_premium", age)
        if plan is None:
            figures.append(
                CountyFigure(county, key, None, None, missing_reason=reason[age])
            )
        else:
            source, value = plan.premiums[age]
            figures.append(CountyFigure(county, key, value, source, plan=plan))
    if plan_year >= FIRST_EHB_YEAR:
        for age in AGES:
            plan = second[age]
            key = premium_key("second_lowest_silver_ehb_premium", age)
            if plan is None:
                figures.append(
                    CountyFigure(county, key, None, None, missing_reason=reason[age])
                )
            else:
                figures.append(
                    CountyFigure(
                        county,
                        key,
                        ehb_premium(plan, age),
                        f"{plan.premiums[age][0]} x {plan.ehb_share}",
                        plan=plan,
                    )
                )
    figures.extend(lowest("lowest_gold_premium", GOLD))
    benchmark = second[BENCHMARK_AGE]
    if benchmark is None:
        figures.extend(
            CountyFigure(county, key, None, None, missing_reason=reason[BENCHMARK_AGE])
            for key in (SECOND_SILVER_DEDUCTIBLE, SECOND_SILVER_SPENDING_LIMIT)
        )
    else:
        figures.append(
            _amount(
                county,
                SECOND_SILVER_DEDUCTIBLE,
                benchmark,
                benchmark.medical_deductible,
                benchmark.drug_deductible,
                "deductible",
            )
        )
        figures.append(
            _amount(
                county,
                SECOND_SILVER_SPENDING_LIMIT,
                benchmark,
                benchmark.medical_spending_limit,
                benchmark.drug_spending_limit,
                "out-of-pocket maximum",
            )
        )
    # The first five characters of a plan id are the issuer's HIOS id, the
    # identity CMS counts issuers by.
    figures.append(
        CountyFigure(
            county,
            ISSUER_COUNT,
            Decimal(len({plan.plan_id[:5] for plan in plans})),
            None,
        )
    )
    figures.append(CountyFigure(county, PLAN_COUNT, Decimal(len(plans)), None))
    return figures


def _refused(code: str, summary: str, row_count: int = 0) -> ParsedFile:
    return ParsedFile(
        figures=(),
        rating_areas={},
        quarantined=(Quarantined(0, code, summary),),
        row_count=row_count,
        rejected=True,
    )


def _same_listing(first: Plan, second: Plan) -> bool:
    """Whether two rows of one plan and county agree in everything read."""
    return replace(second, source_row_index=first.source_row_index) == first


def parse_file(item: LandscapeFile, payload: bytes) -> ParsedFile:
    """Every county figure of one file, or why the file was refused."""
    counties: dict[CountyKey, dict[str, Plan]] = {}
    quarantined: list[Quarantined] = []
    row_count = repeated = 0
    try:
        workbook = _workbook(payload)
        rows = read_sheet(workbook, _plan_sheet(workbook))
        columns, stated = _header(rows, item.plan_year)
        for index, cells in rows:
            if not any(cell.value.strip() for cell in cells.values()):
                continue
            row_count += 1
            try:
                county, plan = _read_row(index, cells, columns, item)
                plans = counties.setdefault(county, {})
                listed = plans.get(plan.plan_id)
                if listed is not None:
                    if _same_listing(listed, plan):
                        repeated += 1
                        continue
                    raise LandscapeRowError(
                        "plan_repeated",
                        f"{plan.plan_id} is listed twice, differently, in "
                        f"{county.county_name}, {county.state_code}",
                    )
                plans[plan.plan_id] = plan
            except LandscapeRowError as exc:
                quarantined.append(Quarantined(index, exc.code, exc.summary))
    except LandscapeFileError as exc:
        return _refused(exc.code, exc.summary, row_count)
    except WorkbookError as exc:
        return _refused(exc.code, "the workbook cannot be read", row_count)
    if row_count == 0:
        return _refused("no_rows", "the plan list has no rows")
    if stated is not None and stated != row_count:
        return _refused(
            "row_count_disagrees",
            f"the file states {stated} records and holds {row_count}",
            row_count,
        )
    if quarantined:
        summary = f"{len(quarantined)} of {row_count} rows cannot be read"
        return ParsedFile(
            figures=(),
            rating_areas={},
            quarantined=(
                Quarantined(0, "rows_unreadable", summary),
                *quarantined[:MAX_REPORTED_ROWS],
            ),
            row_count=row_count,
            stated_row_count=stated,
            rejected=True,
        )
    figures = [
        figure
        for county, held in counties.items()
        for figure in county_figures(county, list(held.values()), item.plan_year)
    ]
    return ParsedFile(
        figures=tuple(figures),
        rating_areas={
            county: tuple(sorted({plan.rating_area for plan in held.values()}))
            for county, held in counties.items()
        },
        quarantined=(),
        row_count=row_count,
        stated_row_count=stated,
        repeated_row_count=repeated,
    )
