"""HealthCare.gov landscape files: layouts, plan selection and county placement.

Covers: ETL-143
"""

from __future__ import annotations

import re
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from data_ingestion_toolbox.cms_marketplace.client import (
    CmsMarketplaceFetchError,
    CmsMarketplacePayloadError,
    fetch_file,
)
from data_ingestion_toolbox.cms_marketplace.config import (
    ENROLLMENT_CONTRACT_VERSION,
    LANDSCAPE_CONTRACT_VERSION,
    CmsMarketplaceConfig,
)
from data_ingestion_toolbox.cms_marketplace.measures import (
    ALL_MEASURES,
    measures_for_year,
)
from data_ingestion_toolbox.cms_marketplace.plan import files_to_capture
from data_ingestion_toolbox.cms_marketplace.registry import (
    LANDSCAPE_FILES,
    REGISTERED_FILES,
    files_for_year,
    get_file,
    registered_years,
)
from data_ingestion_toolbox.cms_marketplace.silver_cms_marketplace.parse import (
    CountyKey,
    ParsedFile,
    parse_file,
)
from data_ingestion_toolbox.cms_marketplace.silver_cms_marketplace.places import (
    place_counties,
)
from tests.support.cms_marketplace import (
    FIXTURE_FILES,
    fixture_bytes,
    landscape_bytes,
    plan_row,
)

pytestmark = pytest.mark.unit

GOLD_SQL = (
    Path(__file__).resolve().parents[3]
    / "src/data_ingestion_toolbox/cms_marketplace/gold_cms_marketplace/DDL"
)
FEDERAL_2026 = get_file("2026:federal")


def _figures(parsed: ParsedFile, county: str) -> dict:
    assert not parsed.rejected, parsed.quarantined
    return {
        figure.metric_key: figure
        for figure in parsed.figures
        if figure.county.county_name.upper() == county.upper()
    }


def _made_up(rows: list[dict], **options) -> dict:
    return _figures(parse_file(FEDERAL_2026, landscape_bytes(rows, **options)), "Dane")


@pytest.mark.parametrize("key", FIXTURE_FILES)
def test_every_layout_gives_every_measure_of_its_year(key: str) -> None:
    """Covers: ETL-143 — each layout from 2014 to 2026 yields one figure per
    county and measure, and only the measures its year states."""
    item = get_file(key)
    parsed = parse_file(item, fixture_bytes(key))
    assert not parsed.rejected, parsed.quarantined
    expected = [measure.metric_key for measure in measures_for_year(item.plan_year)]
    by_county: dict[CountyKey, list[str]] = {}
    for figure in parsed.figures:
        by_county.setdefault(figure.county, []).append(figure.metric_key)
    assert by_county.keys() == parsed.rating_areas.keys()
    for keys in by_county.values():
        assert sorted(keys) == sorted(expected)


def test_dane_county_2026_premiums_are_the_listed_plans() -> None:
    """Covers: ETL-143 — the figures equal CMS's own cells for the named plans."""
    figures = _figures(parse_file(FEDERAL_2026, fixture_bytes("2026:federal")), "Dane")
    stated = {
        "lowest_bronze_premium:age_40": ("352.77", "38345WI0080076"),
        "lowest_silver_premium:age_40": ("542.69", "94529WI0240079"),
        "second_lowest_silver_premium:age_40": ("547.95", "94529WI0240058"),
        "lowest_gold_premium:age_40": ("531.28", "94529WI0240063"),
        "second_lowest_silver_medical_deductible": ("5500", "94529WI0240058"),
        "second_lowest_silver_out_of_pocket_maximum": ("8500", "94529WI0240058"),
    }
    assert {
        key: (str(figures[key].value), figures[key].plan.plan_id) for key in stated
    } == stated
    assert figures["lowest_bronze_premium:age_40"].value_source == "$352.77"
    assert figures["issuers"].value == 3
    assert figures["plans"].value == 49


def test_a_binary_fraction_is_served_in_cents_beside_the_file_s_text() -> None:
    """Covers: ETL-143 — 718.5599999999999 in the 2019 file is $718.56."""
    figures = _figures(
        parse_file(get_file("2019:federal"), fixture_bytes("2019:federal")),
        "Oglala Lakota",
    )
    gold = figures["lowest_gold_premium:age_40"]
    assert (gold.value, gold.value_source) == (Decimal("718.56"), "718.5599999999999")


def test_silver_plans_are_ranked_by_the_essential_benefit_part_of_the_premium() -> None:
    """Covers: ETL-143 — a plan with extra benefits has a higher listed premium
    and a lower rank, as CMS ranks it; its own listed premium is served."""
    figures = _made_up(
        [
            plan_row("11111WI0010001", "Silver", 400),
            plan_row(
                "22222WI0010001",
                "Silver",
                420,
                **{"EHB Percent of Total Premium": "96.00%"},
            ),
            plan_row("33333WI0010001", "Silver", 410),
        ]
    )
    second = figures["second_lowest_silver_premium:age_40"]
    assert (second.plan.plan_id, second.value) == ("22222WI0010001", Decimal("420.00"))
    assert figures["second_lowest_silver_ehb_premium:age_40"].value == Decimal("403.20")
    assert figures["lowest_silver_premium:age_40"].value == Decimal("400.00")


def test_years_without_the_share_rank_by_the_listed_premium() -> None:
    """Covers: ETL-143 — 2014 and 2015 state no essential-benefit share, and no
    figure is made for it."""
    figures = _figures(
        parse_file(get_file("2014:NM"), fixture_bytes("2014:NM")), "Bernalillo"
    )
    assert figures["second_lowest_silver_premium:age_40"].value == Decimal("194.37")
    assert not any("ehb" in key for key in figures)


def test_a_county_with_no_such_plan_says_so_and_borrows_nothing() -> None:
    """Covers: ETL-143 — absence is a reason, never a number."""
    figures = _made_up([plan_row("11111WI0010001", "Silver", 400)])
    assert figures["lowest_silver_premium:age_40"].value == Decimal("400.00")
    absent = {
        key: (
            figures[key].value,
            figures[key].value_status,
            figures[key].missing_reason,
        )
        for key in (
            "lowest_bronze_premium:age_21",
            "second_lowest_silver_premium:age_40",
            "second_lowest_silver_medical_deductible",
        )
    }
    assert absent == {
        "lowest_bronze_premium:age_21": (None, "missing", "no_plan_listed"),
        "second_lowest_silver_premium:age_40": (
            None,
            "missing",
            "one_silver_plan_listed",
        ),
        "second_lowest_silver_medical_deductible": (
            None,
            "missing",
            "one_silver_plan_listed",
        ),
    }


def test_an_expanded_bronze_plan_is_a_bronze_plan() -> None:
    """Covers: ETL-143"""
    figures = _made_up(
        [
            plan_row("11111WI0010001", "Bronze", 300),
            plan_row("11111WI0010002", "Expanded Bronze", 290),
        ]
    )
    assert figures["lowest_bronze_premium:age_40"].value == Decimal("290.00")
    assert (figures["issuers"].value, figures["plans"].value) == (1, 2)


def test_a_separate_prescription_deductible_is_noted_and_text_is_no_amount() -> None:
    """Covers: ETL-143"""
    figures = _made_up(
        [
            plan_row("11111WI0010001", "Silver", 400),
            plan_row(
                "11111WI0010002",
                "Silver",
                410,
                **{
                    "Drug Deductible - Individual - Standard": "$500",
                    "Medical Maximum Out Of Pocket - Individual - Standard": "Not Applicable",
                },
            ),
        ]
    )
    deductible = figures["second_lowest_silver_medical_deductible"]
    assert deductible.value == 5000
    assert deductible.footnote == (
        "Prescription drugs have a separate deductible of $500."
    )
    limit = figures["second_lowest_silver_out_of_pocket_maximum"]
    assert (limit.value, limit.value_source, limit.missing_reason) == (
        None,
        "Not Applicable",
        "not_a_dollar_amount",
    )


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"Metal Level": "Copper"}, "metal_level_unknown"),
        ({"State Code": "ZZ"}, "state_unknown"),
        ({"FIPS County Code": "46102"}, "county_code_invalid"),
        ({"Plan ID (Standard Component)": "WI1"}, "plan_id_invalid"),
        ({"Rating Area": "Two"}, "rating_area_unreadable"),
        ({"EHB Percent of Total Premium": None}, "ehb_share_missing"),
        ({"EHB Percent of Total Premium": "140%"}, "ehb_share_out_of_range"),
        ({"Premium Adult Individual Age 40 ": "n/a"}, "premium_unreadable"),
        # The same plan again at another price: neither row can be chosen.
        ({"Plan ID (Standard Component)": "11111WI0010001"}, "plan_repeated"),
    ],
)
def test_one_unreadable_plan_refuses_the_file(change: dict, code: str) -> None:
    """Covers: ETL-143 — the lowest of a list missing a plan may be wrong."""
    parsed = parse_file(
        FEDERAL_2026,
        landscape_bytes(
            [
                plan_row("11111WI0010001", "Silver", 400),
                plan_row("11111WI0010002", "Silver", 410, **change),
            ]
        ),
    )
    assert parsed.rejected and not parsed.figures
    assert [entry.error_code for entry in parsed.quarantined] == [
        "rows_unreadable",
        code,
    ]


def test_a_plan_row_repeated_word_for_word_counts_once() -> None:
    """Covers: ETL-143 — 200 rows of the 2017 file repeat another row."""
    rows = [
        plan_row("11111WI0010001", "Silver", 400),
        plan_row("11111WI0010002", "Silver", 410),
    ]
    parsed = parse_file(FEDERAL_2026, landscape_bytes([*rows, rows[0]]))
    assert not parsed.rejected, parsed.quarantined
    assert (parsed.row_count, parsed.repeated_row_count) == (3, 1)
    once = parse_file(FEDERAL_2026, landscape_bytes(rows))
    assert parsed.figures == once.figures


def test_a_file_that_disagrees_with_its_own_count_or_layout_is_refused() -> None:
    """Covers: ETL-143"""
    row = plan_row("11111WI0010001", "Silver", 400)
    refused = {
        name: parse_file(FEDERAL_2026, payload)
        for name, payload in {
            "row_count_disagrees": landscape_bytes([row], banner=2),
            "columns_missing": landscape_bytes([row], omit=("Rating Area",)),
            "no_rows": landscape_bytes([]),
            "not_a_zip": b"PK\x03\x04 truncated",
        }.items()
    }
    assert {
        name: (parsed.rejected, parsed.quarantined[0].error_code)
        for name, parsed in refused.items()
    } == {name: (True, name) for name in refused}
    assert not parse_file(FEDERAL_2026, landscape_bytes([row], banner=1)).rejected


def test_a_name_is_placed_by_exact_match_and_a_bare_name_is_the_county() -> None:
    """Covers: ETL-143 — CMS writes Fairfax County as Fairfax and the city as
    Fairfax City; a name that fits nothing, or two, is left unplaced."""
    reference = [
        ("state:51|county:059", 1, "51", "Fairfax County"),
        ("state:51|county:600", 2, "51", "Fairfax city"),
        ("state:51|county:710", 3, "51", "Norfolk city"),
        ("state:12|county:057", 4, "12", "Hillsborough County"),
        ("state:35|county:013", 5, "35", "Doña Ana County"),
        ("state:29|county:186", 6, "29", "Ste. Genevieve County"),
        ("state:22|county:059", 7, "22", "La Salle Parish"),
        ("state:02|county:020", 8, "02", "Anchorage Municipality"),
        ("state:32|county:510", 9, "32", "Carson City"),
        ("state:46|county:102", 10, "46", "Oglala Lakota County"),
    ]
    named = {
        ("VA", "Fairfax"): "state:51|county:059",
        ("VA", "FAIRFAX CITY"): "state:51|county:600",
        ("VA", "Norfolk"): "state:51|county:710",
        ("FL", "HILLSBOROUGH"): "state:12|county:057",
        ("NM", "Dona Ana"): "state:35|county:013",
        ("MO", "Sainte Genevieve"): "state:29|county:186",
        ("LA", "LaSalle"): "state:22|county:059",
        ("AK", "ANCHORAGE"): "state:02|county:020",
        ("NV", "Carson City"): "state:32|county:510",
        ("SD", "Shannon"): None,
    }
    placed = place_counties(
        [CountyKey(state, name, None) for state, name in named], reference
    )
    assert {
        (county.state_code, county.county_name): placement.geo_id
        for county, placement in placed.items()
    } == named
    twice = place_counties(
        [CountyKey("LA", "LaSalle", None), CountyKey("LA", "La Salle", None)],
        reference,
    )
    assert {placement.status for placement in twice.values()} == {"ambiguous"}


def test_a_name_the_2014_file_misspells_is_placed_in_its_own_state_only() -> None:
    """Covers: ETL-143"""
    reference = [
        ("state:55|county:078", 1, "55", "Menominee County"),
        ("state:26|county:109", 2, "26", "Menominee County"),
        ("state:51|county:683", 3, "51", "Manassas city"),
        ("state:22|county:095", 4, "22", "St. John the Baptist Parish"),
    ]
    wisconsin = CountyKey("WI", "MENOMONEE", None)
    michigan = CountyKey("MI", "MENOMONEE", None)
    manassas = CountyKey("VA", "MANASSUS CITY", None)
    baptist = CountyKey("LA", "ST. JOHN BAPTIST", None)
    placed = place_counties([wisconsin, michigan, manassas, baptist], reference)
    assert placed[wisconsin].geo_id == "state:55|county:078"
    assert placed[manassas].geo_id == "state:51|county:683"
    assert placed[baptist].geo_id == "state:22|county:095"
    assert placed[wisconsin].match == "source_spelling"
    assert placed[michigan].status == "unmapped"


def test_every_idaho_county_of_its_own_2014_file_is_placed() -> None:
    """Covers: ETL-143 — Idaho's names against the Census county list, in code
    order, which counts by twos from 001."""
    names = (
        "Ada|Adams|Bannock|Bear Lake|Benewah|Bingham|Blaine|Boise|Bonner|"
        "Bonneville|Boundary|Butte|Camas|Canyon|Caribou|Cassia|Clark|Clearwater|"
        "Custer|Elmore|Franklin|Fremont|Gem|Gooding|Idaho|Jefferson|Jerome|"
        "Kootenai|Latah|Lemhi|Lewis|Lincoln|Madison|Minidoka|Nez Perce|Oneida|"
        "Owyhee|Payette|Power|Shoshone|Teton|Twin Falls|Valley|Washington"
    ).split("|")
    assert len(names) == 44
    census = {
        name: f"state:16|county:{2 * position + 1:03d}"
        for position, name in enumerate(names)
    }
    reference = [
        (geo_id, position, "16", f"{name} County")
        for position, (name, geo_id) in enumerate(census.items())
    ]
    placed = place_counties(
        [CountyKey("ID", name.upper(), None) for name in names], reference
    )
    assert {
        county.county_name: placement.geo_id for county, placement in placed.items()
    } == {name.upper(): geo_id for name, geo_id in census.items()}


def test_a_code_is_placed_only_on_its_own_county() -> None:
    """Covers: ETL-143 — a code the shared geography lacks stays unmapped."""
    known = CountyKey("SD", "Oglala Lakota", "46102")
    retired = CountyKey("SD", "Shannon", "46113")
    placed = place_counties(
        [known, retired], [("state:46|county:102", 10, "46", "Oglala Lakota County")]
    )
    assert (placed[known].status, placed[known].match) == ("resolved", "code")
    assert (placed[retired].status, placed[retired].geo_id) == (
        "unmapped",
        "state:46|county:113",
    )


def test_the_registry_and_the_plan_cover_every_year_and_resume() -> None:
    """Covers: ETL-143 — a stopped first load goes on with the years it lacks."""
    assert registered_years() == list(range(2014, 2028))
    assert len(LANDSCAPE_FILES) == 19
    assert len({item.url for item in REGISTERED_FILES}) == len(REGISTERED_FILES) == 41
    assert len({item.key for item in REGISTERED_FILES}) == 41
    first = files_to_capture(None)
    assert set(first) == set(REGISTERED_FILES) and len(first) == 41
    assert [item.plan_year for item in first] == sorted(
        item.plan_year for item in first
    )
    answered = set(registered_years()) - {2015}
    assert files_to_capture(None, answered) == [
        *files_for_year(2015),
        *files_for_year(2026),
        *files_for_year(2027),
    ]
    assert len(files_to_capture({"history": True}, answered)) == 41


def test_gold_defines_the_measures_the_loader_writes() -> None:
    """Covers: ETL-143 — labels, units and parser contract agree in both places."""
    sql = (GOLD_SQL / "gold_cms_marketplace.sql").read_text(encoding="utf-8")
    joined = re.sub(r"'\s*\n\s*\|\| '", "", sql)
    for measure in ALL_MEASURES:
        label = measure.label.removesuffix(f", age {measure.age}")
        assert f"'{measure.measure_id}'" in joined
        assert f"'{label}'" in joined, label
        assert f"'{measure.unit}'" in joined
    assert f"ELSE '{LANDSCAPE_CONTRACT_VERSION}'" in sql
    assert f"THEN '{ENROLLMENT_CONTRACT_VERSION}'" in sql


def test_the_client_names_itself_and_does_not_retry_a_refusal() -> None:
    """Covers: ETL-143"""
    seen: list[dict[str, str]] = []

    class Answer:
        def __init__(self, status: int, content: bytes) -> None:
            self.status, self.content = status, content

        def get(self, url: str, *, headers: dict[str, str]) -> httpx.Response:
            seen.append(headers)
            return httpx.Response(
                self.status, content=self.content, request=httpx.Request("GET", url)
            )

    config = CmsMarketplaceConfig(min_spacing_seconds=0)
    with pytest.raises(CmsMarketplaceFetchError) as refusal:
        fetch_file(FEDERAL_2026, config=config, client=Answer(403, b"no"))
    assert (refusal.value.status, len(seen)) == (403, 1)
    assert seen[0]["User-Agent"].startswith("population-etl-toolbox")
    with pytest.raises(CmsMarketplacePayloadError):
        fetch_file(FEDERAL_2026, config=config, client=Answer(200, b"<html>"))
    waits: list[float] = []
    with pytest.raises(CmsMarketplaceFetchError, match="retry_exhausted"):
        fetch_file(
            FEDERAL_2026,
            config=config,
            client=Answer(503, b""),
            sleep=waits.append,
        )
    assert len(waits) == config.max_attempts - 1
