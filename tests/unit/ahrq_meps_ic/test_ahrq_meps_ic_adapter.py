"""MEPS employer premium files: registry, transport, reading and planning.

Covers: ETL-145
"""

from __future__ import annotations

from decimal import Decimal

import httpx
import pytest

from data_ingestion_toolbox.ahrq_meps_ic.client import (
    AhrqMepsIcFetchError,
    AhrqMepsIcPayloadError,
    fetch_file,
)
from data_ingestion_toolbox.ahrq_meps_ic.config import AhrqMepsIcConfig
from data_ingestion_toolbox.ahrq_meps_ic.measures import MEASURES, measures_for_year
from data_ingestion_toolbox.ahrq_meps_ic.plan import years_to_capture
from data_ingestion_toolbox.ahrq_meps_ic.registry import (
    PLACE_BY_NAME,
    PLACES,
    REGISTERED_FILES,
    files_for_year,
    get_file,
    registered_years,
)
from data_ingestion_toolbox.ahrq_meps_ic.silver_ahrq_meps_ic.parse import (
    NOT_SHOWN,
    RELIABILITY_NOTE,
    SUPPRESSED,
    parse_file,
)
from tests.support import ahrq_meps_ic as meps

pytestmark = pytest.mark.unit

SINGLE, SINGLE_SHARE = MEASURES[0], MEASURES[2]


def _by_place(key: str, payload: bytes | None = None) -> dict[str, object]:
    parsed = parse_file(get_file(key), payload or meps.fixture_bytes(key))
    assert parsed.quarantined is None
    return {figure.place.name: figure for figure in parsed.figures}


def test_the_registry_lists_every_year_but_2007_and_its_addresses() -> None:
    """Covers: ETL-145 — 180 pages, then one workbook per place and year."""
    assert registered_years()[0] == 1996 and registered_years()[-1] == 2025
    assert 2007 not in registered_years() and files_for_year(2007) == ()
    assert len(REGISTERED_FILES) == len({item.url for item in REGISTERED_FILES}) == 440
    assert [len(files_for_year(year)) for year in (2001, 2002, 2020, 2021)] == [
        6,
        8,
        8,
        52,
    ]
    assert get_file("2019:tiif2").url == (
        "https://meps.ahrq.gov/data_stats/summ_tables/insr/state/series_2/2019/tiif2.htm"
    )
    assert get_file("2024:DC").url.endswith("/2024/DistrictofColumbia2024.xlsx")
    with pytest.raises(ValueError, match="unregistered"):
        get_file("2007:tiic1")


def test_an_early_page_keeps_marked_figures_and_names_the_states_it_leaves_out() -> (
    None
):
    """Covers: ETL-145 — a mark in its own cell belongs to the figure before
    it, and a state not shown is missing with that reason."""
    figures = _by_place("1996:tiic2")
    assert len(figures) == 52
    assert figures["United States"].value == Decimal(342)
    marked = figures["Washington"]
    assert (marked.value, marked.footnote) == (Decimal(203), RELIABILITY_NOTE)
    unshown = {
        name for name, item in figures.items() if item.missing_reason == NOT_SHOWN
    }
    assert len(unshown) == 11 and "Wyoming" in unshown
    assert figures["Wyoming"].value is None and figures["Wyoming"].value_source is None


@pytest.mark.parametrize(
    ("key", "place", "value", "error"),
    [
        ("1999:tiic2", "United States", "420.35", "7.43"),
        ("2002:tiif2", "Hawaii", "273", None),
        ("2020:tiid1", "United States", "20758", "123.51"),
        ("2021:WI", "single_premium", "7254", "171.01"),
        ("2025:WI", "family_premium", "27309", None),
        ("2025:US", "single_employee_share", "20.1", None),
    ],
)
def test_each_layout_reads_the_total_column(
    key: str, place: str, value: str, error: str | None
) -> None:
    """Covers: ETL-145 — the figure for employers of every size, as stated."""
    parsed = parse_file(get_file(key), meps.fixture_bytes(key))
    assert parsed.quarantined is None
    (figure,) = [
        item for item in parsed.figures if place in (item.place.name, item.metric_key)
    ]
    assert figure.value == Decimal(value)
    if error is not None:
        assert figure.standard_error == Decimal(error)


def test_a_withheld_figure_is_missing_in_both_layouts() -> None:
    """Covers: ETL-145 — never zero."""
    page = meps.table_page(
        2010,
        SINGLE,
        {place.name: "--" if place.code == "WI" else "1,000" for place in PLACES},
        errors={
            place.name: "--" if place.code == "WI" else "10.00" for place in PLACES
        },
    )
    withheld = _by_place("2010:tiic1", page)["Wisconsin"]
    assert (withheld.value, withheld.missing_reason, withheld.value_source) == (
        None,
        SUPPRESSED,
        "--",
    )
    book = meps.place_workbook(
        2024, PLACE_BY_NAME["Wyoming"], {"family_deductible": "suppressed"}
    )
    parsed = parse_file(get_file("2024:WY"), book)
    reasons = {item.metric_key: item.missing_reason for item in parsed.figures}
    assert reasons.pop("family_deductible") == SUPPRESSED
    assert set(reasons.values()) == {None}


def test_a_wrong_title_is_read_only_where_it_is_known_and_the_file_says_who_it_is() -> (
    None
):
    """Covers: ETL-145 — Georgia's 2024 workbook titles its table Florida."""
    item = get_file("2024:GA")
    parsed = parse_file(item, meps.fixture_bytes("2024:GA"))
    assert parsed.quarantined is None
    premium = parsed.figures[0]
    assert (premium.place.name, premium.value) == ("Georgia", Decimal("7819"))
    assert premium.footnote is not None and "State of Florida" in premium.footnote
    # The same title over a workbook that does not name Georgia again.
    florida = meps.place_workbook(2024, PLACE_BY_NAME["Florida"])
    assert parse_file(item, florida).rejected
    assert parse_file(get_file("2024:AL"), meps.fixture_bytes("2024:GA")).rejected


def _shown(**changes: str | None) -> dict[str, str]:
    values = {place.name: "1,000" for place in PLACES}
    for name, text in changes.items():
        if text is None:
            del values[name]
        else:
            values[name] = text
    return values


@pytest.mark.parametrize(
    ("key", "payload", "code"),
    [
        ("2010:tiic1", meps.table_page(2010, MEASURES[3]), "unexpected_table"),
        ("2010:tiic1", meps.table_page(2011, SINGLE), "unexpected_year"),
        ("2010:tiic1", meps.table_page(2010, SINGLE, _shown(Utah=None)), "places_missing"),
        ("2010:tiic1", meps.table_page(2010, SINGLE, _shown(Utah="n/a")), "unreadable_number"),
        ("2010:tiic1", meps.table_page(2010, SINGLE, _shown(Utah="20.1%")), "unreadable_number"),
        ("2010:tiic1", meps.table_page(2010, SINGLE, _shown(Guam="1,000")), "unknown_place"),
        (
            "2010:tiic1",
            meps.table_page(2010, SINGLE, errors=_shown(Utah=None)),
            "tables_disagree",
        ),
        ("2010:tiic1", b"<html><table></table></html>", "table_missing"),
        ("2024:WI", meps.place_workbook(2024, PLACE_BY_NAME["Utah"]), "unexpected_place"),
        ("2024:WI", meps.place_workbook(2023, PLACE_BY_NAME["Wisconsin"]), "unexpected_place"),
        (
            "2024:WI",
            meps.place_workbook(
                2024, PLACE_BY_NAME["Wisconsin"], {"single_employee_share": "120.0%"}
            ),
            "impossible_share",
        ),
        ("2024:WI", b"PK\x03\x04 not a workbook", "not_a_workbook"),
    ],
)  # fmt: skip
def test_a_file_that_is_not_as_expected_is_refused_whole(
    key: str, payload: bytes, code: str
) -> None:
    """Covers: ETL-145 — no part of such a file is used."""
    parsed = parse_file(get_file(key), payload)
    assert parsed.figures == ()
    assert parsed.quarantined is not None and parsed.quarantined.error_code == code


def test_made_up_files_match_the_real_layouts() -> None:
    """Covers: ETL-145 — the builders the other tests use read as AHRQ's files."""
    for item in (get_file("2010:tiic3"), get_file("2023:ND")):
        payload = meps.FixtureClient(fill=True).get(item.url, headers={}).content
        parsed = parse_file(item, payload)
        assert parsed.quarantined is None
        assert len(parsed.figures) in (len(PLACES), len(measures_for_year(2023)))


def test_a_run_reads_the_newest_year_and_every_year_never_finished() -> None:
    """Covers: ETL-145 — a stopped first load goes on where it was."""
    years = set(registered_years())
    assert years_to_capture(None, years) == [2025]
    assert set(years_to_capture(None, years - {1998, 2021})) == {1998, 2021, 2025}
    assert set(years_to_capture({"history": True}, years)) == years


class _Status:
    def __init__(self, status: int, content: bytes = b"") -> None:
        self.status, self.content, self.calls = status, content, 0
        self.agent = ""

    def get(self, url: str, *, headers: dict[str, str]) -> httpx.Response:
        self.calls += 1
        self.agent = headers["User-Agent"]
        return httpx.Response(
            self.status, content=self.content, request=httpx.Request("GET", url)
        )


def test_a_refusal_is_not_retried_and_a_wrong_page_is_not_kept() -> None:
    """Covers: ETL-145 — a refusal stands; a stand-in page is not a table."""
    item, config = get_file("2019:tiic1"), AhrqMepsIcConfig(min_spacing_seconds=0)
    refused = _Status(403)
    with pytest.raises(AhrqMepsIcFetchError, match="403"):
        fetch_file(item, config=config, client=refused)
    assert refused.calls == 1 and "population-etl-toolbox" in refused.agent
    with pytest.raises(AhrqMepsIcPayloadError):
        fetch_file(item, config=config, client=_Status(200, b"<html>Maintenance"))
    with pytest.raises(AhrqMepsIcPayloadError):
        fetch_file(get_file("2025:WI"), config=config, client=_Status(200, b"<html>"))
    busy = _Status(503)
    with pytest.raises(AhrqMepsIcFetchError, match="retry_exhausted"):
        fetch_file(item, config=config, client=busy, sleep=lambda _seconds: None)
    assert busy.calls == config.max_attempts
