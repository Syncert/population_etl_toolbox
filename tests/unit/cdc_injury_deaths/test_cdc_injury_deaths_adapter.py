"""Offline contract of the CDC injury death adapter (registry, client, parser).

The rows are CDC's own (tests/fixtures/cdc_injury_deaths/SOURCE_NOTES.md).

Covers: ETL-147
"""

from __future__ import annotations

import copy
import re
from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from data_ingestion_toolbox.cdc_injury_deaths.client import (
    CdcInjuryFetchError,
    CdcInjuryPayloadError,
    fetch_page,
    fetch_view,
    page_parameters,
)
from data_ingestion_toolbox.cdc_injury_deaths.config import CdcInjuryDeathsConfig
from data_ingestion_toolbox.cdc_injury_deaths.registry import (
    DATASETS,
    INTENTS,
    MEASURES,
    get_dataset,
)
from data_ingestion_toolbox.cdc_injury_deaths.silver_cdc_injury_deaths.parse import (
    MODELED,
    MODELED_SOURCE,
    RANGE_ONLY,
    SUPPRESSED,
    UNSTABLE,
    parse_rows,
)
from tests.support.cdc_injury_deaths import FixtureClient, fixture_rows, fixture_view

pytestmark = pytest.mark.unit

GOLD_DDL = (
    Path(__file__).resolve().parents[3]
    / "src/data_ingestion_toolbox/cdc_injury_deaths/gold_cdc_injury_deaths/DDL"
    / "gold_cdc_injury_deaths.sql"
)


def _parsed(level: str, rows=None):
    return parse_rows(
        get_dataset(level), rows if rows is not None else fixture_rows(level)
    )


def _figure(parsed, metric_key: str, geo_id: str, kind: str, start: date):
    return next(
        item
        for item in parsed.figures
        if item.metric_key == metric_key
        and item.place.geo_id == geo_id
        and item.period_type == kind
        and item.period_start == start
    )


def test_the_registry_names_three_datasets_and_ten_measures() -> None:
    """Covers: ETL-147 — county, state and nation; a count and a rate per intent."""
    assert [(item.level, item.dataset_id) for item in DATASETS] == [
        ("county", "psx4-wq38"),
        ("state", "fpsi-y8tj"),
        ("nation", "t6u2-f84c"),
    ]
    assert len(MEASURES) == 2 * len(INTENTS) == 10
    for item in DATASETS:
        columns = {
            column["fieldName"] for column in fixture_view(item.level)["columns"]
        }
        assert {item.count_column, "rate", "intent", "period"} <= columns
        assert ("rate_m" in columns) is item.has_model_flag


def test_the_measures_equal_the_gold_definition() -> None:
    """Covers: ETL-147 — measure_definition lists exactly the registry's measures."""
    text = GOLD_DDL.read_text(encoding="utf-8")
    listed = set(
        re.findall(r"\('([a-z_]+)',\s*'([A-Za-z_]+)',\s*'([^']+)',\s*'([^']+)',", text)
    )
    assert listed == {
        (item.metric_key, item.intent.code, item.label, item.unit) for item in MEASURES
    }


def test_a_county_read_keeps_cdc_counts_and_never_a_modeled_rate() -> None:
    """Covers: ETL-147 — published counts and observed rates only."""
    parsed = _parsed("county")
    assert parsed.quarantined is None
    assert (parsed.rows_read, parsed.rows_set_aside) == (210, 35)
    dane = "state:55|county:025"
    suicide = _figure(parsed, "suicide_deaths", dane, "year", date(2022, 1, 1))
    assert (suicide.value, suicide.value_source, suicide.data_as_of) == (
        Decimal("93"),
        "93",
        date(2026, 5, 14),
    )
    rate = _figure(parsed, "suicide_death_rate", dane, "year", date(2022, 1, 1))
    assert rate.value == Decimal("16.4")
    withheld = _figure(
        parsed, "firearm_homicide_deaths", dane, "year", date(2022, 1, 1)
    )
    assert (withheld.value, withheld.missing_reason) == (None, SUPPRESSED)
    modeled = _figure(
        parsed, "firearm_homicide_death_rate", dane, "year", date(2022, 1, 1)
    )
    assert (modeled.value, modeled.value_source, modeled.missing_reason) == (
        None,
        MODELED_SOURCE,
        MODELED,
    )
    assert all(
        item.value is None and item.value_source == MODELED_SOURCE
        for item in parsed.figures
        if item.missing_reason == MODELED
    )
    holmes = _figure(
        parsed, "homicide_deaths", "state:28|county:051", "year", date(2022, 1, 1)
    )
    assert (holmes.value, holmes.value_source, holmes.missing_reason) == (
        None,
        "10-50",
        RANGE_ONLY,
    )
    zero = _figure(
        parsed,
        "suicide_deaths",
        "state:02|county:230",
        "trailing_12_months",
        date(2025, 8, 1),
    )
    assert zero.value == Decimal("0") and zero.value_status == "valid"
    unstable = _figure(
        parsed,
        "suicide_death_rate",
        "state:02|county:230",
        "trailing_12_months",
        date(2025, 8, 1),
    )
    assert unstable.missing_reason == UNSTABLE
    window = _figure(
        parsed, "suicide_deaths", dane, "trailing_12_months", date(2025, 8, 1)
    )
    assert (window.period_end, window.period_label) == (
        date(2026, 7, 31),
        "August, 2025 to July, 2026",
    )


def test_state_and_national_reads() -> None:
    """Covers: ETL-147 — a state's withheld count; the nation by month, year and window."""
    state = _parsed("state")
    vermont = _figure(
        state, "firearm_homicide_deaths", "state:50", "year", date(2019, 1, 1)
    )
    assert (vermont.value, vermont.missing_reason) == (None, SUPPRESSED)
    nation = _parsed("nation")
    assert nation.quarantined is None and nation.rows_set_aside == 97
    month = _figure(nation, "homicide_deaths", "us:1", "month", date(2019, 1, 1))
    assert (month.value, month.period_end) == (Decimal("1574"), date(2019, 1, 31))
    year = _figure(nation, "homicide_deaths", "us:1", "year", date(2025, 1, 1))
    assert (year.value, year.period_end) == (Decimal("17271"), date(2025, 12, 31))
    window = _figure(
        nation, "suicide_deaths", "us:1", "trailing_12_months", date(2025, 8, 1)
    )
    assert (window.value, window.period_end) == (Decimal("48078"), date(2026, 7, 31))


@pytest.mark.parametrize(
    ("level", "field", "text", "code"),
    [
        ("county", "count_sup", "about 5", "unreadable_count"),
        ("county", "rate", "n/a", "unreadable_rate"),
        ("county", "rate_m", "0.5", "unreadable_model_flag"),
        ("county", "intent", "All_Injury", "unexpected_intent"),
        ("county", "period", "2019-2020", "unexpected_period"),
        ("county", "geoid", "55", "unexpected_place"),
        ("state", "geoid", "Wisconsin", "unexpected_place"),
        ("nation", "type", "week", "unexpected_period"),
        ("nation", "geoid", "US", "unexpected_place"),
    ],
)
def test_a_read_not_as_registered_is_refused_whole(
    level: str, field: str, text: str, code: str
) -> None:
    """Covers: ETL-147 — one bad row refuses the read; nothing is half-kept."""
    rows = copy.deepcopy(fixture_rows(level))
    target = next(row for row in rows if row["intent"] != "Drug_OD")
    target[field] = text
    parsed = _parsed(level, rows)
    assert parsed.quarantined is not None and parsed.quarantined.error_code == code
    assert parsed.figures == []


def test_a_repeated_row_is_refused() -> None:
    """Covers: ETL-147 — the same intent, place and period twice."""
    rows = copy.deepcopy(fixture_rows("state"))
    twin = dict(next(row for row in rows if row["intent"] == "All_Suicide"))
    twin[":id"] = "row-twin"
    parsed = _parsed("state", [*rows, twin])
    assert parsed.quarantined is not None
    assert parsed.quarantined.error_code == "repeated_row"


def test_pages_are_asked_for_in_row_id_order() -> None:
    """Covers: ETL-147 — the fixed order that keeps pages from overlapping."""
    assert page_parameters(offset=100, limit=50) == {
        "$select": ":id, *",
        "$order": ":id",
        "$limit": 50,
        "$offset": 100,
    }
    client = FixtureClient()
    config = CdcInjuryDeathsConfig(page_size=40, max_attempts=1)
    page = fetch_page(get_dataset("county"), 40, config=config, client=client)
    assert page.row_count == 40
    view = fetch_view(get_dataset("county"), config=config, client=client)
    assert view.row_count is None


class _Answers:
    def __init__(self, *responses: httpx.Response) -> None:
        self.responses = list(responses)
        self.calls = 0

    def get(self, url: str, **_kwargs) -> httpx.Response:
        self.calls += 1
        return self.responses.pop(0)

    def close(self) -> None:
        return None


def _response(status: int, body: bytes) -> httpx.Response:
    return httpx.Response(
        status, content=body, request=httpx.Request("GET", "https://x")
    )


def test_a_refusal_is_not_retried_and_a_wrong_shape_is_not_kept() -> None:
    """Covers: ETL-147 — a 4xx is never worked around; a non-list page is refused."""
    config = CdcInjuryDeathsConfig(max_attempts=3, min_spacing_seconds=0)
    refusing = _Answers(_response(403, b"no"))
    with pytest.raises(CdcInjuryFetchError) as refused:
        fetch_page(
            get_dataset("state"),
            0,
            config=config,
            client=refusing,
            sleep=lambda _s: None,
        )
    assert (refused.value.status, refusing.calls) == (403, 1)
    with pytest.raises(CdcInjuryPayloadError):
        fetch_page(
            get_dataset("state"),
            0,
            config=config,
            client=_Answers(_response(200, b'{"error": true}')),
            sleep=lambda _s: None,
        )
    with pytest.raises(CdcInjuryPayloadError):
        fetch_view(
            get_dataset("state"),
            config=config,
            client=_Answers(_response(200, b'{"columns": []}')),
            sleep=lambda _s: None,
        )
    flaky = _Answers(_response(503, b""), _response(200, b"[]"))
    page = fetch_page(
        get_dataset("state"), 0, config=config, client=flaky, sleep=lambda _s: None
    )
    assert (page.row_count, flaky.calls) == (0, 2)
