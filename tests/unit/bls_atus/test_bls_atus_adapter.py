"""ATUS series: registry, transport, reading and planning.

Covers: ETL-146
"""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal

import httpx
import pytest

from data_ingestion_toolbox.bls_atus.client import (
    BlsAtusFetchError,
    BlsAtusPayloadError,
    BlsAtusQuotaError,
    fetch_request,
)
from data_ingestion_toolbox.bls_atus.config import BATCH_SIZE, BlsAtusConfig
from data_ingestion_toolbox.bls_atus.plan import request_count, windows_to_capture
from data_ingestion_toolbox.bls_atus.registry import (
    SERIES_BY_ID,
    SeriesRequest,
    batches,
    get_request,
    registered_windows,
    requests_for_window,
)
from data_ingestion_toolbox.bls_atus.series import SERIES
from data_ingestion_toolbox.bls_atus.silver_bls_atus.parse import (
    NOT_PUBLISHED,
    parse_answer,
)
from tests.support import bls_atus as atus

pytestmark = pytest.mark.unit

TODAY = date(2026, 12, 24)


def _parse(document: dict, ids=(atus.WORK_SERIES,), start=2003, end=2022):
    return parse_answer(
        json.dumps(document).encode(),
        series_ids=tuple(ids),
        window_start=start,
        window_end=end,
    )


class _Scripted:
    """Answers each POST with the next scripted response."""

    def __init__(self, *responses: httpx.Response) -> None:
        self.responses = list(responses)
        self.posted: list[dict] = []

    def post(self, url: str, *, json: dict, headers: dict) -> httpx.Response:
        self.posted.append(json)
        return self.responses.pop(0)


def _response(status: int, document: dict | bytes) -> httpx.Response:
    content = document if isinstance(document, bytes) else json.dumps(document).encode()
    return httpx.Response(
        status, content=content, request=httpx.Request("POST", SeriesRequest.url)
    )


def test_the_registered_series_are_unique_tu_ids_with_a_topic_and_title():
    """Covers: ETL-146 — every registered series is an ATUS id, once."""
    assert len(SERIES_BY_ID) == len(SERIES) >= 1
    for item in SERIES:
        assert item.series_id.startswith("TU")
        assert item.topic in {"activity", "company"}
        assert item.title.strip()


def test_requests_hold_at_most_50_sorted_series_over_20_year_windows():
    """Covers: ETL-146 — the API's limits shape the requests."""
    assert registered_windows(TODAY) == (2003, 2023)
    assert registered_windows(date(2043, 1, 1)) == (2003, 2023, 2043)
    flat = [series for batch in batches() for series in batch]
    assert flat == sorted(SERIES_BY_ID)
    assert all(1 <= len(batch) <= BATCH_SIZE for batch in batches())
    first = get_request(2003, 1)
    assert (first.window_start, first.window_end, first.key) == (2003, 2022, "2003:001")
    assert get_request(2023, 1).window_end == 2042
    with pytest.raises(ValueError):
        get_request(2003, len(batches()) + 1)


def test_a_change_to_a_batch_changes_its_scope_and_the_capture_names_no_key():
    """Covers: ETL-146 — a new series list plans the batch again; no key is recorded."""
    one = SeriesRequest(2003, 1, ("TUA", "TUB"))
    two = SeriesRequest(2003, 1, ("TUA", "TUC"))
    assert one.scope != two.scope
    assert one.scope.startswith("001:")
    assert set(one.parameters()) == {
        "window_start",
        "window_end",
        "batch_no",
        "series_digest",
        "series_count",
    }


def test_a_first_load_reads_every_window_and_later_runs_the_newest():
    """Covers: ETL-146 — resume by window; the newest window is always read."""
    assert windows_to_capture({}, set(), today=TODAY) == [2003, 2023]
    assert windows_to_capture({}, {2003, 2023}, today=TODAY) == [2023]
    assert windows_to_capture({}, {2023}, today=TODAY) == [2003, 2023]
    assert windows_to_capture({"history": True}, {2003, 2023}, today=TODAY) == [
        2003,
        2023,
    ]
    per_window = len(requests_for_window(2003))
    assert request_count([2003, 2023]) == 2 * per_window
    # The first load must fit beside bls_ingest's ~344 of the key's 500 a day.
    assert request_count([2003, 2023]) <= 40


def test_the_fixture_answer_reads_every_year_with_2020_not_published():
    """Covers: ETL-146 — BLS's own figures, and its unpublished 2020 kept as missing."""
    parsed = _parse(atus.fixture_answer(2003))
    assert parsed.quarantined is None
    (entry,) = parsed.series
    assert entry.series_title.startswith("Avg hrs per day - Working")
    assert entry.measure_data_type == "Average hours per day"
    assert entry.catalog["demographic_age"] == "15 years and over"
    by_year = {figure.year: figure for figure in parsed.figures}
    assert sorted(by_year) == list(range(2003, 2023))
    assert by_year[2022].value == Decimal("3.50")
    assert by_year[2022].value_source == "3.50"
    assert by_year[2003].value == Decimal("3.69")
    covid = by_year[2020]
    assert (covid.value, covid.value_status, covid.missing_reason) == (
        None,
        "missing",
        NOT_PUBLISHED,
    )
    assert covid.footnote == "M: See Footnote M on www.bls.gov/tus/footnote.htm."
    newer = _parse(atus.fixture_answer(2023), start=2023, end=2042)
    assert {f.year: f.value for f in newer.figures} == {
        2023: Decimal("3.56"),
        2024: Decimal("3.43"),
        2025: Decimal("3.32"),
    }


@pytest.mark.parametrize(
    ("change", "code"),
    [
        (lambda d: d["Results"]["series"].clear(), "series_left_out"),
        (
            lambda d: d["Results"]["series"].append(dict(d["Results"]["series"][0])),
            "series_repeated",
        ),
        (
            lambda d: d["Results"]["series"][0].update(seriesID="TUX"),
            "series_not_asked_for",
        ),
        (
            lambda d: d["Results"]["series"][0]["data"][0].update(period="M01"),
            "not_annual",
        ),
        (
            lambda d: d["Results"]["series"][0]["data"][0].update(year="2030"),
            "year_outside_window",
        ),
        (
            lambda d: d["Results"]["series"][0]["data"][1].update(year="2022"),
            "year_repeated",
        ),
        (
            lambda d: d["Results"]["series"][0]["data"][0].update(value="(NA)"),
            "bad_value",
        ),
        (
            lambda d: d["Results"]["series"][0]["data"][0].update(value="NaN"),
            "bad_value",
        ),
        (lambda d: d["Results"]["series"][0].pop("catalog"), "no_catalog"),
        (lambda d: d.update(status="REQUEST_FAILED"), "request_not_succeeded"),
    ],
)
def test_an_answer_that_is_not_as_asked_is_refused_whole(change, code):
    """Covers: ETL-146 — a malformed answer stores nothing and says why."""
    document = atus.fixture_answer(2003)
    change(document)
    parsed = _parse(document)
    assert parsed.rejected
    assert parsed.quarantined.error_code == code
    assert parsed.figures == () and parsed.series == ()


def test_a_value_is_never_rounded_or_zeroed():
    """Covers: ETL-146 — the stored number is BLS's token exactly."""
    document = atus.fixture_answer(2003)
    document["Results"]["series"][0]["data"][0]["value"] = "0.075"
    document["Results"]["series"][0]["data"][1]["value"] = "-"
    figures = {f.year: f for f in _parse(document).figures}
    assert figures[2022].value == Decimal("0.075")
    assert figures[2021].value is None and figures[2021].value_status == "missing"


def test_the_request_posts_the_key_and_the_window_and_returns_the_bytes():
    """Covers: ETL-146 — one keyed POST, catalog on, 20 years."""
    client = atus.FixtureClient()
    response = fetch_request(
        get_request(2003, 1), config=atus.fixture_config(), client=client
    )
    (body,) = client.posted
    assert body["registrationkey"] == atus.TEST_KEY
    assert body["catalog"] is True
    assert (body["startyear"], body["endyear"]) == ("2003", "2022")
    assert body["seriesid"] == list(get_request(2003, 1).series_ids)
    assert atus.TEST_KEY.encode() not in response.raw_bytes


def test_no_key_means_no_request():
    """Covers: ETL-146 — a missing key fails before anything is asked."""
    client = _Scripted()
    with pytest.raises(BlsAtusFetchError) as raised:
        fetch_request(
            get_request(2003, 1), config=BlsAtusConfig(api_key=""), client=client
        )
    assert raised.value.code == "missing_bls_api_key"
    assert client.posted == []


def test_the_daily_threshold_stops_at_once_and_never_names_the_key():
    """Covers: ETL-146 — a spent allowance is not retried, and BLS's echo of the key stays out."""
    quota = {
        "status": "REQUEST_NOT_PROCESSED",
        "message": [f"daily threshold for key {atus.TEST_KEY} has been reached"],
        "Results": {},
    }
    client = _Scripted(_response(200, quota), _response(200, quota))
    config = BlsAtusConfig(api_key=atus.TEST_KEY, max_attempts=2, min_spacing_seconds=0)
    with pytest.raises(BlsAtusQuotaError) as raised:
        fetch_request(
            get_request(2003, 1), config=config, client=client, sleep=lambda _s: None
        )
    assert len(client.posted) == 1
    assert atus.TEST_KEY not in str(raised.value)


def test_an_answer_that_holds_the_key_is_refused_before_it_is_kept():
    """Covers: ETL-146 — no capture can hold the key."""
    document = atus.fixture_answer(2003)
    document["message"] = [atus.TEST_KEY]
    client = _Scripted(_response(200, document))
    with pytest.raises(BlsAtusPayloadError) as raised:
        fetch_request(get_request(2003, 1), config=atus.fixture_config(), client=client)
    assert raised.value.code == "answer_holds_the_key"


def test_a_refusal_is_not_retried_and_a_server_error_is():
    """Covers: ETL-146 — a 403 is never worked around; a 503 is asked again."""
    config = BlsAtusConfig(api_key=atus.TEST_KEY, max_attempts=3, min_spacing_seconds=0)
    refused = _Scripted(_response(403, b"forbidden"))
    with pytest.raises(BlsAtusFetchError) as raised:
        fetch_request(
            get_request(2003, 1), config=config, client=refused, sleep=lambda _s: None
        )
    assert (raised.value.code, raised.value.status) == ("non_retryable_http", 403)
    assert len(refused.posted) == 1
    flaky = _Scripted(
        _response(503, b"busy"),
        _response(200, atus.answer(list(get_request(2003, 1).series_ids), 2003, 2022)),
    )
    response = fetch_request(
        get_request(2003, 1), config=config, client=flaky, sleep=lambda _s: None
    )
    assert response.http_status == 200 and len(flaky.posted) == 2


def test_a_made_up_entry_has_the_shape_of_a_real_one():
    """Covers: ETL-146 — the filler the e2e and DAG tests use parses like BLS's."""
    parsed = parse_answer(
        json.dumps(atus.answer(["TUX0000001"], 2023, 2042)).encode(),
        series_ids=("TUX0000001",),
        window_start=2023,
        window_end=2042,
    )
    assert parsed.quarantined is None
    assert [f.year for f in parsed.figures] == [2025, 2024, 2023]
