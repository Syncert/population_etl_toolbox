"""Isolated live contract checks for the American Time Use Survey series.

One keyed request: the first registered batch over the newest window. It must
answer every series with its catalog and parse whole.

Covers: EXT-037
"""

from __future__ import annotations

import logging
import os

import httpx
import pytest

from data_ingestion_toolbox.bls_atus.client import (
    BlsAtusFetchError,
    BlsAtusPayloadError,
    BlsAtusQuotaError,
    fetch_request,
)
from data_ingestion_toolbox.bls_atus.config import BlsAtusConfig
from data_ingestion_toolbox.bls_atus.registry import (
    registered_windows,
    requests_for_window,
)
from data_ingestion_toolbox.bls_atus.silver_bls_atus.parse import parse_answer
from tests.support.external import (
    classify_external_failure,
    observe_external_call,
    require_external_key,
)

pytestmark = [pytest.mark.external, pytest.mark.slow]

LOGGER = logging.getLogger(__name__)


def test_the_newest_window_answers_every_registered_series() -> None:
    """Covers: EXT-037 — every series of the first batch answers, with its catalog."""
    key = require_external_key("BLS_API_KEY", os.environ.get("BLS_API_KEY"))
    item = requests_for_window(registered_windows()[-1])[0]
    response, _result = observe_external_call(
        f"bls_atus:{item.key}",
        lambda: fetch_request(item, config=BlsAtusConfig(api_key=key, max_attempts=2)),
        logger=LOGGER,
    )
    parsed = parse_answer(
        response.raw_bytes,
        series_ids=item.series_ids,
        window_start=item.window_start,
        window_end=item.window_end,
    )
    assert not parsed.rejected, parsed.quarantined
    assert {entry.series_id for entry in parsed.series} == set(item.series_ids)
    assert max(figure.year for figure in parsed.figures) >= 2024


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            BlsAtusFetchError("2023:001", code="retry_exhausted", status=503),
            "upstream-unavailable",
        ),
        (httpx.ConnectTimeout("timed out"), "upstream-unavailable"),
        (
            BlsAtusFetchError("2023:001", code="non_retryable_http", status=404),
            "contract-regression",
        ),
        (
            BlsAtusPayloadError("2023:001", code="series_not_asked_for"),
            "contract-regression",
        ),
    ],
)
def test_outages_classify_apart_from_contract_changes(
    error: BaseException, expected: str
) -> None:
    """Covers: EXT-037 — an outage is not reported as a contract regression."""
    assert classify_external_failure(error) == expected


def test_a_spent_allowance_is_a_quota_error_not_a_contract_change() -> None:
    """Covers: EXT-037 — the quota answer has its own class."""
    error = BlsAtusQuotaError("2023:001", code="daily_threshold")
    assert isinstance(error, BlsAtusFetchError)
    assert "2023:001" in str(error)
