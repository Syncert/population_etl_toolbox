"""Isolated live contract checks for the MEPS Insurance Component tables.

One file of each layout. Each must answer at its registered address and parse
whole. No credential.

Covers: EXT-036
"""

from __future__ import annotations

import logging

import httpx
import pytest

from data_ingestion_toolbox.ahrq_meps_ic.client import (
    AhrqMepsIcFetchError,
    AhrqMepsIcPayloadError,
    fetch_file,
)
from data_ingestion_toolbox.ahrq_meps_ic.config import AhrqMepsIcConfig
from data_ingestion_toolbox.ahrq_meps_ic.registry import (
    PLACES,
    REGISTERED_FILES,
    get_file,
)
from data_ingestion_toolbox.ahrq_meps_ic.silver_ahrq_meps_ic.parse import parse_file
from tests.support.external import classify_external_failure, observe_external_call

pytestmark = [pytest.mark.external, pytest.mark.slow]

LOGGER = logging.getLogger(__name__)


@pytest.mark.parametrize(
    "key", ["1999:tiic2", "2020:tiif2", "2024:GA", REGISTERED_FILES[-1].key]
)
def test_each_layout_answers_and_parses_whole(key: str) -> None:
    """Covers: EXT-036 — address, titles, columns and places are as registered."""
    item = get_file(key)
    response, _result = observe_external_call(
        f"ahrq_meps_ic:{item.path}",
        lambda: fetch_file(item, config=AhrqMepsIcConfig(max_attempts=2)),
        logger=LOGGER,
    )
    parsed = parse_file(item, response.raw_bytes)
    assert not parsed.rejected, parsed.quarantined
    assert len(parsed.figures) == (len(PLACES) if item.year <= 2020 else 8)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            AhrqMepsIcFetchError("x.htm", code="retry_exhausted", status=503),
            "upstream-unavailable",
        ),
        (httpx.ConnectTimeout("timed out"), "upstream-unavailable"),
        (
            AhrqMepsIcFetchError("x.htm", code="non_retryable_http", status=404),
            "contract-regression",
        ),
        (
            AhrqMepsIcPayloadError("x.htm", code="not_the_file_asked_for"),
            "contract-regression",
        ),
    ],
)
def test_outages_classify_apart_from_contract_changes(
    error: BaseException, expected: str
) -> None:
    """Covers: EXT-036 — an outage is not reported as a contract regression."""
    assert classify_external_failure(error) == expected
