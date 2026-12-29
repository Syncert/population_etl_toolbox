"""Isolated live contract checks for the New York Fed household debt workbooks.

The registered report quarter and the state workbook must answer at their
registered addresses and parse whole. No credential.

Covers: EXT-038
"""

from __future__ import annotations

import logging

import httpx
import pytest

from data_ingestion_toolbox.nyfed_hhdc.client import (
    NyfedHhdcFetchError,
    NyfedHhdcPayloadError,
    fetch_file,
)
from data_ingestion_toolbox.nyfed_hhdc.config import NyfedHhdcConfig
from data_ingestion_toolbox.nyfed_hhdc.registry import (
    FIRST_REPORT,
    STATE_WORKBOOK,
    ReportWorkbook,
)
from data_ingestion_toolbox.nyfed_hhdc.silver_nyfed_hhdc.parse import parse_file
from tests.support.external import classify_external_failure, observe_external_call

pytestmark = [pytest.mark.external, pytest.mark.slow]

LOGGER = logging.getLogger(__name__)


@pytest.mark.parametrize(
    "item", [ReportWorkbook(*FIRST_REPORT), STATE_WORKBOOK], ids=str
)
def test_each_workbook_answers_and_parses_whole(item) -> None:  # noqa: ANN001
    """Covers: EXT-038 — titles, columns, quarters and places are as registered."""
    response, _result = observe_external_call(
        f"nyfed_hhdc:{item.key}",
        lambda: fetch_file(item, config=NyfedHhdcConfig(max_attempts=2)),
        logger=LOGGER,
    )
    parsed = parse_file(item, response.raw_bytes)
    assert not parsed.rejected, parsed.quarantined
    assert parsed.edition and parsed.edition_year
    assert parsed.place_count >= (1 if isinstance(item, ReportWorkbook) else 52)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            NyfedHhdcFetchError("state:current", code="retry_exhausted", status=503),
            "upstream-unavailable",
        ),
        (httpx.ConnectTimeout("timed out"), "upstream-unavailable"),
        (
            NyfedHhdcFetchError("state:current", code="non_retryable_http", status=404),
            "contract-regression",
        ),
        (
            NyfedHhdcPayloadError("state:current", code="not_a_workbook"),
            "contract-regression",
        ),
    ],
)
def test_outages_classify_apart_from_contract_changes(
    error: BaseException, expected: str
) -> None:
    """Covers: EXT-038 — an outage is not reported as a contract regression."""
    assert classify_external_failure(error) == expected
