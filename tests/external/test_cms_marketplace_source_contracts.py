"""Isolated live contract checks for the Marketplace plan and enrollment files.

One file of each layout. Each must answer at its registered address and parse
whole; the parser itself refuses a file with an unreadable row, a missing
column or a row count that disagrees with its own banner. No credential.

Covers: EXT-034, EXT-035
"""

from __future__ import annotations

import logging

import httpx
import pytest

from data_ingestion_toolbox.cms_marketplace.client import (
    CmsMarketplaceFetchError,
    CmsMarketplacePayloadError,
    fetch_file,
)
from data_ingestion_toolbox.cms_marketplace.config import CmsMarketplaceConfig
from data_ingestion_toolbox.cms_marketplace.measures import (
    enrollment_measures_for,
    measures_for_year,
)
from data_ingestion_toolbox.cms_marketplace.registry import (
    ENROLLMENT_COUNTY,
    ENROLLMENT_FILES,
    LANDSCAPE_FILES,
    get_file,
)
from data_ingestion_toolbox.cms_marketplace.silver_cms_marketplace.enrollment import (
    parse_enrollment,
)
from data_ingestion_toolbox.cms_marketplace.silver_cms_marketplace.parse import (
    parse_file,
)
from tests.support.external import classify_external_failure, observe_external_call

pytestmark = [pytest.mark.external, pytest.mark.slow]

LOGGER = logging.getLogger(__name__)


@pytest.mark.parametrize(
    ("key", "min_counties"),
    [
        ("2014:NM", 33),
        ("2017:federal", 2000),
        ("2019:federal", 2000),
        (LANDSCAPE_FILES[-1].key, 1500),
    ],
)
def test_each_registered_layout_answers_and_parses_whole(
    key: str, min_counties: int
) -> None:
    """Covers: EXT-034 — address, layout and record count are as registered."""
    item = get_file(key)
    response, _result = observe_external_call(
        f"cms_marketplace:{item.path}",
        lambda: fetch_file(item, config=CmsMarketplaceConfig(max_attempts=2)),
        logger=LOGGER,
    )
    parsed = parse_file(item, response.raw_bytes)
    assert not parsed.rejected, parsed.quarantined[:5]
    assert len(parsed.rating_areas) >= min_counties
    assert len(parsed.figures) == len(parsed.rating_areas) * len(
        measures_for_year(item.plan_year)
    )


@pytest.mark.parametrize(
    "key",
    [
        "2017:enrollment_state",
        "2019:enrollment_county",
        *(item.key for item in ENROLLMENT_FILES[-2:]),
    ],
)
def test_each_enrollment_layout_answers_and_adds_up(key: str) -> None:
    """Covers: EXT-035 — address, layout and published total are as registered."""
    item = get_file(key)
    response, _result = observe_external_call(
        f"cms_marketplace:{item.path}",
        lambda: fetch_file(item, config=CmsMarketplaceConfig(max_attempts=2)),
        logger=LOGGER,
    )
    parsed = parse_enrollment(item, response.raw_bytes)
    assert not parsed.rejected, parsed.quarantined[:5]
    by_county = item.scope == ENROLLMENT_COUNTY
    assert parsed.row_count >= 1500 if by_county else parsed.row_count == 51
    assert len(parsed.figures) == len(parsed.places) * len(
        enrollment_measures_for(item.plan_year, by_county=by_county)
    )


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            CmsMarketplaceFetchError("x.zip", code="retry_exhausted", status=503),
            "upstream-unavailable",
        ),
        (httpx.ConnectTimeout("timed out"), "upstream-unavailable"),
        (
            CmsMarketplaceFetchError("x.zip", code="non_retryable_http", status=404),
            "contract-regression",
        ),
        (
            CmsMarketplacePayloadError("x.zip", code="not_a_zip_container"),
            "contract-regression",
        ),
    ],
)
def test_outages_classify_apart_from_contract_changes(
    error: BaseException, expected: str
) -> None:
    """Covers: EXT-034 — an outage is not reported as a contract regression."""
    assert classify_external_failure(error) == expected
