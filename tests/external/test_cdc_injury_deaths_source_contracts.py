"""Isolated live contract checks for CDC's injury death datasets.

Each registered dataset's view document and first page. No credential.

Covers: EXT-037
"""

from __future__ import annotations

import logging

import httpx
import pytest

from data_ingestion_toolbox.cdc_injury_deaths.client import (
    CdcInjuryFetchError,
    CdcInjuryPayloadError,
    fetch_page,
    fetch_view,
    page_rows,
    view_document,
)
from data_ingestion_toolbox.cdc_injury_deaths.config import CdcInjuryDeathsConfig
from data_ingestion_toolbox.cdc_injury_deaths.registry import DATASETS
from data_ingestion_toolbox.cdc_injury_deaths.silver_cdc_injury_deaths.parse import (
    parse_rows,
)
from tests.support.external import classify_external_failure, observe_external_call

pytestmark = [pytest.mark.external, pytest.mark.slow]

LOGGER = logging.getLogger(__name__)
CONFIG = CdcInjuryDeathsConfig(page_size=1000, max_attempts=2)


@pytest.mark.parametrize("dataset", DATASETS, ids=[item.level for item in DATASETS])
def test_each_dataset_answers_with_its_registered_columns_and_parses(dataset) -> None:
    """Covers: EXT-037 — columns, intents and periods are as registered."""
    view, _result = observe_external_call(
        f"cdc_injury_deaths:{dataset.dataset_id}:view",
        lambda: fetch_view(dataset, config=CONFIG),
        logger=LOGGER,
    )
    columns = {
        item["fieldName"]
        for item in view_document(view.raw_bytes, view.endpoint)["columns"]
    }
    assert {dataset.count_column, "rate", "intent", "period", "data_as_of"} <= columns
    assert ("rate_m" in columns) is dataset.has_model_flag
    page, _result = observe_external_call(
        f"cdc_injury_deaths:{dataset.dataset_id}:page",
        lambda: fetch_page(dataset, 0, config=CONFIG),
        logger=LOGGER,
    )
    parsed = parse_rows(dataset, page_rows(page.raw_bytes, page.endpoint))
    assert not parsed.rejected, parsed.quarantined
    assert parsed.figures


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            CdcInjuryFetchError("/resource/x.json", code="retry_exhausted", status=503),
            "upstream-unavailable",
        ),
        (httpx.ConnectTimeout("timed out"), "upstream-unavailable"),
        (
            CdcInjuryFetchError(
                "/resource/x.json", code="non_retryable_http", status=410
            ),
            "contract-regression",
        ),
        (
            CdcInjuryPayloadError("/resource/x.json", code="expected_json_list"),
            "contract-regression",
        ),
    ],
)
def test_outages_classify_apart_from_contract_changes(
    error: BaseException, expected: str
) -> None:
    """Covers: EXT-037 — an outage is not reported as a contract regression."""
    assert classify_external_failure(error) == expected
