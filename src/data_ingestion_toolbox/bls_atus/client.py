"""Transport for the ATUS series on api.bls.gov.

One keyed POST per request. A client error fails without retrying (a refusal
is never worked around); ``429`` and server errors retry with backoff. When
BLS answers that the key's daily allowance is spent, the request stops at
once with ``BlsAtusQuotaError`` and is not retried that day.

Error text names the request and status only. BLS echoes the key inside some
of its messages, so no message text of BLS's reaches an error, and an answer
that holds the key is refused before it can be kept.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from data_ingestion_toolbox.capture import allowlisted_response_headers

from .config import BlsAtusConfig
from .registry import SeriesRequest


class BlsAtusFetchError(RuntimeError):
    """A sanitized transport failure: the request and status only."""

    def __init__(self, endpoint: str, *, code: str, status: int | None = None) -> None:
        self.endpoint = endpoint
        self.code = code
        self.status = status
        status_text = f"; HTTP {status}" if status is not None else ""
        super().__init__(f"ATUS request failed ({code}{status_text}) at {endpoint}")


class BlsAtusPayloadError(BlsAtusFetchError):
    """A successful response that is not the answer asked for."""


class BlsAtusQuotaError(BlsAtusFetchError):
    """BLS has refused the key for the rest of the day."""


@dataclass(frozen=True)
class AtusResponse:
    endpoint: str
    raw_bytes: bytes
    response_headers: Mapping[str, str]
    http_status: int


def _body(item: SeriesRequest, key: str) -> dict[str, Any]:
    return {
        "seriesid": list(item.series_ids),
        "startyear": str(item.window_start),
        "endyear": str(item.window_end),
        "catalog": True,
        "registrationkey": key,
    }


def _check_answer(item: SeriesRequest, raw_bytes: bytes, key: str) -> None:
    try:
        document = json.loads(raw_bytes)
    except ValueError as exc:
        raise BlsAtusPayloadError(item.key, code="not_json") from exc
    if not isinstance(document, dict):
        raise BlsAtusPayloadError(item.key, code="not_an_answer")
    status = document.get("status")
    messages = " ".join(map(str, document.get("message") or [])).lower()
    # First: BLS's quota message echoes the key, and is never kept anyway.
    if status == "REQUEST_NOT_PROCESSED" or "threshold" in messages:
        raise BlsAtusQuotaError(item.key, code="daily_threshold")
    if key and key.encode() in raw_bytes:
        raise BlsAtusPayloadError(item.key, code="answer_holds_the_key")
    if status != "REQUEST_SUCCEEDED":
        raise BlsAtusPayloadError(item.key, code="request_not_succeeded")
    series = (document.get("Results") or {}).get("series")
    if not isinstance(series, list):
        raise BlsAtusPayloadError(item.key, code="no_series")
    asked = set(item.series_ids)
    if any(entry.get("seriesID") not in asked for entry in series):
        raise BlsAtusPayloadError(item.key, code="series_not_asked_for")


def fetch_request(
    item: SeriesRequest,
    *,
    config: BlsAtusConfig | None = None,
    client: Any | None = None,
    on_retry: Callable[[BaseException], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> AtusResponse:
    """Post one registered request."""
    config = config or BlsAtusConfig()
    key = config.api_key.strip()
    if not key:
        raise BlsAtusFetchError(item.key, code="missing_bls_api_key")
    own_client = client is None
    active = client or httpx.Client(timeout=config.timeout_seconds)
    final_status: int | None = None
    final_error: BaseException | None = None
    try:
        for attempt in range(1, config.max_attempts + 1):
            try:
                response = active.post(
                    item.url,
                    json=_body(item, key),
                    headers={"User-Agent": config.user_agent},
                )
            except httpx.HTTPError as exc:
                final_error = BlsAtusFetchError(item.key, code=type(exc).__name__)
            else:
                final_status = response.status_code
                raw_bytes = response.content
                headers = allowlisted_response_headers(dict(response.headers))
                response.close()
                if response.status_code < 400:
                    _check_answer(item, raw_bytes, key)
                    return AtusResponse(
                        item.url, raw_bytes, headers, response.status_code
                    )
                if response.status_code != 429 and response.status_code < 500:
                    raise BlsAtusFetchError(
                        item.key, code="non_retryable_http", status=response.status_code
                    )
                final_error = BlsAtusFetchError(
                    item.key, code="retryable_http", status=response.status_code
                )
            if attempt < config.max_attempts:
                if on_retry is not None and final_error is not None:
                    on_retry(final_error)
                sleep(min(config.min_spacing_seconds * 2 ** (attempt - 1) + 1.0, 120.0))
        raise BlsAtusFetchError(
            item.key, code="retry_exhausted", status=final_status
        ) from final_error
    finally:
        if own_client:
            active.close()
