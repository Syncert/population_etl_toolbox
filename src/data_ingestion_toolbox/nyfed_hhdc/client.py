"""Transport for the New York Fed household debt workbooks.

A ``404`` for a quarter's report means it is not posted yet and is reported
as ``NotPublished``; any other client error fails without retrying (a refusal
is never worked around); ``429`` and server errors retry with backoff. Error
text names the file and status only. A body that is not a workbook is
refused before it is kept.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from data_ingestion_toolbox.capture import allowlisted_response_headers

from .config import NyfedHhdcConfig
from .registry import HhdcFile, ReportWorkbook

ZIP_MAGIC = b"PK\x03\x04"


class NyfedHhdcFetchError(RuntimeError):
    """A sanitized transport failure: the file and status only."""

    def __init__(self, endpoint: str, *, code: str, status: int | None = None) -> None:
        self.endpoint = endpoint
        self.code = code
        self.status = status
        status_text = f"; HTTP {status}" if status is not None else ""
        super().__init__(
            f"household debt request failed ({code}{status_text}) at {endpoint}"
        )


class NyfedHhdcPayloadError(NyfedHhdcFetchError):
    """A successful response whose bytes are not a workbook."""


class NotPublished(NyfedHhdcFetchError):
    """The quarter's report answered 404: it is not posted (yet)."""


@dataclass(frozen=True)
class HhdcResponse:
    endpoint: str
    raw_bytes: bytes
    response_headers: Mapping[str, str]
    http_status: int


def fetch_file(
    item: HhdcFile,
    *,
    config: NyfedHhdcConfig | None = None,
    client: Any | None = None,
    on_retry: Callable[[BaseException], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> HhdcResponse:
    """Fetch one registered workbook."""
    config = config or NyfedHhdcConfig()
    own_client = client is None
    active = client or httpx.Client(
        timeout=config.timeout_seconds, follow_redirects=True
    )
    final_status: int | None = None
    final_error: BaseException | None = None
    try:
        for attempt in range(1, config.max_attempts + 1):
            try:
                response = active.get(
                    item.url, headers={"User-Agent": config.user_agent}
                )
            except httpx.HTTPError as exc:
                final_error = NyfedHhdcFetchError(item.key, code=type(exc).__name__)
            else:
                final_status = response.status_code
                raw_bytes = response.content
                headers = allowlisted_response_headers(dict(response.headers))
                response.close()
                if response.status_code < 400:
                    if not raw_bytes.startswith(ZIP_MAGIC):
                        raise NyfedHhdcPayloadError(item.key, code="not_a_workbook")
                    return HhdcResponse(
                        item.url, raw_bytes, headers, response.status_code
                    )
                if response.status_code == 404 and isinstance(item, ReportWorkbook):
                    raise NotPublished(item.key, code="not_published", status=404)
                if response.status_code != 429 and response.status_code < 500:
                    raise NyfedHhdcFetchError(
                        item.key, code="non_retryable_http", status=response.status_code
                    )
                final_error = NyfedHhdcFetchError(
                    item.key, code="retryable_http", status=response.status_code
                )
            if attempt < config.max_attempts:
                if on_retry is not None and final_error is not None:
                    on_retry(final_error)
                sleep(min(config.min_spacing_seconds * 2 ** (attempt - 1) + 1.0, 120.0))
        raise NyfedHhdcFetchError(
            item.key, code="retry_exhausted", status=final_status
        ) from final_error
    finally:
        if own_client:
            active.close()
