"""Transport for the MEPS Insurance Component state tables.

Any client error fails without retrying (a refusal is never worked around);
``429`` and server errors retry with backoff. Error text names the file and
status only. A workbook that is not one, or a page that does not name its
own table, is refused before it is kept.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from data_ingestion_toolbox.capture import allowlisted_response_headers

from .config import AhrqMepsIcConfig
from .registry import MepsFile, TablePage

ZIP_MAGIC = b"PK\x03\x04"


class AhrqMepsIcFetchError(RuntimeError):
    """A sanitized transport failure: the file and status only."""

    def __init__(self, endpoint: str, *, code: str, status: int | None = None) -> None:
        self.endpoint = endpoint
        self.code = code
        self.status = status
        status_text = f"; HTTP {status}" if status is not None else ""
        super().__init__(f"MEPS request failed ({code}{status_text}) at {endpoint}")


class AhrqMepsIcPayloadError(AhrqMepsIcFetchError):
    """A successful response whose bytes are not the file asked for."""


@dataclass(frozen=True)
class MepsResponse:
    endpoint: str
    raw_bytes: bytes
    response_headers: Mapping[str, str]
    http_status: int


def _is_the_file(item: MepsFile, raw_bytes: bytes) -> bool:
    if isinstance(item, TablePage):
        return f"Table {item.measure.table_number}".encode() in raw_bytes
    return raw_bytes.startswith(ZIP_MAGIC)


def fetch_file(
    item: MepsFile,
    *,
    config: AhrqMepsIcConfig | None = None,
    client: Any | None = None,
    on_retry: Callable[[BaseException], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> MepsResponse:
    """Fetch one registered file."""
    config = config or AhrqMepsIcConfig()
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
                final_error = AhrqMepsIcFetchError(item.path, code=type(exc).__name__)
            else:
                final_status = response.status_code
                raw_bytes = response.content
                headers = allowlisted_response_headers(dict(response.headers))
                response.close()
                if response.status_code < 400:
                    if not _is_the_file(item, raw_bytes):
                        raise AhrqMepsIcPayloadError(
                            item.path, code="not_the_file_asked_for"
                        )
                    return MepsResponse(
                        item.url, raw_bytes, headers, response.status_code
                    )
                if response.status_code != 429 and response.status_code < 500:
                    raise AhrqMepsIcFetchError(
                        item.path,
                        code="non_retryable_http",
                        status=response.status_code,
                    )
                final_error = AhrqMepsIcFetchError(
                    item.path, code="retryable_http", status=response.status_code
                )
            if attempt < config.max_attempts:
                if on_retry is not None and final_error is not None:
                    on_retry(final_error)
                sleep(min(config.min_spacing_seconds * 2 ** (attempt - 1) + 1.0, 120.0))
        raise AhrqMepsIcFetchError(
            item.path, code="retry_exhausted", status=final_status
        ) from final_error
    finally:
        if own_client:
            active.close()
