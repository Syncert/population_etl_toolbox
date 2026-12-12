"""Transport for the registered religion census study files.

Any client error fails without retrying (a refusal is never worked around);
``429`` and server errors retry with backoff. Error text names the URL and
status only. A response is kept only when its bytes are the registered kind
of file: a Stata dataset, an ARDA codebook, or an Excel workbook.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from data_ingestion_toolbox.capture import allowlisted_response_headers

from .config import ReligionCensusConfig
from .registry import RegisteredFile

MEDIA_TYPES = {
    "dta": "application/x-stata-dta",
    "codebook": "text/plain",
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
}


class ReligionCensusFetchError(RuntimeError):
    """A sanitized transport failure: the URL and status only."""

    def __init__(self, endpoint: str, *, code: str, status: int | None = None) -> None:
        self.endpoint = endpoint
        self.code = code
        self.status = status
        status_text = f"; HTTP {status}" if status is not None else ""
        super().__init__(
            f"religion census request failed ({code}{status_text}) at {endpoint}"
        )


class ReligionCensusPayloadError(ReligionCensusFetchError):
    """A successful response whose bytes are not the registered kind of file."""


@dataclass(frozen=True)
class FileResponse:
    endpoint: str
    raw_bytes: bytes
    response_headers: Mapping[str, str]
    http_status: int
    media_type: str


def check_payload(registered: RegisteredFile, raw_bytes: bytes) -> None:
    """Raise ReligionCensusPayloadError unless the bytes are the registered kind."""
    if registered.kind == "dta":
        if len(raw_bytes) < 109 or raw_bytes[0] not in (114, 115):
            raise ReligionCensusPayloadError(registered.url, code="not_a_stata_file")
    elif registered.kind == "codebook":
        if not raw_bytes.lstrip(b"\xef\xbb\xbf").startswith(b"Data File:"):
            raise ReligionCensusPayloadError(registered.url, code="not_a_codebook")
    elif registered.kind == "xlsx":
        if not raw_bytes.startswith(b"PK\x03\x04"):
            raise ReligionCensusPayloadError(registered.url, code="not_a_workbook")
    else:
        raise ReligionCensusPayloadError(registered.url, code="unknown_file_kind")


def fetch_file(
    registered: RegisteredFile,
    *,
    config: ReligionCensusConfig | None = None,
    client: Any | None = None,
    on_retry: Callable[[BaseException], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> FileResponse:
    """Fetch one registered file and check it is the registered kind."""
    config = config or ReligionCensusConfig()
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
                    registered.url, headers={"User-Agent": config.user_agent}
                )
            except httpx.HTTPError as exc:
                final_error = ReligionCensusFetchError(
                    registered.url, code=type(exc).__name__
                )
            else:
                final_status = response.status_code
                raw_bytes = response.content
                headers = allowlisted_response_headers(dict(response.headers))
                response.close()
                if response.status_code < 400:
                    check_payload(registered, raw_bytes)
                    return FileResponse(
                        registered.url,
                        raw_bytes,
                        headers,
                        response.status_code,
                        MEDIA_TYPES[registered.kind],
                    )
                if response.status_code != 429 and response.status_code < 500:
                    raise ReligionCensusFetchError(
                        registered.url,
                        code="non_retryable_http",
                        status=response.status_code,
                    )
                final_error = ReligionCensusFetchError(
                    registered.url, code="retryable_http", status=response.status_code
                )
            if attempt < config.max_attempts:
                if on_retry is not None and final_error is not None:
                    on_retry(final_error)
                sleep(min(config.min_spacing_seconds * 2 ** (attempt - 1) + 1.0, 120.0))
        raise ReligionCensusFetchError(
            registered.url, code="retry_exhausted", status=final_status
        ) from final_error
    finally:
        if own_client:
            active.close()
