"""Transport for the CDC injury death datasets on data.cdc.gov (Socrata).

Two request kinds, each a plain GET: a dataset's view document (its columns
and ``rowsUpdatedAt``), and one page of its rows from the SODA 2.1 resource
address, ordered by the system row id so pages neither overlap nor skip. A
client error fails without retrying (a refusal is never worked around);
``429`` and server errors retry with backoff. Error text names the path and
status only. A response is kept only when it is the expected JSON shape.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from data_ingestion_toolbox.capture import allowlisted_response_headers

from .config import CdcInjuryDeathsConfig
from .registry import Dataset


class CdcInjuryFetchError(RuntimeError):
    """A sanitized transport failure: the path and status only."""

    def __init__(self, endpoint: str, *, code: str, status: int | None = None) -> None:
        self.endpoint = endpoint
        self.code = code
        self.status = status
        status_text = f"; HTTP {status}" if status is not None else ""
        super().__init__(f"CDC request failed ({code}{status_text}) at {endpoint}")


class CdcInjuryPayloadError(CdcInjuryFetchError):
    """A successful response whose bytes are not the registered JSON shape."""


@dataclass(frozen=True)
class CdcInjuryResponse:
    endpoint: str
    parameters: Mapping[str, object]
    raw_bytes: bytes
    response_headers: Mapping[str, str]
    http_status: int
    #: Rows on a page; ``None`` for a view document.
    row_count: int | None


def page_parameters(*, offset: int, limit: int) -> dict[str, object]:
    """The registered parameters of one page: every column and the row id.

    ``:*`` is every system column, ``:id`` among them. data.cdc.gov answered
    ``:*, *`` for every page on 2026-12-24 and refused ``:id, *`` with HTTP
    400 on 2026-12-27.
    """
    return {"$select": ":*, *", "$order": ":id", "$limit": limit, "$offset": offset}


def page_rows(raw_bytes: bytes, endpoint: str) -> list[dict[str, Any]]:
    """The rows of a page; CdcInjuryPayloadError unless a JSON list of objects."""
    try:
        payload = json.loads(raw_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CdcInjuryPayloadError(endpoint, code="invalid_json") from exc
    if not isinstance(payload, list) or not all(
        isinstance(row, dict) for row in payload
    ):
        raise CdcInjuryPayloadError(endpoint, code="expected_json_list")
    return payload


def view_document(raw_bytes: bytes, endpoint: str) -> dict[str, Any]:
    """The view document; CdcInjuryPayloadError unless it names columns and an update."""
    try:
        payload = json.loads(raw_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CdcInjuryPayloadError(endpoint, code="invalid_json") from exc
    if (
        not isinstance(payload, dict)
        or "columns" not in payload
        or not isinstance(payload.get("rowsUpdatedAt"), int)
    ):
        raise CdcInjuryPayloadError(endpoint, code="expected_view_document")
    return payload


def _get(
    path: str,
    params: Mapping[str, object],
    *,
    config: CdcInjuryDeathsConfig,
    client: Any | None,
    check: Callable[[bytes, str], int | None],
    on_retry: Callable[[BaseException], None] | None,
    sleep: Callable[[float], None],
) -> CdcInjuryResponse:
    url = f"{config.base_url}{path}"
    own_client = client is None
    active = client or httpx.Client(timeout=config.timeout_seconds)
    final_status: int | None = None
    final_error: BaseException | None = None
    try:
        for attempt in range(1, config.max_attempts + 1):
            try:
                response = active.get(
                    url,
                    params=dict(params),
                    headers={
                        "User-Agent": config.user_agent,
                        "Accept": "application/json",
                    },
                )
            except httpx.HTTPError as exc:
                final_error = CdcInjuryFetchError(path, code=type(exc).__name__)
            else:
                final_status = response.status_code
                raw_bytes = response.content
                headers = allowlisted_response_headers(dict(response.headers))
                response.close()
                if response.status_code < 400:
                    rows = check(raw_bytes, path)
                    return CdcInjuryResponse(
                        path,
                        dict(params),
                        raw_bytes,
                        headers,
                        response.status_code,
                        rows,
                    )
                if response.status_code != 429 and response.status_code < 500:
                    raise CdcInjuryFetchError(
                        path, code="non_retryable_http", status=response.status_code
                    )
                final_error = CdcInjuryFetchError(
                    path, code="retryable_http", status=response.status_code
                )
            if attempt < config.max_attempts:
                if on_retry is not None and final_error is not None:
                    on_retry(final_error)
                sleep(min(config.min_spacing_seconds * 2 ** (attempt - 1) + 1.0, 120.0))
        raise CdcInjuryFetchError(
            path, code="retry_exhausted", status=final_status
        ) from final_error
    finally:
        if own_client:
            active.close()


def fetch_view(
    dataset: Dataset,
    *,
    config: CdcInjuryDeathsConfig | None = None,
    client: Any | None = None,
    on_retry: Callable[[BaseException], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> CdcInjuryResponse:
    """Fetch a dataset's view document (its columns and last row update)."""

    def check(raw: bytes, path: str) -> None:
        view_document(raw, path)
        return None

    return _get(
        dataset.view_path,
        {},
        config=config or CdcInjuryDeathsConfig(),
        client=client,
        check=check,
        on_retry=on_retry,
        sleep=sleep,
    )


def fetch_page(
    dataset: Dataset,
    offset: int,
    *,
    config: CdcInjuryDeathsConfig | None = None,
    client: Any | None = None,
    on_retry: Callable[[BaseException], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> CdcInjuryResponse:
    """Fetch one page of a dataset's rows, in row-id order."""
    runtime = config or CdcInjuryDeathsConfig()
    return _get(
        dataset.resource_path,
        page_parameters(offset=offset, limit=runtime.page_size),
        config=runtime,
        client=client,
        check=lambda raw, path: len(page_rows(raw, path)),
        on_retry=on_retry,
        sleep=sleep,
    )
