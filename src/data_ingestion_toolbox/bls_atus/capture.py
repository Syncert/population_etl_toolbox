"""Capture-first orchestration for the registered ATUS requests.

One ingestion run per request: one POST and one committed capture. The bytes
are committed before anything parses them, and the control row records the
capture, with the series it asked for, before replay counts it. A read whose
bytes repeat the request's last published capture is recorded ``unchanged``
and replays nothing (``utility.unchanged``), so a monthly run over estimates
BLS has not changed stores no second copy of them.

The capture records the window, batch and series digest of the request,
never the registration key.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from data_ingestion_toolbox.capture import (
    CaptureControl,
    CaptureReceipt,
    ResponseCapture,
    persist_response_capture,
)
from data_ingestion_toolbox.utility.unchanged import repeats_last_publication

from .client import fetch_request
from .config import SOURCE_CODE, BlsAtusConfig
from .registry import SeriesRequest

#: The request's newest published capture.
LATEST_PUBLISHED_SQL = """
    SELECT response.payload_checksum, response.payload_schema_version, request.published_at,
           response.capture_id
    FROM control.bls_atus_request AS request
    JOIN raw_capture.response_capture AS response ON response.capture_id = request.capture_id
    WHERE request.window_start = %s AND request.batch_no = %s
      AND request.series_digest = %s AND request.status = 'published'
    ORDER BY request.published_at DESC
    LIMIT 1
"""

#: The rows that name the geographies a replay would resolve (utility.unchanged).
REVISION_TABLE = "silver_bls_atus.fact_figure"


def capture_request(
    connection_factory: Callable[[], Any],
    item: SeriesRequest,
    *,
    config: BlsAtusConfig | None = None,
    client: Any | None = None,
    control: CaptureControl | None = None,
    persist_capture: Callable[
        [Callable[[], Any], ResponseCapture], CaptureReceipt
    ] = persist_response_capture,
) -> tuple[UUID, UUID]:
    """Capture one registered request; return (run_id, capture_id)."""
    runtime = config or BlsAtusConfig()
    capture_control = control or CaptureControl(
        connection_factory, source_code=SOURCE_CODE
    )
    parameters = item.parameters()
    run_id = capture_control.start_run(watermark=dict(parameters))
    endpoint = item.url
    request = capture_control.start_request(
        run_id=run_id,
        endpoint=endpoint,
        parameters=dict(parameters),
        max_attempts=runtime.max_attempts,
    )
    try:
        response = fetch_request(
            item,
            config=runtime,
            client=client,
            on_retry=lambda error: capture_control.record_request_retry(
                request.request_id, error=error
            ),
        )
        receipt = persist_capture(
            connection_factory,
            ResponseCapture(
                capture_id=uuid4(),
                request_id=request.request_id,
                run_id=run_id,
                source_code=SOURCE_CODE,
                endpoint=endpoint,
                request_parameters=dict(parameters),
                retrieved_at=datetime.now(UTC),
                http_status=response.http_status,
                response_headers=dict(response.response_headers),
                media_type=item.media_type,
                payload=response.raw_bytes,
                payload_schema_version=item.parser_contract,
                source_revision=item.key,
            ),
        )
        capture_control.finish_request(request.request_id, status="captured")
        status = (
            "unchanged"
            if repeats_last_publication(
                connection_factory,
                LATEST_PUBLISHED_SQL,
                (item.window_start, item.batch_no, item.series_digest),
                payload_checksum=receipt.payload_checksum,
                parser_contract=item.parser_contract,
                revision_table=REVISION_TABLE,
            )
            else "captured"
        )
        connection = connection_factory()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO control.bls_atus_request (
                        run_id, window_start, window_end, batch_no, series_digest,
                        series_ids, capture_id, status
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        str(run_id),
                        item.window_start,
                        item.window_end,
                        item.batch_no,
                        item.series_digest,
                        list(item.series_ids),
                        str(receipt.capture_id),
                        status,
                    ),
                )
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()
        capture_control.finish_run(run_id, status="success")
        return run_id, receipt.capture_id
    except BaseException as exc:
        capture_control.finish_request(request.request_id, status="failed", error=exc)
        capture_control.finish_run(run_id, status="failed", error=exc)
        raise
