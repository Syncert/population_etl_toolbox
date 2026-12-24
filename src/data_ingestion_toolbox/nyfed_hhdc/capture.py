"""Capture-first orchestration for the registered household debt workbooks.

One ingestion run per read: one request and one committed capture. The bytes
are committed before anything parses them, and the control row records the
capture before replay counts it. A read whose bytes repeat the file's last
published capture is recorded ``unchanged`` and replays nothing
(``utility.unchanged``), so the monthly read of a state workbook the New York
Fed has not replaced stores no second copy of its rows. A quarter's report
that is not posted yet answers 404: the request is recorded ``empty``, no
capture or control row is written, and ``None`` is returned.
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

from .client import NotPublished, fetch_file
from .config import SOURCE_CODE, NyfedHhdcConfig
from .registry import HhdcFile

#: The file's newest published capture.
LATEST_PUBLISHED_SQL = """
    SELECT response.payload_checksum, response.payload_schema_version, file.published_at,
           response.capture_id
    FROM control.nyfed_hhdc_file AS file
    JOIN raw_capture.response_capture AS response ON response.capture_id = file.capture_id
    WHERE file.file_scope = %s AND file.release_label = %s AND file.status = 'published'
    ORDER BY file.published_at DESC
    LIMIT 1
"""

#: The rows that name the geographies a replay would resolve (utility.unchanged).
REVISION_TABLE = "silver_nyfed_hhdc.figure_place"


def capture_file(
    connection_factory: Callable[[], Any],
    item: HhdcFile,
    *,
    config: NyfedHhdcConfig | None = None,
    client: Any | None = None,
    control: CaptureControl | None = None,
    persist_capture: Callable[
        [Callable[[], Any], ResponseCapture], CaptureReceipt
    ] = persist_response_capture,
) -> tuple[UUID, UUID] | None:
    """Capture one registered file; return (run_id, capture_id), or None if not posted."""
    runtime = config or NyfedHhdcConfig()
    capture_control = control or CaptureControl(
        connection_factory, source_code=SOURCE_CODE
    )
    parameters = {"file_scope": item.file_scope, "release_label": item.release_label}
    run_id = capture_control.start_run(watermark=dict(parameters))
    endpoint = item.url
    request = capture_control.start_request(
        run_id=run_id,
        endpoint=endpoint,
        parameters=dict(parameters),
        max_attempts=runtime.max_attempts,
    )
    try:
        try:
            response = fetch_file(
                item,
                config=runtime,
                client=client,
                on_retry=lambda error: capture_control.record_request_retry(
                    request.request_id, error=error
                ),
            )
        except NotPublished:
            capture_control.finish_request(request.request_id, status="empty")
            capture_control.finish_run(run_id, status="success")
            return None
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
                (item.file_scope, item.release_label),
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
                    INSERT INTO control.nyfed_hhdc_file (
                        run_id, file_scope, release_label, capture_id, status
                    ) VALUES (%s, %s, %s, %s, %s)
                    """,
                    (
                        str(run_id),
                        item.file_scope,
                        item.release_label,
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
