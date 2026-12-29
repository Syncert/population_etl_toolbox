"""Capture-first orchestration for one read of one CDC injury death dataset.

One ingestion run per dataset read. The view document is captured first; when
its ``rowsUpdatedAt`` and the parser contract equal the last published read,
and that read left no place unmapped, the read is recorded ``unchanged`` and
no page is asked for. Otherwise every page is fetched in row-id order, each a
committed capture before anything parses it, and the view document is read
again at the end: a dataset CDC changed while it was being read is refused
(``changed_during_read``) rather than stitched from two versions.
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

from .client import (
    CdcInjuryResponse,
    fetch_page,
    fetch_view,
    page_parameters,
    view_document,
)
from .config import SOURCE_CODE, CdcInjuryDeathsConfig
from .registry import Dataset

#: The dataset's newest published read, and whether it left a place unmapped.
LATEST_PUBLISHED_SQL = """
    SELECT snapshot.rows_updated_at, snapshot.parser_contract,
           EXISTS (
               SELECT 1 FROM silver_cdc_injury_deaths.figure_place AS place
                WHERE place.run_id = snapshot.run_id
                  AND place.geography_status = 'unmapped'
           ) AS left_unmapped
    FROM control.cdc_injury_deaths_snapshot AS snapshot
    WHERE snapshot.dataset_level = %s AND snapshot.status = 'published'
    ORDER BY snapshot.published_at DESC
    LIMIT 1
"""

CHANGED_DURING_READ = "changed_during_read"
TOO_MANY_PAGES = "too_many_pages"


class CdcInjuryCaptureError(RuntimeError):
    """A read that cannot be completed as registered."""


def _execute(
    connection_factory: Callable[[], Any], statement: str, parameters: tuple
) -> list[tuple]:
    connection = connection_factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(statement, parameters)
            rows = cursor.fetchall() if cursor.description else []
        connection.commit()
        return rows
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def _capture_one(
    connection_factory: Callable[[], Any],
    control: CaptureControl,
    run_id: UUID,
    dataset: Dataset,
    fetch: Callable[[Callable[[BaseException], None]], CdcInjuryResponse],
    *,
    endpoint: str,
    parameters: dict[str, object],
    max_attempts: int,
    persist_capture: Callable[[Callable[[], Any], ResponseCapture], CaptureReceipt],
) -> tuple[CdcInjuryResponse, CaptureReceipt]:
    recorded = {key: str(value) for key, value in parameters.items()}
    request = control.start_request(
        run_id=run_id,
        endpoint=endpoint,
        parameters=recorded,
        max_attempts=max_attempts,
    )
    try:
        response = fetch(
            lambda error: control.record_request_retry(request.request_id, error=error)
        )
        receipt = persist_capture(
            connection_factory,
            ResponseCapture(
                capture_id=uuid4(),
                request_id=request.request_id,
                run_id=run_id,
                source_code=SOURCE_CODE,
                endpoint=endpoint,
                request_parameters=recorded,
                retrieved_at=datetime.now(UTC),
                http_status=response.http_status,
                response_headers=dict(response.response_headers),
                media_type="application/json",
                payload=response.raw_bytes,
                payload_schema_version=dataset.parser_contract,
                source_revision=dataset.dataset_id,
            ),
        )
    except BaseException as exc:
        control.finish_request(request.request_id, status="failed", error=exc)
        raise
    control.finish_request(request.request_id, status="captured")
    return response, receipt


def capture_dataset(
    connection_factory: Callable[[], Any],
    dataset: Dataset,
    *,
    config: CdcInjuryDeathsConfig | None = None,
    client: Any | None = None,
    control: CaptureControl | None = None,
    persist_capture: Callable[
        [Callable[[], Any], ResponseCapture], CaptureReceipt
    ] = persist_response_capture,
    pause: Callable[[float], None] | None = None,
) -> UUID:
    """Read one dataset whole; return the run id."""
    runtime = config or CdcInjuryDeathsConfig()
    capture_control = control or CaptureControl(
        connection_factory, source_code=SOURCE_CODE
    )
    wait = pause or (lambda _seconds: None)
    run_id = capture_control.start_run(
        watermark={"dataset": dataset.dataset_id, "level": dataset.level}
    )
    try:
        view, view_receipt = _capture_one(
            connection_factory,
            capture_control,
            run_id,
            dataset,
            lambda on_retry: fetch_view(
                dataset, config=runtime, client=client, on_retry=on_retry
            ),
            endpoint=dataset.view_path,
            parameters={},
            max_attempts=runtime.max_attempts,
            persist_capture=persist_capture,
        )
        updated_at = int(view_document(view.raw_bytes, view.endpoint)["rowsUpdatedAt"])
        previous = _execute(connection_factory, LATEST_PUBLISHED_SQL, (dataset.level,))
        unchanged = bool(previous) and (
            int(previous[0][0]) == updated_at
            and previous[0][1] == dataset.parser_contract
            and not previous[0][2]
        )
        _execute(
            connection_factory,
            """
            INSERT INTO control.cdc_injury_deaths_snapshot (
                run_id, dataset_level, dataset_id, view_capture_id,
                rows_updated_at, status, parser_contract
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                str(run_id),
                dataset.level,
                dataset.dataset_id,
                str(view_receipt.capture_id),
                updated_at,
                "unchanged" if unchanged else "capturing",
                dataset.parser_contract,
            ),
        )
        if unchanged:
            capture_control.finish_run(run_id, status="success")
            return run_id
        rows_read = 0
        page_number = 0
        while True:
            if page_number >= runtime.max_pages:
                raise CdcInjuryCaptureError(
                    f"{dataset.dataset_id} needs more than {runtime.max_pages} pages"
                )
            wait(runtime.min_spacing_seconds)
            offset = page_number * runtime.page_size
            page, receipt = _capture_one(
                connection_factory,
                capture_control,
                run_id,
                dataset,
                lambda on_retry, offset=offset: fetch_page(
                    dataset, offset, config=runtime, client=client, on_retry=on_retry
                ),
                endpoint=dataset.resource_path,
                parameters=page_parameters(offset=offset, limit=runtime.page_size),
                max_attempts=runtime.max_attempts,
                persist_capture=persist_capture,
            )
            count = int(page.row_count or 0)
            _execute(
                connection_factory,
                """
                INSERT INTO control.cdc_injury_deaths_page (
                    run_id, page_number, capture_id, row_count
                ) VALUES (%s, %s, %s, %s)
                """,
                (str(run_id), page_number, str(receipt.capture_id), count),
            )
            rows_read += count
            page_number += 1
            if count < runtime.page_size:
                break
        wait(runtime.min_spacing_seconds)
        after, _after_receipt = _capture_one(
            connection_factory,
            capture_control,
            run_id,
            dataset,
            lambda on_retry: fetch_view(
                dataset, config=runtime, client=client, on_retry=on_retry
            ),
            endpoint=dataset.view_path,
            # The second read of the view: named apart from the first.
            parameters={"after_pages": page_number},
            max_attempts=runtime.max_attempts,
            persist_capture=persist_capture,
        )
        changed = (
            int(view_document(after.raw_bytes, after.endpoint)["rowsUpdatedAt"])
            != updated_at
        )
        connection = connection_factory()
        try:
            with connection.cursor() as cursor:
                if changed:
                    cursor.execute(
                        """
                        INSERT INTO silver_cdc_injury_deaths.quarantine (
                            run_id, error_code, error_summary
                        ) VALUES (%s, %s, %s)
                        ON CONFLICT (run_id, error_code) DO NOTHING
                        """,
                        (
                            str(run_id),
                            CHANGED_DURING_READ,
                            f"{dataset.dataset_id} was updated while its pages were read",
                        ),
                    )
                cursor.execute(
                    """
                    UPDATE control.cdc_injury_deaths_snapshot
                       SET status = %s, page_count = %s, row_count = %s,
                           updated_at = NOW()
                     WHERE run_id = %s
                    """,
                    (
                        "quarantined" if changed else "captured",
                        page_number,
                        rows_read,
                        str(run_id),
                    ),
                )
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()
        capture_control.finish_run(run_id, status="success")
        return run_id
    except BaseException as exc:
        capture_control.finish_run(run_id, status="failed", error=exc)
        raise
