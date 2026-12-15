"""Capture-first orchestration for the religion census study files.

A release is one run: every registered file (each ARDA study's Stata file and
codebook, and ASARB's two 2020 workbooks), one request at a time with a pause
between, each committed before anything parses it. A release whose files all
repeat the published release's bytes under the same parser contract is
recorded ``unchanged`` and replays nothing (CHURN RULE).
"""

from __future__ import annotations

import time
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

from .client import fetch_file
from .config import SOURCE_CODE, ReligionCensusConfig
from . import registry
from .registry import PARSER_CONTRACT_VERSION

PersistCapture = Callable[[Callable[[], Any], ResponseCapture], CaptureReceipt]


def _query(factory: Callable[[], Any], sql: str, parameters: tuple = ()) -> list[tuple]:
    connection = factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, parameters)
            return list(cursor.fetchall())
    finally:
        connection.close()


def _execute(factory: Callable[[], Any], sql: str, parameters: tuple) -> None:
    connection = factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, parameters)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


#: Whether every file of a captured release repeats the published release's
#: bytes for the same file under the same parser contract.
_REPEATS_PUBLISHED_SQL = """
    WITH published AS (
        SELECT release_id FROM control.religion_census_release
        WHERE status = 'published' ORDER BY published_at DESC LIMIT 1
    )
    SELECT EXISTS (SELECT 1 FROM published)
       AND NOT EXISTS (
           SELECT 1
           FROM control.religion_census_file AS file
           JOIN raw_capture.response_capture AS capture
             ON capture.capture_id = file.capture_id
           LEFT JOIN control.religion_census_file AS before
             ON before.release_id = (SELECT release_id FROM published)
            AND before.file_key = file.file_key
            AND before.payload_checksum = file.payload_checksum
           LEFT JOIN raw_capture.response_capture AS before_capture
             ON before_capture.capture_id = before.capture_id
           WHERE file.release_id = %s
             AND (before.release_id IS NULL
                  OR before_capture.payload_schema_version
                     IS DISTINCT FROM capture.payload_schema_version)
       )
       AND (SELECT COUNT(*) FROM control.religion_census_file WHERE release_id = %s)
         = (SELECT COUNT(*) FROM control.religion_census_file
             WHERE release_id = (SELECT release_id FROM published))
"""


def pending_release(factory: Callable[[], Any]) -> UUID | None:
    """A captured release not yet published, which a run replays before reading."""
    rows = _query(
        factory,
        """
        SELECT release_id::TEXT FROM control.religion_census_release
        WHERE status IN ('captured', 'silver_ready')
        ORDER BY created_at DESC LIMIT 1
        """,
    )
    return UUID(rows[0][0]) if rows else None


def capture_release(
    factory: Callable[[], Any],
    *,
    config: ReligionCensusConfig | None = None,
    client: Any | None = None,
    control: CaptureControl | None = None,
    persist_capture: PersistCapture = persist_response_capture,
    sleep: Callable[[float], None] = time.sleep,
) -> UUID | None:
    """Capture one release; return it when it is ready to replay."""
    runtime = config or ReligionCensusConfig()
    pending = pending_release(factory)
    if pending is not None:
        return pending
    capture_control = control or CaptureControl(factory, source_code=SOURCE_CODE)
    release_id = uuid4()
    run_id = capture_control.start_run(watermark={"release_id": str(release_id)})
    try:
        _execute(
            factory,
            """
            INSERT INTO control.religion_census_release (release_id, run_id, status)
            VALUES (%s, %s, 'capturing')
            """,
            (str(release_id), str(run_id)),
        )
        first = True
        # Read at call time, so a test can register its own studies.
        for study in registry.STUDIES:
            for registered in study.files:
                if not first:
                    sleep(runtime.min_spacing_seconds)
                first = False
                parameters: dict[str, object] = {"file_key": registered.file_key}
                request = capture_control.start_request(
                    run_id=run_id,
                    endpoint=registered.url,
                    parameters=parameters,
                    max_attempts=runtime.max_attempts,
                )
                try:
                    response = fetch_file(
                        registered,
                        config=runtime,
                        client=client,
                        sleep=sleep,
                        on_retry=lambda error, request=request: (
                            capture_control.record_request_retry(
                                request.request_id, error=error
                            )
                        ),
                    )
                    receipt = persist_capture(
                        factory,
                        ResponseCapture(
                            capture_id=uuid4(),
                            request_id=request.request_id,
                            run_id=run_id,
                            source_code=SOURCE_CODE,
                            endpoint=registered.url,
                            request_parameters=parameters,
                            retrieved_at=datetime.now(UTC),
                            http_status=response.http_status,
                            response_headers=dict(response.response_headers),
                            media_type=response.media_type,
                            payload=response.raw_bytes,
                            payload_schema_version=PARSER_CONTRACT_VERSION,
                            source_revision=response.response_headers.get(
                                "last-modified"
                            ),
                        ),
                    )
                except BaseException as exc:
                    capture_control.finish_request(
                        request.request_id, status="failed", error=exc
                    )
                    raise
                capture_control.finish_request(request.request_id, status="captured")
                _execute(
                    factory,
                    """
                    INSERT INTO control.religion_census_file (
                        release_id, file_key, study_key, capture_id, payload_checksum
                    ) VALUES (%s, %s, %s, %s, %s)
                    """,
                    (
                        str(release_id),
                        registered.file_key,
                        study.study_key,
                        str(receipt.capture_id),
                        receipt.payload_checksum,
                    ),
                )
        (repeats,) = _query(
            factory, _REPEATS_PUBLISHED_SQL, (str(release_id), str(release_id))
        )[0]
        _execute(
            factory,
            """
            UPDATE control.religion_census_release
               SET status = %s, updated_at = NOW()
             WHERE release_id = %s
            """,
            ("unchanged" if repeats else "captured", str(release_id)),
        )
    except BaseException as exc:
        try:
            _execute(
                factory,
                """
                UPDATE control.religion_census_release
                   SET status = 'failed', updated_at = NOW()
                 WHERE release_id = %s AND status = 'capturing'
                """,
                (str(release_id),),
            )
        finally:
            capture_control.finish_run(run_id, status="failed", error=exc)
        raise
    capture_control.finish_run(run_id, status="success")
    return None if repeats else release_id
