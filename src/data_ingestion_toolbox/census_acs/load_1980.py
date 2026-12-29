"""Capture and replay the 1980 census's vehicles available (county-household-vehicles).

For each state, the Bureau's STF 3A zip is captured byte for byte, then
`stf1980.revision_values` replays its state and county records into
`silver_census.observation_revision` as year 1980, dataset `dec1980stf3`.

A 1980 county the shared geography reference (`silver_ref.dim_geo_entity`)
does not carry (one dissolved, merged or renumbered since, such as Alaska's
1980 census divisions) is not replayed: the ACS transform refuses a county
it cannot name, and a county is never matched by name. Such counties are
listed in the run's result and in the log, so the gap is stated, not
hidden. The transform and serving that follow are the ACS adapter's own,
as for 1990.
"""

from __future__ import annotations

import logging
import time
import zipfile
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from uuid import UUID, uuid4

from data_ingestion_toolbox.census_acs.load_1990 import CapturedFile
from data_ingestion_toolbox.census_acs.load_1990 import (
    resume_key_for_run as _resume_key_for_run,
)
from data_ingestion_toolbox.census_acs.silver_census.replay import (
    insert_revision_rows,
)
from data_ingestion_toolbox.census_acs.stf1980 import (
    DATASET_1980,
    STATES_1980,
    YEAR_1980,
    geo_id,
    member_text,
    parse_state_file,
    revision_values,
    state_zip_url,
)

logger = logging.getLogger(__name__)

SOURCE_CODE = "CENSUS_ACS"
PARSER_VERSION = "census-stf1980-v1"

#: `capture(url, parameters) -> CapturedFile`: download one file and store it
#: in raw capture before anything parses it.
Capture = Callable[[str, dict[str, object]], CapturedFile]
#: `insert(capture_id, rows) -> count`: write revision rows.
Insert = Callable[[UUID, list[dict[str, object]]], int]


def load_state(
    postal: str, *, capture: Capture, insert: Insert, known_geo_ids: set[str]
) -> dict[str, object]:
    """Capture and replay one state's 1980 STF 3A file."""
    postal = postal.lower()
    if postal not in STATES_1980:
        raise ValueError(f"{postal!r} is not a state the 1980 load reads")
    captured = capture(
        state_zip_url(postal), {"dataset": DATASET_1980, "state": postal}
    )
    geographies = parse_state_file(member_text(captured.payload, postal), postal)
    served = [g for g in geographies if geo_id(g) in known_geo_ids]
    unnamed = sorted(geo_id(g) for g in geographies if geo_id(g) not in known_geo_ids)
    rows = revision_values(served)
    return {
        "counties": sum(1 for g in served if g.geo_level == "county"),
        "rows": insert(captured.capture_id, rows),
        "suppressed": sum(1 for g in served if g.suppressed),
        "not_in_reference": unnamed,
    }


def states() -> list[str]:
    return sorted(STATES_1980)


# ------------------------------------------------------------ the warehouse


def warehouse_capture(connection_factory: Callable, run_id: UUID) -> Capture:
    """A `Capture` that downloads with retries and persists to raw capture."""
    import io

    import httpx

    from data_ingestion_toolbox.capture import (
        CaptureControl,
        ResponseCapture,
        persist_response_capture,
    )

    control = CaptureControl(connection_factory, source_code=SOURCE_CODE)
    client = httpx.Client(
        follow_redirects=True,
        timeout=300,
        headers={"User-Agent": "population-etl-toolbox (census 1980 archive load)"},
    )

    def capture(url: str, parameters: dict[str, object]) -> CapturedFile:
        request = control.start_request(
            run_id=run_id, endpoint=url, parameters=parameters, max_attempts=4
        )
        try:
            response = None
            for attempt in range(1, 5):
                try:
                    response = client.get(url)
                    response.raise_for_status()
                    # A rejection page under HTTP 200 is not the file: never
                    # store it as one.
                    if not zipfile.is_zipfile(io.BytesIO(response.content)):
                        raise httpx.HTTPError(
                            f"{url} answered {response.headers.get('content-type')!r}, "
                            "not a zip"
                        )
                    break
                except httpx.HTTPError as exc:
                    if attempt == 4:
                        raise
                    control.record_request_retry(request.request_id, error=exc)
                    time.sleep(15 * attempt)
            assert response is not None
            capture_id = uuid4()
            persist_response_capture(
                connection_factory,
                ResponseCapture(
                    capture_id=capture_id,
                    request_id=request.request_id,
                    run_id=run_id,
                    source_code=SOURCE_CODE,
                    endpoint=url,
                    request_parameters=parameters,
                    retrieved_at=datetime.now(timezone.utc),
                    http_status=response.status_code,
                    response_headers=response.headers,
                    media_type="application/zip",
                    payload=response.content,
                    payload_schema_version=PARSER_VERSION,
                    source_revision="1980",
                ),
            )
        except BaseException as exc:
            control.finish_request(request.request_id, status="failed", error=exc)
            raise
        control.finish_request(request.request_id, status="captured")
        return CapturedFile(capture_id, response.content)

    return capture


def reference_geo_ids(connection_factory: Callable) -> set[str]:
    """The state and county ids the shared geography reference carries."""
    database = connection_factory()
    try:
        with database.cursor() as cursor:
            cursor.execute(
                """
                SELECT DISTINCT geo_id FROM silver_ref.dim_geo_entity
                WHERE geo_id ~ '^state:[0-9]{2}(\\|county:[0-9]{3})?$'
                """
            )
            return {row[0] for row in cursor.fetchall()}
    finally:
        database.close()


def loaded_states(connection_factory: Callable) -> set[str]:
    """States whose 1980 file already has replayed revision rows."""
    database = connection_factory()
    try:
        with database.cursor() as cursor:
            cursor.execute(
                """
                SELECT DISTINCT capture.request_parameters->>'state'
                FROM raw_capture.response_capture AS capture
                WHERE capture.source_code = %s
                  AND capture.request_parameters->>'dataset' = %s
                  AND EXISTS (
                      SELECT 1 FROM silver_census.observation_revision AS r
                      WHERE r.capture_id = capture.capture_id
                  )
                """,
                (SOURCE_CODE, DATASET_1980),
            )
            return {row[0] for row in cursor.fetchall()}
    finally:
        database.close()


def load(
    connection_factory: Callable, only_states: Iterable[str] | None = None
) -> dict[str, dict[str, object]]:
    """Capture and replay the 1980 files into the revision table, one run."""
    from data_ingestion_toolbox.capture import CaptureControl

    control = CaptureControl(connection_factory, source_code=SOURCE_CODE)
    run_id = control.start_run(watermark={"dataset": DATASET_1980, "year": YEAR_1980})
    capture = warehouse_capture(connection_factory, run_id)
    known = reference_geo_ids(connection_factory)

    def insert(capture_id: UUID, rows: list[dict[str, object]]) -> int:
        return insert_revision_rows(connection_factory, capture_id, rows)

    results: dict[str, dict[str, object]] = {}
    try:
        done = loaded_states(connection_factory)
        for postal in only_states or states():
            if postal in done:
                results[postal] = {"skipped": 1}
                continue
            results[postal] = load_state(
                postal, capture=capture, insert=insert, known_geo_ids=known
            )
            if results[postal]["not_in_reference"]:
                logger.warning(
                    "[CENSUS_1980] %s: not in the geography reference, left out: %s",
                    postal,
                    ", ".join(results[postal]["not_in_reference"]),
                )
            time.sleep(1)
    except BaseException as exc:
        control.finish_run(run_id, status="failed", error=exc)
        raise
    control.finish_run(run_id, status="success")
    return results


def main(argv: list[str] | None = None) -> int:
    """Load the 1980 vehicles available end to end inside the Airflow image.

        docker exec docker-airflow-scheduler-1 \\
            python -m data_ingestion_toolbox.census_acs.load_1980 [--states vt,nh]

    Captures and replays the files, then transforms year 1980, builds its
    gold table and variable rows and serves it with the ACS adapter's own
    steps. Apply migration 044 first.
    """
    import argparse
    import json

    from data_ingestion_toolbox.census_acs.gold_census.transform import (
        refresh_acs_elements,
    )
    from data_ingestion_toolbox.census_acs.silver_census.transform import (
        _get_hook,
        transform_census_to_silver,
    )
    from data_ingestion_toolbox.utility.gold_schema import (
        refresh_serving_layer_in_year_chunks,
    )
    from data_ingestion_toolbox.utility.serving_reserve import ACS_CHUNK_CONFIG

    parser = argparse.ArgumentParser(description="Load the 1980 vehicles available.")
    parser.add_argument("--states", help="comma-separated postal codes; all by default")
    parser.add_argument("--skip-serving", action="store_true")
    parser.add_argument(
        "--resume-key",
        help="the resume key an interrupted run printed, to skip its finished slices",
    )
    args = parser.parse_args(argv)

    hook = _get_hook()
    only = [s.strip().lower() for s in args.states.split(",")] if args.states else None
    results = load(hook.get_conn, only_states=only)
    print(json.dumps(results, indent=2))
    # A resume key of its own per invocation: one fixed key would find
    # every slice recorded finished by an earlier load (2026-10-30 for
    # 1990) and transform nothing new (2026-12-21, the vehicle tables).
    # `--resume-key` reuses an interrupted invocation's key.
    resume_key = args.resume_key or _resume_key_for_run("load_1980")
    print(json.dumps({"resume_key": resume_key}))
    transformed = transform_census_to_silver(resume_key=resume_key, years=[1980])
    print(json.dumps({"transformed": transformed}))
    elements = refresh_acs_elements(hook=hook, years=[1980])
    print(json.dumps({"elements": elements}))
    if not args.skip_serving:
        served = refresh_serving_layer_in_year_chunks(
            hook=hook, config=ACS_CHUNK_CONFIG
        )
        print(json.dumps({"served": served}, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
