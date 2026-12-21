"""Capture-first vehicle registrations pipeline (vehicle-fleet-tables).

Two public publishers of registered vehicles by type. A run reads WisDOT's
vehicle-information pages, every DMV Report 28 calendar year they link
(registered vehicles by county and city/village/town, by WisDOT vehicle
type) and FHWA's Highway Statistics table MV-1 workbook for every year from
2015 (state registrations of automobiles, buses, trucks and motorcycles),
one second apart, each committed before anything parses it. Documents whose
bytes repeat their newest published capture are not parsed again, and a
release whose every document repeats is ``unchanged`` and writes nothing
(CHURN RULE).

Monthly on the 5th at 15:00 UTC: WisDOT posts the calendar-year report in
January and FHWA posts MV-1 once a year. With catchup off, unpausing the DAG
starts one run at once; that run is the first full read (about 15 requests).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

from data_ingestion_toolbox.vehicle_registrations.capture import capture_release
from data_ingestion_toolbox.vehicle_registrations.config import (
    VehicleRegistrationsConfig,
)
from data_ingestion_toolbox.vehicle_registrations.schema import (
    ensure_vehicle_registrations_schema,
)
from data_ingestion_toolbox.vehicle_registrations.silver_vehicle_registrations.load import (
    publish_release,
    replay_release,
)
from data_ingestion_toolbox.silver_ref.geography_guard import (
    require_shared_geography_loaded,
)

DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}


def _get_postgres_hook():
    conn_id = VehicleRegistrationsConfig().postgres_conn_id.strip()
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=conn_id)


def _ensure_schema() -> None:
    ensure_vehicle_registrations_schema(_get_postgres_hook())


def _require_shared_geography() -> None:
    with _get_postgres_hook().get_conn() as connection:
        counts = require_shared_geography_loaded(connection)
    logging.getLogger("airflow.task").info(
        "shared geography reference is loaded: %s",
        ", ".join(f"{grain}={count}" for grain, count in sorted(counts.items())),
    )


def _ingest(**_context: Any) -> dict[str, Any]:
    log = logging.getLogger("airflow.task")
    connection_factory = _get_postgres_hook().get_conn
    unreachable: list[int] = []
    release_id = capture_release(
        connection_factory,
        config=VehicleRegistrationsConfig(),
        unreachable_mv1_years=unreachable,
    )
    if release_id is None:
        log.info(
            "every registration document repeats the published release: nothing to write"
        )
        result = {"release_id": None, "changed": 0, "published": 0}
    else:
        changed = replay_release(connection_factory, release_id=release_id)
        published = publish_release(connection_factory, release_id=release_id)
        log.info(
            "release %s: %d figure(s) new or changed, published=%d",
            release_id,
            changed,
            published,
        )
        result = {
            "release_id": str(release_id),
            "changed": changed,
            "published": published,
        }
    if unreachable:
        # What could be read is published; the run still fails so the
        # unreachable workbooks are seen, and the next run asks again.
        raise RuntimeError(
            "FHWA MV-1 workbooks could not be reached for "
            + ", ".join(str(year) for year in sorted(unreachable))
            + "; everything else was published "
            + f"({result})"
        )
    return result


with DAG(
    dag_id="vehicle_registrations_ingest",
    description="Capture, replay and publish WisDOT Report 28 and FHWA MV-1 vehicle registrations",
    default_args=DEFAULT_ARGS,
    schedule="0 15 5 * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["wisdot", "fhwa", "vehicle-registrations", "capture-first"],
) as dag:
    ensure_schema = PythonOperator(
        task_id="ensure_vehicle_registrations_schema",
        python_callable=_ensure_schema,
    )
    require_shared_geography = PythonOperator(
        task_id="require_shared_geography",
        python_callable=_require_shared_geography,
    )
    ingest = PythonOperator(
        task_id="ingest_vehicle_registrations",
        python_callable=_ingest,
    )
    ensure_schema >> require_shared_geography >> ingest
