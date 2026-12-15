"""Capture-first religious congregations and membership pipeline, 1952-2020.

Reads every registered study file one second apart: ARDA's county and state
Stata files and codebooks for the 1952, 1971, 1980, 1990, 2000 and 2010
studies (served from OSF), and ASARB's two 2020 U.S. Religion Census
workbooks. Each file is committed before anything parses it; the release is
then replayed (a figure is written only when it is new or its published text
changed) and published. A release whose files repeat the published one is
``unchanged`` and writes nothing (CHURN RULE).

Operator-triggered: the studies come once a decade, so there is no schedule.
A study whose publisher has not given permission to repost is loaded to
silver and kept out of the gold views (see ``religion_census.registry``).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

from data_ingestion_toolbox.religion_census.capture import capture_release
from data_ingestion_toolbox.religion_census.config import ReligionCensusConfig
from data_ingestion_toolbox.religion_census.schema import ensure_religion_census_schema
from data_ingestion_toolbox.religion_census.silver_religion_census.load import (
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
    conn_id = ReligionCensusConfig().postgres_conn_id.strip()
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=conn_id)


def _require_shared_geography() -> None:
    with _get_postgres_hook().get_conn() as connection:
        counts = require_shared_geography_loaded(connection)
    logging.getLogger("airflow.task").info(
        "shared geography reference is loaded: %s",
        ", ".join(f"{grain}={count}" for grain, count in sorted(counts.items())),
    )


def _ensure_schema() -> None:
    ensure_religion_census_schema(_get_postgres_hook())


def _ingest(**_context: Any) -> dict[str, Any]:
    log = logging.getLogger("airflow.task")
    connection_factory = _get_postgres_hook().get_conn
    release_id = capture_release(connection_factory, config=ReligionCensusConfig())
    if release_id is None:
        log.info("every study file repeats the published release: nothing to write")
        return {"release_id": None, "changed": 0, "published": 0}
    changed = replay_release(connection_factory, release_id=release_id)
    published = publish_release(connection_factory, release_id=release_id)
    log.info(
        "release %s: %d figure(s) new or changed, published=%d",
        release_id,
        changed,
        published,
    )
    return {"release_id": str(release_id), "changed": changed, "published": published}


with DAG(
    dag_id="religion_census_ingest",
    description="Capture, replay and publish the religious congregations and membership studies, 1952-2020",
    default_args=DEFAULT_ARGS,
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["religion", "asarb", "arda", "capture-first"],
) as dag:
    ensure_schema = PythonOperator(
        task_id="ensure_religion_census_schema",
        python_callable=_ensure_schema,
    )
    require_shared_geography = PythonOperator(
        task_id="require_shared_geography",
        python_callable=_require_shared_geography,
    )
    ingest = PythonOperator(
        task_id="ingest_religion_census_studies",
        python_callable=_ingest,
    )
    ensure_schema >> require_shared_geography >> ingest
