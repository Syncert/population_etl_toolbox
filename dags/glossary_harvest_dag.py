"""Independent event-driven glossary harvest and reconciliation DAGs."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.datasets import Dataset
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from data_ingestion_toolbox.analytics_export.publication import (
    PUBLICATION_URI,
    publish_after_harvest,
)
from data_ingestion_toolbox.glossary.harvest import (
    harvest_all_publishers,
    process_pending_events,
    reconciliation_arguments,
)

POSTGRES_CONN_ID = "public_data"


def _connection_factory():
    return PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()


@dag(
    dag_id="glossary_harvest",
    schedule="*/10 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["glossary", "publisher-events"],
)
def glossary_harvest():
    @task
    def harvest_pending_events() -> int:
        return process_pending_events(_connection_factory)

    @task(outlets=[Dataset(PUBLICATION_URI)])
    def publish_export_states(processed: int) -> None:
        # A retry repeats only the read and atomic write. Airflow emits
        # the outlet on success, never on a skip or a failed write.
        if not publish_after_harvest(
            processed,
            _connection_factory,
            os.environ,
            lambda name: Variable.get(name, default_var=""),
        ):
            raise AirflowSkipException("No harvested events or no export root")

    publish_export_states(harvest_pending_events())


@dag(
    dag_id="glossary_reconciliation",
    schedule="0 3 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 1,
        "retry_delay": timedelta(minutes=15),
    },
    tags=["glossary", "reconciliation"],
)
def glossary_reconciliation():
    @task
    def reconcile_all_publishers(**context) -> dict[str, int | str]:
        """Reconcile every publisher, or repair one on an operator request.

        Two optional ``dag_run.conf`` keys, both unset on every scheduled run:

        - ``force``: re-harvest even where the publisher has published nothing
          newer and says exactly what it said last time. Needed after a change
          to what a publisher *says* rather than to its facts -- a metric
          identity, units, grains -- since no fact watermark moves for those.
        - ``schemas``: a list of publisher schemas (for example
          ``["gold_bls"]``) to limit the run to, so a repair does not rewrite
          every source's catalog.
        """
        conf = getattr(context.get("dag_run"), "conf", None)
        return harvest_all_publishers(
            _connection_factory, **reconciliation_arguments(conf)
        )

    @task
    def refresh_shared_geography() -> None:
        """Refresh the glossary-owned geography projection independently."""
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        hook.run("CALL gold_glossary.refresh_dim_geo_latest()")

    @task
    def refresh_place_search() -> None:
        """Rebuild the place-search projection from the refreshed geography.

        It reads the geography projection this run just refreshed, so it runs
        after it rather than beside it (api-place-search).
        """
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        hook.run("CALL gold_glossary.refresh_geo_search()")

    @task
    def refresh_tile_boundaries() -> None:
        """Bring the place and metro boundaries by vintage in line with the reference.

        Incremental: only a boundary whose checksum or attributes changed is
        rewritten, so a run with nothing new reads no geometry
        (tiles-places-and-metros). It reads the reference, not the projection
        just refreshed, and runs beside the place search after it.
        """
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        hook.run("CALL gold_glossary.refresh_tile_boundaries()")

    geography = refresh_shared_geography()
    reconcile_all_publishers() >> geography
    geography >> [refresh_place_search(), refresh_tile_boundaries()]


glossary_harvest_dag = glossary_harvest()
glossary_reconciliation_dag = glossary_reconciliation()
