"""Observe shutdown readiness without running the export or writing to either database."""

import sys
from unittest.mock import MagicMock

import pytest

from scripts import analytics_export as cli
from data_ingestion_toolbox.analytics_export import readiness

pytestmark = pytest.mark.unit


def _observe(monkeypatch, tmp_path, events, runs, statuses, timeout):
    clock = [0]
    queries = []
    connections = []

    def connect(**settings):
        db = MagicMock()
        connections.append(db)
        cursor = db.cursor.return_value.__enter__.return_value

        def answer(sql):
            queries.append(sql)
            assert sql.strip().startswith("SELECT")
            if settings["user"] == "dictionary":
                assert "control.publisher_ready_event" in sql
                assert "'pending'" in sql and "'processing'" in sql
                # A failed refresh is a publication the list does not hold.
                assert "'failed'" in sql
                return (events.pop(0),)
            assert settings["user"] == "scheduler"
            assert "dag_run" in sql and "'queued'" in sql and "'running'" in sql
            assert "'analytics_export'" in sql and "'analytics_export_full'" in sql
            # Between the refresh and the list being written, only the
            # dictionary's own run says that work is still on its way.
            assert "'glossary_harvest'" in sql
            return (runs.pop(0),)

        cursor.execute.side_effect = lambda sql: setattr(
            cursor.fetchone, "return_value", answer(sql)
        )
        return db

    monkeypatch.setenv("PUBLIC_DATA_DB_USER", "dictionary")
    monkeypatch.setenv("AIRFLOW_METADATA_DB_USER", "scheduler")
    monkeypatch.setattr(cli.psycopg2, "connect", connect)
    monkeypatch.setattr(readiness, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        readiness, "sleep", lambda dt: clock.__setitem__(0, clock[0] + dt)
    )
    monkeypatch.setattr(
        readiness,
        "status_report",
        lambda root: {"overall": {"status": statuses.pop(0)}},
    )
    monkeypatch.setattr(
        cli, "build_reader", lambda *a, **kw: pytest.fail("export started")
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "analytics_export",
            "--root",
            str(tmp_path),
            "--wait-current",
            "--timeout",
            str(timeout),
        ],
    )
    result = cli.main()
    for db in connections:
        db.set_session.assert_called_once_with(readonly=True, autocommit=True)
        db.close.assert_called_once()
    assert not list(tmp_path.iterdir())
    return result, clock[0], queries


def test_wait_while_an_export_runs_then_accept_long_run_lag(monkeypatch, tmp_path):
    """Covers: ETL-141, DAG-026. All three checks must agree on one poll."""
    result, elapsed, queries = _observe(
        monkeypatch,
        tmp_path,
        [False, False],
        [True, False],
        ["current", "current_except_long_run"],
        20,
    )
    assert result == 0 and 0 < elapsed < 20
    assert len(queries) == 4


@pytest.mark.parametrize(
    "event,run,status,reason",
    [
        (True, False, "current", "publisher"),
        (False, True, "current", "export DAG"),
        (False, False, "behind", "behind"),
        (True, True, "behind", "publisher"),
    ],
)
def test_timeout_identifies_each_blocker(
    monkeypatch, tmp_path, capsys, event, run, status, reason
):
    """Covers: ETL-141, DAG-026. A pending event alone prevents shutdown."""
    result, elapsed, queries = _observe(
        monkeypatch, tmp_path, [event] * 2, [run] * 2, [status] * 2, 2
    )
    assert result != 0 and elapsed == 2 and len(queries) == 4
    output = capsys.readouterr().out
    assert reason in output and "Timed out" in output
    if event and run:
        assert "export DAG" in output and "behind" in output


def test_failed_probe_cannot_report_ready_or_disclose_connection_details(
    monkeypatch, tmp_path, capsys
):
    """Covers: ETL-141, DAG-026. A failed probe fails closed even on an otherwise current copy."""
    monkeypatch.setenv("PUBLIC_DATA_DB_USER", "dictionary")
    monkeypatch.setenv("AIRFLOW_METADATA_DB_USER", "scheduler")

    def unavailable(**_):
        raise cli.psycopg2.OperationalError("private connection data")

    monkeypatch.setattr(cli.psycopg2, "connect", unavailable)
    monkeypatch.setattr(
        readiness, "status_report", lambda root: {"overall": {"status": "current"}}
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "analytics_export",
            "--root",
            str(tmp_path),
            "--wait-current",
            "--timeout",
            "0",
        ],
    )
    assert cli.main() == 1
    output = capsys.readouterr().out
    assert "publisher" in output and "export DAG" in output
    assert "private" not in output


def test_a_timeout_names_the_failed_events_and_where_to_look(
    monkeypatch, tmp_path, capsys
):
    """Covers: DAG-026. A failed refresh holds the check; the message says
    which source failed, with its stored error, and points to the guide."""

    def busy(environment, prefix, query):
        if prefix == "PUBLIC_DATA":
            return True, "BLS (publisher not found for BLS)"
        return False, ""

    monkeypatch.setattr(readiness, "_busy", busy)
    monkeypatch.setattr(
        readiness, "status_report", lambda root: {"overall": {"status": "current"}}
    )
    assert readiness.wait_current(tmp_path, {}, 0) == 1
    output = capsys.readouterr().out
    assert "failed: BLS (publisher not found for BLS)" in output
    assert "ANALYTICS_EXPORT_OPERATIONS.md" in output
    assert "'failed'" in readiness._EVENTS and "last_error" in readiness._EVENTS
