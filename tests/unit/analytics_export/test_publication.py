"""The dictionary advertises a committed harvest only after a complete write."""

import json
from datetime import datetime

import pytest

from data_ingestion_toolbox.analytics_export import AnalyticsExportError
from data_ingestion_toolbox.analytics_export.publication import publish_after_harvest
from data_ingestion_toolbox.analytics_export.target import DirectoryTarget
from tests.unit.analytics_export.test_export_faults_20261228 import (
    _Connection,
    GLOSSARY_COPY,
)

pytestmark = pytest.mark.unit


def test_empty_harvest_or_unconfigured_root_never_signals(tmp_path):
    """Covers: DAG-025. No dictionary read, publication or root creation."""

    def refuse(*_):
        pytest.fail("unexpected database or variable read")

    assert not publish_after_harvest(
        0, refuse, {"ANALYTICS_EXPORT_ROOT": str(tmp_path)}, refuse
    )
    assert not publish_after_harvest(1, refuse, {}, lambda name: "")
    with pytest.raises(AnalyticsExportError, match="ANALYTICS_HOST_DIR"):
        publish_after_harvest(
            1, refuse, {"ANALYTICS_EXPORT_ROOT": str(tmp_path / "missing")}
        )
    assert list(tmp_path.iterdir()) == []


def test_signal_follows_the_single_query_and_atomic_write(tmp_path, monkeypatch):
    """Covers: DAG-025, ETL-141. On write failure keep the old list and fail loudly."""
    log = []

    def publish():
        return publish_after_harvest(
            2, lambda: _Connection(log), {}, lambda name: str(tmp_path)
        )

    path = tmp_path / "published.json"
    path.write_text("old")
    with monkeypatch.context() as patch:

        def fail(*_):
            raise OSError("disk full")

        patch.setattr(DirectoryTarget, "write_text", fail)
        with pytest.raises(OSError, match="disk full"):
            publish()
    assert path.read_text() == "old"
    assert publish()
    assert len(log) == 2 and all("dim_metric_catalog" in sql for sql in log)
    doc = json.loads(path.read_text())
    assert datetime.fromisoformat(doc["read_at"]).tzinfo is not None
    assert doc["publishers"] == {
        "gold_fbi": {
            "source_watermark": GLOSSARY_COPY[0],
            "publication_time": GLOSSARY_COPY[1].isoformat(),
        }
    }
