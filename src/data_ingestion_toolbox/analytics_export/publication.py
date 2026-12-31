"""Publish the glossary's committed state before notifying the export DAG."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import closing
from datetime import datetime, timezone
from typing import Any

from data_ingestion_toolbox.analytics_export.reader import read_catalog_states
from data_ingestion_toolbox.analytics_export.scheduled import configured_root
from data_ingestion_toolbox.analytics_export.status import write_published
from data_ingestion_toolbox.analytics_export.target import DirectoryTarget

PUBLICATION_URI = "warehouse://gold-glossary/published.json"


def publish_after_harvest(
    processed: int,
    connection_factory: Callable[[], Any],
    environment: Mapping[str, str],
    variable_reader: Callable[[str], str] | None = None,
) -> bool:
    """True only after a complete write. Use the harvest's existing login."""
    if not processed:
        return False
    root = configured_root(environment, variable_reader)
    if root is None:
        return False
    with closing(connection_factory()) as connection:
        read_at = datetime.now(timezone.utc)
        states = read_catalog_states(connection)
    write_published(DirectoryTarget(root), states, read_at)
    return True
