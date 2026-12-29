"""The snapshot manifest: the export's only ledger, and its freshness record.

A snapshot is a manifest, and `current.json` names the current one. Paths in
it are relative to the export root, so the folder can be moved whole.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from data_ingestion_toolbox.analytics_export.target import DirectoryTarget

MANIFEST_VERSION = 2
CURRENT_POINTER = "current.json"
MANIFEST_DIRECTORY = "manifests"


@dataclass
class PartitionFile:
    """One partition's file in a snapshot."""

    keys: dict[str, Any]
    path: str
    fingerprint: str
    rows: int
    bytes: int
    #: Of the file's bytes, so a copy can be checked in any language.
    sha256: str


@dataclass
class DatasetState:
    """What a snapshot holds for one dataset, and how fresh it is."""

    source: str
    dataset: str
    relation: str
    kind: str
    sharing: str
    registry_version: str
    columns: list[list[str]]
    #: The columns the folders are named for. They are in the files too.
    partition_by: list[str]
    source_watermark: str | None
    gold_published_at: str | None
    exported_at: str
    changed_in_snapshot: str
    newest_period: str | None
    reviewed_by: str | None = None
    #: False while only some partitions have been exported (a pilot). An
    #: incomplete dataset is always read again, never skipped.
    complete: bool = True
    files: list[PartitionFile] = field(default_factory=list)

    @property
    def key(self) -> str:
        return f"{self.source}.{self.dataset}"

    @property
    def rows(self) -> int:
        return sum(item.rows for item in self.files)

    @property
    def bytes(self) -> int:
        return sum(item.bytes for item in self.files)


@dataclass
class Manifest:
    snapshot_id: str
    created_at: str
    datasets: dict[str, DatasetState] = field(default_factory=dict)
    manifest_version: int = MANIFEST_VERSION

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=1, sort_keys=True, default=str)

    @classmethod
    def from_json(cls, text: str) -> Manifest:
        document = json.loads(text)
        if document.get("manifest_version") != MANIFEST_VERSION:
            raise ValueError(
                f"manifest version {document.get('manifest_version')!r} is not "
                f"{MANIFEST_VERSION}; this code cannot read it"
            )
        datasets = {}
        for key, raw in document["datasets"].items():
            files = [PartitionFile(**item) for item in raw.pop("files")]
            datasets[key] = DatasetState(**raw, files=files)
        return cls(
            snapshot_id=document["snapshot_id"],
            created_at=document["created_at"],
            datasets=datasets,
        )


def read_current_manifest(target: DirectoryTarget | Path) -> Manifest | None:
    """The current snapshot, or `None` before the first export."""
    if not isinstance(target, DirectoryTarget):
        target = DirectoryTarget(target)
    pointer = target.read_text(CURRENT_POINTER)
    if pointer is None:
        return None
    name = json.loads(pointer)["manifest"]
    text = target.read_text(name)
    if text is None:
        raise FileNotFoundError(f"{CURRENT_POINTER} names {name}, which is missing")
    return Manifest.from_json(text)


def publish_manifest(target: DirectoryTarget, manifest: Manifest) -> str:
    """Write the snapshot's manifest, then switch the pointer in one rename.

    The pointer is replaced last. An export that stops before this line
    leaves the previous snapshot current and complete.
    """
    relative = f"{MANIFEST_DIRECTORY}/{manifest.snapshot_id}.json"
    target.write_text(relative, manifest.to_json())
    target.write_text(
        CURRENT_POINTER,
        json.dumps({"manifest": relative, "snapshot_id": manifest.snapshot_id}),
    )
    return relative


def manifest_digest(manifest: Manifest) -> str:
    """A digest of a manifest's content. Within one run every dataset
    rewrites the same manifest file, so its name alone does not say which
    datasets a catalog was built from; this does."""
    return hashlib.sha256(manifest.to_json().encode("utf-8")).hexdigest()
