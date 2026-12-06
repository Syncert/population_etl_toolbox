"""The snapshot manifest: the export's only ledger, and its freshness record.

A snapshot is a manifest, and `current.json` names the current one. Paths in
it are relative to the export root, so the folder can be moved whole.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

MANIFEST_VERSION = 1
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
    source_watermark: str | None
    gold_published_at: str | None
    exported_at: str
    changed_in_snapshot: str
    newest_period: str | None
    reviewed_by: str | None = None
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


def read_current_manifest(root: Path) -> Manifest | None:
    """The current snapshot, or `None` before the first export."""
    pointer = root / CURRENT_POINTER
    if not pointer.exists():
        return None
    name = json.loads(pointer.read_text(encoding="utf-8"))["manifest"]
    return Manifest.from_json((root / name).read_text(encoding="utf-8"))


def publish_manifest(root: Path, manifest: Manifest) -> Path:
    """Write the snapshot's manifest, then switch the pointer in one rename.

    The pointer is replaced last. An export that stops before this line
    leaves the previous snapshot current and complete.
    """
    directory = root / MANIFEST_DIRECTORY
    directory.mkdir(parents=True, exist_ok=True)
    relative = f"{MANIFEST_DIRECTORY}/{manifest.snapshot_id}.json"
    _write_atomically(root / relative, manifest.to_json())
    _write_atomically(
        root / CURRENT_POINTER,
        json.dumps({"manifest": relative, "snapshot_id": manifest.snapshot_id}),
    )
    return root / relative


def _write_atomically(path: Path, text: str) -> None:
    temporary = path.with_name(path.name + ".writing")
    with open(temporary, "w", encoding="utf-8") as handle:
        handle.write(text)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
