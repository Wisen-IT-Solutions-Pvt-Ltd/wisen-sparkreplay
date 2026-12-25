"""Dataset versioning.

Every complete ``full`` (or ``external_version``) snapshot registers a new version of a
logical dataset, named after the snapshot unless ``dataset=`` was given. A dataset version
records its snapshot, parent version, schema and content fingerprints and run; external table
versions are references whose availability depends on the external system's retention.

Identity is kept apart on purpose: the *dataset name* (logical pipeline output), the
*physical location* (snapshot files), the *content identity* (file hashes / fingerprint) and
the *external table version* are separate fields and are never conflated.
"""

from __future__ import annotations

import builtins
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .exceptions import NotFoundError, StaleReferenceError
from .models import SnapshotInfo, SnapshotStatus

if TYPE_CHECKING:
    from .repository import Repository
    from .snapshots.engine import SnapshotEngine


def register_version(
    repo: Repository, dataset: str, snap: SnapshotInfo, *, pipeline: str, description: str | None = None
) -> str:
    data: dict[str, Any] = {
        "pipeline": pipeline,
        "run_id": snap.run_id,
        "node_id": snap.node_id,
        "snapshot_name": snap.name,
        "kind": snap.kind.value,
        "schema_fingerprint": snap.schema_fingerprint,
        "content_hash": snap.content_hash,
        "row_count": snap.row_count,
        "external_ref": snap.external_ref,
        "description": description,
        "tags": [],
    }
    return repo.store.add_dataset_version(dataset, snap.snapshot_id, data)


@dataclass
class DatasetVersion:
    dataset: str
    version: str
    seq: int
    snapshot_id: str | None
    parent_version: str | None
    created_at: str
    data: dict[str, Any]
    _repo: Any = None
    _engine: Any = None

    @property
    def snapshot(self) -> SnapshotInfo:
        if not self.snapshot_id:
            raise NotFoundError(f"{self.dataset}@{self.version} has no snapshot")
        return self._repo.store.get_snapshot(self.snapshot_id)  # type: ignore[no-any-return]

    def check_available(self) -> SnapshotInfo:
        snap = self.snapshot
        if snap.status != SnapshotStatus.COMPLETE:
            raise StaleReferenceError(
                f"{self.dataset}@{self.version} points to snapshot {snap.snapshot_id}, which is {snap.status.value}"
            )
        return snap

    def load(self, spark: Any) -> Any:
        snap = self.check_available()
        if snap.external_ref:
            ref = snap.external_ref
            reader = spark.read.format(ref.get("format", "delta"))
            for key in ("versionAsOf", "timestampAsOf", "snapshot-id"):
                if key in ref:
                    reader = reader.option(key, ref[key])
            return reader.load(ref["path"]) if ref.get("path") else reader.table(ref["table"])
        return self._engine.load(snap, spark)

    def describe(self) -> dict[str, Any]:
        return {
            "dataset": self.dataset,
            "version": self.version,
            "snapshot_id": self.snapshot_id,
            "parent_version": self.parent_version,
            "created_at": self.created_at,
            **self.data,
        }


class Dataset:
    def __init__(self, repo: Repository, engine: SnapshotEngine, name: str) -> None:
        self.repo = repo
        self.engine = engine
        self.name = name

    def versions(self) -> builtins.list[DatasetVersion]:
        return [
            DatasetVersion(
                r["dataset"],
                r["version"],
                r["seq"],
                r["snapshot_id"],
                r["parent_version"],
                r["created_at"],
                r["data"],
                self.repo,
                self.engine,
            )
            for r in self.repo.store.list_dataset_versions(self.name)
        ]

    def version(self, ref: str = "latest") -> DatasetVersion:
        versions = self.versions()
        if not versions:
            raise NotFoundError(f"dataset {self.name!r} has no versions")
        if ref == "latest":
            return versions[-1]
        for v in versions:
            if v.version == ref or ref in v.data.get("tags", []) or v.data.get("run_id") == ref:
                return v
        raise NotFoundError(f"dataset {self.name!r} has no version {ref!r}")

    def latest(self) -> DatasetVersion:
        return self.version("latest")

    def schema_history(self) -> builtins.list[dict[str, Any]]:
        out = []
        prev = None
        for v in self.versions():
            fp = v.data.get("schema_fingerprint")
            out.append(
                {
                    "version": v.version,
                    "run_id": v.data.get("run_id"),
                    "schema_fingerprint": fp,
                    "changed": prev is not None and fp != prev,
                }
            )
            prev = fp
        return out

    def tag(self, version: str, tag: str) -> None:
        v = self.version(version)
        tags = list(v.data.get("tags", []))
        if tag not in tags:
            tags.append(tag)
        v.data["tags"] = tags
        self.repo.store.update_dataset_version(self.name, v.version, v.data)

    def stale_versions(self) -> builtins.list[DatasetVersion]:
        out = []
        for v in self.versions():
            try:
                v.check_available()
            except (StaleReferenceError, NotFoundError):
                out.append(v)
        return out


class DatasetRegistry:
    def __init__(self, repo: Repository, engine: SnapshotEngine) -> None:
        self.repo = repo
        self.engine = engine

    def get(self, name: str) -> Dataset:
        if name not in self.repo.store.list_datasets():
            raise NotFoundError(f"dataset {name!r} not found (datasets are created by full snapshots)")
        return Dataset(self.repo, self.engine, name)

    def list(self) -> builtins.list[str]:
        return self.repo.store.list_datasets()
