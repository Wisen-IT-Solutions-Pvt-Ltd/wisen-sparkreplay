"""Test helpers: build offline runs and Parquet snapshots without Spark."""

from __future__ import annotations

import io
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from wisen_sparkreplay.manifest import build_manifest
from wisen_sparkreplay.models import (
    Node,
    NodeKind,
    Replayability,
    ReplayCapability,
    RunInfo,
    RunStatus,
    SnapshotFile,
    SnapshotInfo,
    SnapshotKind,
    SnapshotManifest,
    SnapshotStatus,
)
from wisen_sparkreplay.utils.hashing import combine_hashes, sha256_bytes
from wisen_sparkreplay.utils.jsonutil import canonical_bytes
from wisen_sparkreplay.utils.timeutil import now_iso

ARROW_TO_SPARK = {
    pa.int64(): "long",
    pa.int32(): "integer",
    pa.string(): "string",
    pa.float64(): "double",
    pa.bool_(): "boolean",
}


def spark_schema_json(table: pa.Table) -> str:
    import json

    fields = [
        {"name": f.name, "type": ARROW_TO_SPARK.get(f.type, "string"), "nullable": True, "metadata": {}}
        for f in table.schema
    ]
    return json.dumps({"type": "struct", "fields": fields})


def write_snapshot(
    repo: Any,
    run_id: str,
    node_id: str,
    name: str,
    table: pa.Table,
    *,
    kind: SnapshotKind = SnapshotKind.FULL,
    snapshot_id: str | None = None,
    files: int = 1,
) -> SnapshotInfo:
    sid = snapshot_id or f"snap_{run_id[-4:]}_{name}"
    location = f"snapshots/{sid}"
    entries = []
    hashes = []
    chunk = max(1, -(-table.num_rows // files)) if table.num_rows else 1
    for i in range(files):
        part = table.slice(i * chunk, chunk) if table.num_rows else table
        buf = io.BytesIO()
        pq.write_table(part, buf)
        data = buf.getvalue()
        rel = f"data/part-{i:05d}.parquet"
        repo.backend.write_bytes(f"{location}/{rel}", data)
        h = sha256_bytes(data)
        hashes.append(h)
        entries.append(SnapshotFile(path=rel, size=len(data), sha256=h, rows=part.num_rows))
    schema_json = spark_schema_json(table)
    manifest = SnapshotManifest(
        snapshot_id=sid,
        run_id=run_id,
        node_id=node_id,
        name=name,
        kind=kind,
        format="parquet",
        schema_json=schema_json,
        files=entries,
        row_count=table.num_rows,
        content_hash=combine_hashes(hashes),
        created_at=now_iso(),
    )
    mb = canonical_bytes(manifest.model_dump(mode="json"))
    mh = repo.objects.put_bytes(mb)
    repo.backend.write_bytes(f"{location}/_MANIFEST.json", mb)
    info = SnapshotInfo(
        snapshot_id=sid,
        run_id=run_id,
        node_id=node_id,
        name=name,
        kind=kind,
        status=SnapshotStatus.COMPLETE,
        capability=ReplayCapability.EXACT if kind == SnapshotKind.FULL else ReplayCapability.NONE,
        format="parquet",
        location=location,
        data_ref=sid,
        row_count=table.num_rows,
        row_count_source="parquet_footer",
        bytes=sum(e.size for e in entries),
        file_count=len(entries),
        schema_json=schema_json,
        content_hash=combine_hashes(hashes),
        created_at=now_iso(),
        completed_at=now_iso(),
        manifest_hash=mh,
    )
    repo.store.put_snapshot(info)
    return info


def make_run(
    repo: Any,
    run_id: str,
    *,
    pipeline: str = "etl",
    status: RunStatus = RunStatus.COMPLETED,
    created_at: str | None = None,
    tables: dict[str, pa.Table] | None = None,
) -> RunInfo:
    """A finished run with a source node and one transformation node per table (snapshotted)."""
    info = RunInfo(run_id=run_id, pipeline=pipeline, status=RunStatus.CREATED, created_at=created_at or now_iso())
    repo.store.insert_run(info)
    repo.store.transition(run_id, RunStatus.RECORDING)
    src = Node(
        run_id=run_id,
        node_id="n00001",
        name="source",
        kind=NodeKind.SOURCE,
        op="input",
        structural_key="k-src",
        created_at=now_iso(),
        replay=Replayability(replayable=False, reasons=["test"]),
    )
    repo.store.put_node(src)
    for i, (name, table) in enumerate((tables or {}).items(), start=2):
        nid = f"n{i:05d}"
        node = Node(
            run_id=run_id,
            node_id=nid,
            name=name,
            kind=NodeKind.TRANSFORMATION,
            op="filter",
            parents=["n00001"],
            params={"args": ["x > 0"], "kwargs": {}},
            structural_key=f"k-{name}",
            created_at=now_iso(),
            schema_json=spark_schema_json(table),
            replay=Replayability(replayable=True),
        )
        repo.store.put_node(node)
        write_snapshot(repo, run_id, nid, name, table)
    mh = repo.objects.put_json(build_manifest(repo, run_id))
    target = status if status != RunStatus.ARCHIVED else RunStatus.COMPLETED
    repo.store.transition(run_id, target, manifest_hash=mh, ended_at=now_iso())
    return repo.store.get_run(run_id)
