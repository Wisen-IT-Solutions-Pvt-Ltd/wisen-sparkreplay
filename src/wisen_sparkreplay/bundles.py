"""Portable execution bundles (``.sparkreplay`` zip files).

A bundle holds a run's manifest, events, environment manifest, plans, commits, validation
results and optionally its snapshot data, plus ``bundle.json`` with the SHA-256 of every
member. It never contains credentials (they are never recorded) or executable serialized
objects (none are recorded).

``replayable`` in ``bundle.json`` is true only when every input is captured in the bundle
and every step is replayable or covered by an included snapshot; a bundle exported without
snapshots is never marked replayable.

Imported bundles are untrusted input. Before anything is extracted: member names are checked
for traversal, absolute paths and links; member count, sizes and compression ratios are
bounded; every member's hash is verified against ``bundle.json``; manifests are validated
against the schema. Verification proves integrity relative to ``bundle.json``, not who
produced the bundle (there is no signature).
"""

from __future__ import annotations

import stat
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ._version import __version__
from .exceptions import PolicyViolationError, RepositoryError, UnsafeArchiveError
from .graph import ExecutionGraph
from .manifest import load_manifest
from .models import (
    BUNDLE_SCHEMA,
    MANIFEST_SCHEMA,
    ActionRecord,
    Event,
    Node,
    RunInfo,
    RunKind,
    RunStatus,
    SnapshotInfo,
    SnapshotKind,
    SnapshotStatus,
    SourceInfo,
    SourceReproducibility,
)
from .security.paths import safe_relpath
from .security.redaction import REDACTED, redact_sql_literals, redact_value
from .utils.hashing import sha256_bytes
from .utils.jsonutil import canonical_bytes, dumps, safe_loads
from .utils.timeutil import now_iso

if TYPE_CHECKING:
    from .repository import Repository
    from .snapshots.engine import SnapshotEngine

MAX_MEMBERS = 200_000
MAX_MEMBER_BYTES = 8 * 1024**3
MAX_TOTAL_BYTES = 64 * 1024**3
MAX_RATIO = 200.0


@dataclass
class BundleInfo:
    path: str
    data: dict[str, Any]
    ok: bool = True
    problems: list[str] = field(default_factory=list)

    @property
    def replayable(self) -> bool:
        return bool(self.data.get("replayable"))

    def as_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "ok": self.ok,
            "problems": self.problems,
            **{k: v for k, v in self.data.items() if k != "files"},
            "files": len(self.data.get("files", {})),
        }


def export_bundle(
    repo: Repository,
    snapshots: SnapshotEngine,
    run_id: str,
    path: str | Path,
    *,
    include_snapshots: bool = False,
    redact_sensitive: bool = True,
    sensitive_columns: set[str] | None = None,
    allow_sensitive_data: bool = False,
    overwrite: bool = False,
) -> BundleInfo:
    out = Path(path)
    if out.exists() and not overwrite:
        raise RepositoryError(f"{out} exists; pass overwrite=True")
    run = repo.store.get_run(run_id)
    manifest = load_manifest(repo, run)
    events = repo.objects.get_json(manifest["events"]["object"])
    env = repo.objects.get_json(run.environment_hash) if run.environment_hash else None
    notes = []
    if redact_sensitive:
        manifest = redact_value(manifest)
        events = redact_value(events)
        if env:
            env = redact_value(env)
            env["env_vars"] = dict.fromkeys(env.get("env_vars", {}), REDACTED)
            notes.append("environment variable values removed")
        for n in manifest.get("nodes", []):
            if n.get("op") == "sql" and n.get("params", {}).get("query"):
                n["params"]["query_redacted"] = redact_sql_literals(n["params"]["query"])
    members: dict[str, bytes] = {
        "run/manifest.json": canonical_bytes(manifest),
        "run/events.json": canonical_bytes(events),
    }
    if env:
        members["run/environment.json"] = canonical_bytes(env)
    for n in manifest.get("nodes", []):
        plan_obj = (n.get("labels") or {}).get("plan_object")
        if plan_obj and repo.objects.exists(plan_obj):
            members[f"objects/{plan_obj}"] = repo.objects.get_bytes(plan_obj)
    for c in repo.store.list_commits(run_id=run_id):
        members[f"commits/{c.commit_id}.json"] = repo.objects.get_bytes(c.commit_id)
    for v in repo.store.list_validations(run_id):
        members[f"validations/{v['validation_id']}.json"] = repo.objects.get_bytes(v["result_hash"])
    graph = ExecutionGraph.from_repo(repo, run_id)
    snap_files: list[tuple[str, str]] = []
    included: set[str] = set()
    sens = {s.lower() for s in (sensitive_columns or set())}
    if include_snapshots:
        for s in graph.snapshots:
            if s.status != SnapshotStatus.COMPLETE or s.kind not in (SnapshotKind.FULL, SnapshotKind.SAMPLE):
                continue
            cols = {f["name"].lower() for f in safe_loads(s.schema_json or '{"fields": []}').get("fields", [])}
            hit = sorted((cols & sens) - {c.lower() for c in s.masked_columns})
            if hit and redact_sensitive and not allow_sensitive_data:
                raise PolicyViolationError(
                    f"snapshot {s.name} contains sensitive columns {hit}; export without snapshots, mask them at capture time, "
                    "or pass allow_sensitive_data=True"
                )
            manifest_obj = snapshots.read_manifest(s)
            members[f"snapshots/{s.snapshot_id}/_MANIFEST.json"] = canonical_bytes(manifest_obj.model_dump(mode="json"))
            for rel in snapshots.data_files(s):
                tail = rel.split("/data/", 1)[1] if "/data/" in rel else rel.rsplit("/", 1)[-1]
                snap_files.append((f"snapshots/{s.snapshot_id}/data/{tail}", rel))
            included.add(s.node_id)
    replayable, reasons = _replayability(graph, manifest, included)
    info: dict[str, Any] = {
        "schema_version": BUNDLE_SCHEMA,
        "generator": f"wisen-sparkreplay {__version__}",
        "created_at": now_iso(),
        "run_id": run_id,
        "pipeline": run.pipeline,
        "status": run.status.value,
        "manifest_hash": run.manifest_hash,
        "include_snapshots": include_snapshots,
        "redacted": redact_sensitive,
        "replayable": replayable,
        "replayability_reasons": reasons,
        "notes": notes,
        "files": {},
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(out.suffix + ".tmp")
    with zipfile.ZipFile(tmp, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        for name, data in members.items():
            info["files"][name] = {"sha256": sha256_bytes(data), "size": len(data)}
            zf.writestr(name, data)
        for name, rel in snap_files:
            data = repo.backend.read_bytes(rel)
            info["files"][name] = {"sha256": sha256_bytes(data), "size": len(data)}
            zf.writestr(name, data, compress_type=zipfile.ZIP_STORED)
        zf.writestr("bundle.json", dumps(info))
    tmp.replace(out)
    repo.audit.append(
        "bundle.exported",
        target_kind="run",
        target_id=run_id,
        details={"path": out.name, "snapshots": include_snapshots, "replayable": replayable},
    )
    return BundleInfo(str(out), info)


def _replayability(graph: ExecutionGraph, manifest: dict[str, Any], included: set[str]) -> tuple[bool, list[str]]:
    reasons = []
    if not included:
        reasons.append("no snapshot data included")
    for n in graph.nodes.values():
        if n.kind.value == "source" and n.node_id not in included:
            reasons.append(f"input {n.name} is not included")
        elif n.kind.value != "source" and not n.replay.replayable and n.node_id not in included:
            reasons.append(f"step {n.name} is not replayable and not captured")
    return (not reasons, reasons[:50])


def _open_checked(path: Path) -> tuple[zipfile.ZipFile, list[str]]:
    problems: list[str] = []
    if not zipfile.is_zipfile(path):
        raise UnsafeArchiveError(f"{path} is not a zip bundle")
    zf = zipfile.ZipFile(path)
    infos = zf.infolist()
    if len(infos) > MAX_MEMBERS:
        raise UnsafeArchiveError(f"bundle has {len(infos)} members (limit {MAX_MEMBERS})")
    total = 0
    for i in infos:
        try:
            safe_relpath(i.filename)
        except UnsafeArchiveError as exc:
            raise UnsafeArchiveError(f"unsafe member name {i.filename!r}: {exc}") from exc
        mode = (i.external_attr >> 16) & 0o177777
        if stat.S_ISLNK(mode):
            raise UnsafeArchiveError(f"member {i.filename} is a symbolic link")
        if i.file_size > MAX_MEMBER_BYTES:
            raise UnsafeArchiveError(f"member {i.filename} is larger than {MAX_MEMBER_BYTES} bytes")
        if i.compress_size and i.file_size / max(i.compress_size, 1) > MAX_RATIO and i.file_size > 10 * 1024**2:
            raise UnsafeArchiveError(f"member {i.filename} has a suspicious compression ratio")
        total += i.file_size
    if total > MAX_TOTAL_BYTES:
        raise UnsafeArchiveError(f"bundle expands to {total} bytes (limit {MAX_TOTAL_BYTES})")
    if "bundle.json" not in zf.namelist():
        raise UnsafeArchiveError("bundle.json missing")
    return zf, problems


def _read(zf: zipfile.ZipFile, name: str, limit: int) -> bytes:
    with zf.open(name) as f:
        data = f.read(limit + 1)
    if len(data) > limit:
        raise UnsafeArchiveError(f"member {name} exceeds its size limit")
    return data


def inspect_bundle(path: str | Path) -> BundleInfo:
    """Read ``bundle.json`` (after the structural safety checks) without extracting anything."""
    p = Path(path)
    zf, problems = _open_checked(p)
    with zf:
        data = safe_loads(_read(zf, "bundle.json", 64 * 1024**2))
    if not isinstance(data, dict) or data.get("schema_version") != BUNDLE_SCHEMA:
        raise UnsafeArchiveError("unsupported bundle schema")
    return BundleInfo(str(p), data, not problems, problems)


def verify_bundle(path: str | Path) -> BundleInfo:
    p = Path(path)
    info = inspect_bundle(p)
    problems: list[str] = []
    files = info.data.get("files", {})
    with zipfile.ZipFile(p) as zf:
        names = set(zf.namelist()) - {"bundle.json"}
        for extra in sorted(names - set(files)):
            problems.append(f"member not listed in bundle.json: {extra}")
        for name, meta in files.items():
            if name not in names:
                problems.append(f"missing member {name}")
                continue
            data = _read(zf, name, MAX_MEMBER_BYTES)
            if sha256_bytes(data) != meta.get("sha256") or len(data) != meta.get("size"):
                problems.append(f"hash or size mismatch: {name}")
        try:
            man = safe_loads(_read(zf, "run/manifest.json", 512 * 1024**2))
            if man.get("schema_version") != MANIFEST_SCHEMA:
                problems.append("run manifest has an unsupported schema version")
            RunInfo.model_validate(man["run"])
            for n in man.get("nodes", []):
                Node.model_validate(n)
        except Exception as exc:  # noqa: BLE001 - any validation error makes the bundle invalid
            problems.append(f"run manifest invalid: {type(exc).__name__}: {str(exc)[:200]}")
    info.ok = not problems
    info.problems = problems
    return info


def import_bundle(repo: Repository, path: str | Path, *, run_id: str | None = None) -> str:
    """Verify, then import a bundle as a new run of kind ``imported`` (never overwrites)."""
    info = verify_bundle(path)
    if not info.ok:
        raise UnsafeArchiveError("bundle failed verification: " + "; ".join(info.problems[:5]))
    p = Path(path)
    with zipfile.ZipFile(p) as zf:
        man = safe_loads(_read(zf, "run/manifest.json", 512 * 1024**2))
        events = safe_loads(_read(zf, "run/events.json", 512 * 1024**2))
        env = (
            safe_loads(_read(zf, "run/environment.json", 64 * 1024**2))
            if "run/environment.json" in zf.namelist()
            else None
        )
        original = RunInfo.model_validate(man["run"])
        new_id = run_id or original.run_id
        if repo.store.run_exists(new_id):
            raise RepositoryError(f"run {new_id} already exists; pass run_id= to import under another id")
        env_hash = repo.objects.put_json(env) if env else None
        for name in zf.namelist():
            if name.startswith("objects/"):
                repo.objects.put_bytes(_read(zf, name, MAX_MEMBER_BYTES))
        snap_map: dict[str, str] = {}
        for s in man.get("snapshots", []):
            sid = s["snapshot_id"]
            prefix = f"snapshots/{sid}/"
            data_members = [n for n in zf.namelist() if n.startswith(prefix + "data/")]
            if not data_members:
                continue
            new_sid = f"{sid}_i{new_id[-6:]}"
            for name in data_members:
                rel = safe_relpath(f"snapshots/{new_sid}/" + name[len(prefix) :])
                repo.backend.write_bytes(rel, _read(zf, name, MAX_MEMBER_BYTES))
            mbytes = _read(zf, prefix + "_MANIFEST.json", 64 * 1024**2)
            repo.backend.write_bytes(f"snapshots/{new_sid}/_MANIFEST.json", mbytes)
            snap_map[sid] = new_sid
    run = original.model_copy(
        update={
            "run_id": new_id,
            "kind": RunKind.IMPORTED,
            "status": RunStatus.CREATED,
            "environment_hash": env_hash,
            "manifest_hash": None,
            "labels": {**original.labels, "imported_from": p.name},
        }
    )
    repo.store.insert_run(run)
    for n in man.get("nodes", []):
        node = Node.model_validate({**n, "run_id": new_id})
        if node.labels.get("plan_object") and not repo.objects.exists(node.labels["plan_object"]):
            node.labels.pop("plan_object", None)
        repo.store.put_node(node)
    for a in man.get("actions", []):
        repo.store.put_action(ActionRecord.model_validate({**a, "run_id": new_id}))
    for s in man.get("sources", []):
        src = SourceInfo.model_validate({**s, "run_id": new_id})
        if src.reproducibility == SourceReproducibility.CAPTURED and not any(
            x["node_id"] == src.node_id and x["snapshot_id"] in snap_map for x in man.get("snapshots", [])
        ):
            src.reproducibility = SourceReproducibility.UNAVAILABLE
            src.notes.append("captured data was not included in the imported bundle")
        repo.store.put_source(src)
    for s in man.get("snapshots", []):
        snap = SnapshotInfo.model_validate({**s, "run_id": new_id})
        if s["snapshot_id"] in snap_map:
            new_sid = snap_map[s["snapshot_id"]]
            snap.snapshot_id = new_sid
            snap.location = f"snapshots/{new_sid}"
            snap.data_ref = new_sid
            snap.manifest_hash = repo.objects.put_bytes(repo.backend.read_bytes(f"snapshots/{new_sid}/_MANIFEST.json"))
        else:
            snap.snapshot_id = f"{s['snapshot_id']}_i{new_id[-6:]}"
            if snap.kind in (SnapshotKind.FULL, SnapshotKind.SAMPLE):
                snap.status = SnapshotStatus.EXPIRED
                snap.notes.append("data not included in the imported bundle")
            snap.location = None
            snap.data_ref = None
        repo.store.put_snapshot(snap)
    for e in events:
        ev = Event.model_validate(e)
        repo.store.add_event(
            new_id, ev.kind, node_id=ev.node_id, action_id=ev.action_id, origin=ev.origin, data=ev.data, ts=ev.ts
        )
    final = {
        RunStatus.REPLAY_COMPLETED: RunStatus.COMPLETED,
        RunStatus.REPLAY_FAILED: RunStatus.FAILED,
        RunStatus.ARCHIVED: RunStatus.COMPLETED,
        RunStatus.COMPLETED: RunStatus.COMPLETED,
        RunStatus.FAILED: RunStatus.FAILED,
        RunStatus.PARTIALLY_RECORDED: RunStatus.PARTIALLY_RECORDED,
    }.get(original.status, RunStatus.INTERRUPTED)
    from .manifest import build_manifest

    repo.store.transition(new_id, RunStatus.RECORDING, reason="import")
    mh = repo.objects.put_json(build_manifest(repo, new_id))
    repo.store.transition(new_id, final, reason=f"imported from {p.name}", manifest_hash=mh)
    repo.audit.append(
        "bundle.imported",
        target_kind="run",
        target_id=new_id,
        details={"bundle": p.name, "original_run": original.run_id},
    )
    return new_id
