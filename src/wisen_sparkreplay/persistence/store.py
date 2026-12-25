"""Typed data-access layer over the metadata index."""

from __future__ import annotations

import json
import os
import socket
from collections.abc import Iterable
from typing import Any

from ..exceptions import AmbiguousReferenceError, ImmutableArtifactError, NotFoundError, RepositoryError
from ..models import (
    TRANSITIONS,
    ActionRecord,
    CommitInfo,
    Event,
    EventOrigin,
    Node,
    RefInfo,
    RunInfo,
    RunStatus,
    SnapshotInfo,
    SnapshotStatus,
    SourceInfo,
    Transition,
)
from ..utils.jsonutil import dumps
from ..utils.timeutil import monotonic_ns, now_iso
from .db import Database

_RUN_COLUMNS = (
    "run_id, pipeline, kind, status, level, parent_run, branch, created_at, started_at, ended_at, manifest_hash, "
    "environment_hash, graph_fingerprint, spark_version, policy_hash, failure_signature, failure_message, "
    "description, params_json, labels_json, coverage_json, fidelity, validation_status"
)


def _j(value: Any) -> str:
    return dumps(value, indent=None)


def _run_from_row(row: Any) -> RunInfo:
    d = dict(row)
    d["params"] = json.loads(d.pop("params_json") or "{}")
    d["labels"] = json.loads(d.pop("labels_json") or "{}")
    d["coverage"] = json.loads(d.pop("coverage_json") or "{}")
    for k in ("owner_pid", "owner_host", "heartbeat_at"):
        d.pop(k, None)
    return RunInfo.model_validate(d)


class MetadataStore:
    def __init__(self, db: Database) -> None:
        self.db = db

    # ------------------------------------------------------------------ runs
    def insert_run(self, run: RunInfo) -> None:
        with self.db.tx() as c:
            if c.execute("SELECT 1 FROM runs WHERE run_id=?", (run.run_id,)).fetchone():
                raise RepositoryError(f"run {run.run_id} already exists")
            c.execute(
                f"INSERT INTO runs({_RUN_COLUMNS}, owner_pid, owner_host, heartbeat_at) "  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    run.run_id,
                    run.pipeline,
                    run.kind.value,
                    run.status.value,
                    run.level.value,
                    run.parent_run,
                    run.branch,
                    run.created_at,
                    run.started_at,
                    run.ended_at,
                    run.manifest_hash,
                    run.environment_hash,
                    run.graph_fingerprint,
                    run.spark_version,
                    run.policy_hash,
                    run.failure_signature,
                    run.failure_message,
                    run.description,
                    _j(run.params),
                    _j(run.labels),
                    _j(run.coverage),
                    run.fidelity,
                    run.validation_status,
                    os.getpid(),
                    socket.gethostname(),
                    now_iso(),
                ),
            )
            c.execute(
                "INSERT INTO run_transitions(run_id, from_status, to_status, at, reason) VALUES(?,?,?,?,?)",
                (run.run_id, None, run.status.value, run.created_at, "created"),
            )

    def run_exists(self, run_id: str) -> bool:
        return self.db.one("SELECT 1 FROM runs WHERE run_id=?", (run_id,)) is not None

    def get_run(self, run_id: str) -> RunInfo:
        row = self.db.one(f"SELECT {_RUN_COLUMNS} FROM runs WHERE run_id=?", (run_id,))  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
        if row is None:
            raise NotFoundError(f"run {run_id!r} not found")
        return _run_from_row(row)

    def run_owner(self, run_id: str) -> tuple[int | None, str | None, str | None]:
        row = self.db.one("SELECT owner_pid, owner_host, heartbeat_at FROM runs WHERE run_id=?", (run_id,))
        if row is None:
            raise NotFoundError(f"run {run_id!r} not found")
        return row[0], row[1], row[2]

    def find_runs_by_prefix(self, prefix: str) -> list[str]:
        rows = self.db.query("SELECT run_id FROM runs WHERE run_id LIKE ? ESCAPE '\\' LIMIT 5", (_like_prefix(prefix),))
        return [r[0] for r in rows]

    def list_runs(
        self,
        *,
        pipeline: str | None = None,
        status: str | Iterable[str] | None = None,
        kind: str | None = None,
        branch: str | None = None,
        parent_run: str | None = None,
        since: str | None = None,
        until: str | None = None,
        spark_version: str | None = None,
        environment_hash: str | None = None,
        failure_signature: str | None = None,
        validation_status: str | None = None,
        min_fidelity: float | None = None,
        run_ids: Iterable[str] | None = None,
        order: str = "desc",
        limit: int | None = 100,
        offset: int = 0,
    ) -> list[RunInfo]:
        where: list[str] = []
        params: list[Any] = []

        def add(clause: str, value: Any) -> None:
            where.append(clause)
            params.append(value)

        if pipeline:
            add("pipeline = ?", pipeline)
        if status:
            statuses = [status] if isinstance(status, str) else list(status)
            where.append(f"status IN ({','.join('?' * len(statuses))})")
            params.extend(statuses)
        if kind:
            add("kind = ?", kind)
        if branch:
            add("branch = ?", branch)
        if parent_run:
            add("parent_run = ?", parent_run)
        if since:
            add("created_at >= ?", since)
        if until:
            add("created_at <= ?", until)
        if spark_version:
            add("spark_version LIKE ?", spark_version + "%")
        if environment_hash:
            add("environment_hash = ?", environment_hash)
        if failure_signature:
            add("failure_signature = ?", failure_signature)
        if validation_status:
            add("validation_status = ?", validation_status)
        if min_fidelity is not None:
            add("fidelity >= ?", min_fidelity)
        if run_ids is not None:
            ids = list(run_ids)
            if not ids:
                return []
            where.append(f"run_id IN ({','.join('?' * len(ids))})")
            params.extend(ids)
        sql = f"SELECT {_RUN_COLUMNS} FROM runs"  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += f" ORDER BY created_at {'ASC' if order == 'asc' else 'DESC'}, run_id"
        if limit is not None:
            sql += " LIMIT ? OFFSET ?"
            params.extend([limit, offset])
        return [_run_from_row(r) for r in self.db.query(sql, tuple(params))]

    def count_runs(self) -> int:
        row = self.db.one("SELECT COUNT(*) FROM runs")
        return int(row[0]) if row else 0

    def update_run(self, run_id: str, **fields: Any) -> None:
        if not fields:
            return
        mapping = {"params": "params_json", "labels": "labels_json", "coverage": "coverage_json"}
        sets = []
        values: list[Any] = []
        for k, v in fields.items():
            col = mapping.get(k, k)
            if col.endswith("_json"):
                v = _j(v)
            elif hasattr(v, "value"):
                v = v.value
            sets.append(f"{col} = ?")
            values.append(v)
        values.append(run_id)
        with self.db.tx() as c:
            cur = c.execute(f"UPDATE runs SET {', '.join(sets)} WHERE run_id = ?", tuple(values))  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
            if cur.rowcount == 0:
                raise NotFoundError(f"run {run_id!r} not found")

    def transition(self, run_id: str, to: RunStatus, reason: str | None = None, **fields: Any) -> RunInfo:
        with self.db.tx() as c:
            row = c.execute("SELECT status FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if row is None:
                raise NotFoundError(f"run {run_id!r} not found")
            current = RunStatus(row[0])
            if current == to:
                return self.get_run(run_id)
            if to not in TRANSITIONS[current]:
                raise RepositoryError(f"invalid lifecycle transition for {run_id}: {current.value} -> {to.value}")
            at = now_iso()
            c.execute(
                "INSERT INTO run_transitions(run_id, from_status, to_status, at, reason) VALUES(?,?,?,?,?)",
                (run_id, current.value, to.value, at, reason),
            )
            self.update_run(run_id, status=to.value, **fields)
        return self.get_run(run_id)

    def transitions(self, run_id: str) -> list[Transition]:
        rows = self.db.query(
            "SELECT run_id, from_status, to_status, at, reason FROM run_transitions WHERE run_id=? ORDER BY id",
            (run_id,),
        )
        return [Transition.model_validate(dict(r)) for r in rows]

    def heartbeat(self, run_id: str) -> None:
        self.db.execute("UPDATE runs SET heartbeat_at=? WHERE run_id=?", (now_iso(), run_id))

    def delete_run_metadata(self, run_id: str) -> None:
        with self.db.tx() as c:
            for table in ("nodes", "events", "actions", "sources", "run_transitions", "artifacts", "stream_batches"):
                c.execute(f"DELETE FROM {table} WHERE run_id=?", (run_id,))  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
            c.execute("DELETE FROM search_text WHERE run_id=?", (run_id,))
            if self.db.fts:
                c.execute("DELETE FROM search_fts WHERE run_id=?", (run_id,))
            c.execute("DELETE FROM runs WHERE run_id=?", (run_id,))

    # ------------------------------------------------------------------ nodes
    def put_node(self, node: Node) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO nodes(run_id, node_id, name, data_json, structural_key, schema_fp) VALUES(?,?,?,?,?,?) "
                "ON CONFLICT(run_id, node_id) DO UPDATE SET name=excluded.name, data_json=excluded.data_json, "
                "structural_key=excluded.structural_key, schema_fp=excluded.schema_fp",
                (
                    node.run_id,
                    node.node_id,
                    node.name,
                    node.model_dump_json(),
                    node.structural_key,
                    node.schema_fingerprint,
                ),
            )

    def get_nodes(self, run_id: str) -> list[Node]:
        rows = self.db.query("SELECT data_json FROM nodes WHERE run_id=? ORDER BY node_id", (run_id,))
        return [Node.model_validate_json(r[0]) for r in rows]

    def get_node(self, run_id: str, ref: str) -> Node:
        row = self.db.one("SELECT data_json FROM nodes WHERE run_id=? AND (node_id=? OR name=?)", (run_id, ref, ref))
        if row is None:
            raise NotFoundError(f"node {ref!r} not found in run {run_id}")
        return Node.model_validate_json(row[0])

    def name_taken(self, run_id: str, name: str) -> bool:
        return self.db.one("SELECT 1 FROM nodes WHERE run_id=? AND name=?", (run_id, name)) is not None

    def runs_with_node_name(self, name: str, limit: int = 200) -> list[str]:
        rows = self.db.query("SELECT DISTINCT run_id FROM nodes WHERE name=? LIMIT ?", (name, limit))
        return [r[0] for r in rows]

    def runs_with_schema(self, schema_fp: str, limit: int = 200) -> list[str]:
        rows = self.db.query("SELECT DISTINCT run_id FROM nodes WHERE schema_fp=? LIMIT ?", (schema_fp, limit))
        return [r[0] for r in rows]

    def structural_keys(self, run_id: str) -> set[str]:
        return {r[0] for r in self.db.query("SELECT structural_key FROM nodes WHERE run_id=?", (run_id,))}

    # ------------------------------------------------------------------ events
    def add_event(
        self,
        run_id: str,
        kind: str,
        *,
        node_id: str | None = None,
        action_id: str | None = None,
        origin: EventOrigin = EventOrigin.DRIVER,
        data: dict[str, Any] | None = None,
        ts: str | None = None,
    ) -> Event:
        with self.db.tx() as c:
            row = c.execute("SELECT COALESCE(MAX(seq), 0) FROM events WHERE run_id=?", (run_id,)).fetchone()
            seq = int(row[0]) + 1
            event = Event(
                run_id=run_id,
                seq=seq,
                ts=ts or now_iso(),
                mono_ns=monotonic_ns() if origin == EventOrigin.DRIVER else None,
                kind=kind,
                node_id=node_id,
                action_id=action_id,
                origin=origin,
                data=data or {},
            )
            c.execute(
                "INSERT INTO events(run_id, seq, ts, kind, node_id, action_id, origin, data_json, mono_ns) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                (run_id, seq, event.ts, kind, node_id, action_id, origin.value, _j(event.data), event.mono_ns),
            )
        return event

    def count_events(self, run_id: str) -> int:
        row = self.db.one("SELECT COUNT(*) FROM events WHERE run_id=?", (run_id,))
        return int(row[0]) if row else 0

    def list_events(
        self, run_id: str, *, kinds: Iterable[str] | None = None, node_id: str | None = None
    ) -> list[Event]:
        sql = "SELECT run_id, seq, ts, kind, node_id, action_id, origin, data_json, mono_ns FROM events WHERE run_id=?"
        params: list[Any] = [run_id]
        if kinds:
            ks = list(kinds)
            sql += f" AND kind IN ({','.join('?' * len(ks))})"
            params.extend(ks)
        if node_id:
            sql += " AND node_id=?"
            params.append(node_id)
        sql += " ORDER BY seq"
        out = []
        for r in self.db.query(sql, tuple(params)):
            d = dict(r)
            d["data"] = json.loads(d.pop("data_json"))
            out.append(Event.model_validate(d))
        return out

    # ------------------------------------------------------------------ actions
    def put_action(self, action: ActionRecord) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO actions(run_id, action_id, data_json, status, side_effect) VALUES(?,?,?,?,?) "
                "ON CONFLICT(run_id, action_id) DO UPDATE SET data_json=excluded.data_json, status=excluded.status",
                (action.run_id, action.action_id, action.model_dump_json(), action.status, action.side_effect.value),
            )

    def list_actions(self, run_id: str) -> list[ActionRecord]:
        rows = self.db.query("SELECT data_json FROM actions WHERE run_id=? ORDER BY rowid", (run_id,))
        return [ActionRecord.model_validate_json(r[0]) for r in rows]

    # ------------------------------------------------------------------ snapshots
    def put_snapshot(self, snap: SnapshotInfo) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO snapshots(snapshot_id, run_id, node_id, name, kind, status, capability, data_ref, "
                "content_hash, bytes, created_at, data_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(snapshot_id) DO UPDATE SET status=excluded.status, capability=excluded.capability, "
                "data_ref=excluded.data_ref, content_hash=excluded.content_hash, bytes=excluded.bytes, "
                "data_json=excluded.data_json, node_id=excluded.node_id",
                (
                    snap.snapshot_id,
                    snap.run_id,
                    snap.node_id,
                    snap.name,
                    snap.kind.value,
                    snap.status.value,
                    snap.capability.value,
                    snap.data_ref,
                    snap.content_hash,
                    snap.bytes,
                    snap.created_at,
                    snap.model_dump_json(),
                ),
            )

    def get_snapshot(self, snapshot_id: str) -> SnapshotInfo:
        row = self.db.one("SELECT data_json FROM snapshots WHERE snapshot_id=?", (snapshot_id,))
        if row is None:
            rows = self.db.query(
                "SELECT data_json FROM snapshots WHERE snapshot_id LIKE ? ESCAPE '\\' LIMIT 2",
                (_like_prefix(snapshot_id),),
            )
            if len(rows) == 1:
                return SnapshotInfo.model_validate_json(rows[0][0])
            if len(rows) > 1:
                raise AmbiguousReferenceError(f"snapshot prefix {snapshot_id!r} is ambiguous")
            raise NotFoundError(f"snapshot {snapshot_id!r} not found")
        return SnapshotInfo.model_validate_json(row[0])

    def find_snapshot(self, run_id: str, name: str) -> SnapshotInfo | None:
        row = self.db.one("SELECT data_json FROM snapshots WHERE run_id=? AND name=?", (run_id, name))
        return SnapshotInfo.model_validate_json(row[0]) if row else None

    def list_snapshots(
        self,
        run_id: str | None = None,
        *,
        status: str | Iterable[str] | None = None,
        node_id: str | None = None,
        content_hash: str | None = None,
        data_ref: str | None = None,
        name: str | None = None,
    ) -> list[SnapshotInfo]:
        sql = "SELECT data_json FROM snapshots WHERE 1=1"
        params: list[Any] = []
        if run_id:
            sql += " AND run_id=?"
            params.append(run_id)
        if status:
            st = [status] if isinstance(status, str) else list(status)
            sql += f" AND status IN ({','.join('?' * len(st))})"
            params.extend(st)
        if node_id:
            sql += " AND node_id=?"
            params.append(node_id)
        if content_hash:
            sql += " AND content_hash=?"
            params.append(content_hash)
        if data_ref:
            sql += " AND data_ref=?"
            params.append(data_ref)
        if name:
            sql += " AND name=?"
            params.append(name)
        sql += " ORDER BY created_at, snapshot_id"
        return [SnapshotInfo.model_validate_json(r[0]) for r in self.db.query(sql, tuple(params))]

    def data_references(self, owner_snapshot_id: str) -> list[str]:
        """Snapshots (other than the owner) whose data lives in the owner's files and is still live."""
        rows = self.db.query(
            "SELECT snapshot_id FROM snapshots WHERE data_ref=? AND snapshot_id<>? AND status IN ('complete','pending')",
            (owner_snapshot_id, owner_snapshot_id),
        )
        return [r[0] for r in rows]

    def total_snapshot_bytes(self) -> int:
        row = self.db.one(
            "SELECT COALESCE(SUM(bytes),0) FROM snapshots WHERE status IN ('complete','pending') "
            "AND (data_ref IS NULL OR data_ref = snapshot_id)"
        )
        return int(row[0]) if row else 0

    # ------------------------------------------------------------------ sources
    def put_source(self, src: SourceInfo) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO sources(run_id, node_id, data_json) VALUES(?,?,?) "
                "ON CONFLICT(run_id, node_id) DO UPDATE SET data_json=excluded.data_json",
                (src.run_id, src.node_id, src.model_dump_json()),
            )

    def list_sources(self, run_id: str) -> list[SourceInfo]:
        rows = self.db.query("SELECT data_json FROM sources WHERE run_id=? ORDER BY node_id", (run_id,))
        return [SourceInfo.model_validate_json(r[0]) for r in rows]

    # ------------------------------------------------------------------ commits
    def insert_commit(self, commit: CommitInfo) -> None:
        with self.db.tx() as c:
            existing = c.execute("SELECT data_json FROM commits WHERE commit_id=?", (commit.commit_id,)).fetchone()
            if existing:
                return
            c.execute(
                "INSERT INTO commits(commit_id, run_id, pipeline, created_at, data_json) VALUES(?,?,?,?,?)",
                (commit.commit_id, commit.run_id, commit.pipeline, commit.created_at, commit.model_dump_json()),
            )

    def get_commit(self, ref: str) -> CommitInfo:
        row = self.db.one("SELECT data_json FROM commits WHERE commit_id=?", (ref,))
        if row is None and len(ref) >= 4:
            rows = self.db.query(
                "SELECT data_json FROM commits WHERE commit_id LIKE ? ESCAPE '\\' LIMIT 2", (_like_prefix(ref),)
            )
            if len(rows) > 1:
                raise AmbiguousReferenceError(f"commit prefix {ref!r} is ambiguous")
            row = rows[0] if rows else None
        if row is None:
            raise NotFoundError(f"commit {ref!r} not found")
        return CommitInfo.model_validate_json(row[0])

    def list_commits(
        self, *, pipeline: str | None = None, run_id: str | None = None, limit: int = 200
    ) -> list[CommitInfo]:
        sql = "SELECT data_json FROM commits WHERE 1=1"
        params: list[Any] = []
        if pipeline:
            sql += " AND pipeline=?"
            params.append(pipeline)
        if run_id:
            sql += " AND run_id=?"
            params.append(run_id)
        sql += " ORDER BY created_at DESC, rowid DESC LIMIT ?"
        params.append(limit)
        return [CommitInfo.model_validate_json(r[0]) for r in self.db.query(sql, tuple(params))]

    def committed_run_ids(self) -> set[str]:
        return {r[0] for r in self.db.query("SELECT DISTINCT run_id FROM commits")}

    # ------------------------------------------------------------------ refs (tags, branches)
    def set_ref(
        self,
        kind: str,
        name: str,
        target_kind: str,
        target_id: str,
        *,
        force: bool = False,
        protected: bool = True,
        meta: dict[str, Any] | None = None,
        reason: str | None = None,
    ) -> RefInfo:
        now = now_iso()
        with self.db.tx() as c:
            row = c.execute("SELECT target_id, meta_json FROM refs WHERE kind=? AND name=?", (kind, name)).fetchone()
            if row is not None:
                if row[0] == target_id and meta is None:
                    return self.get_ref(kind, name)
                if not force:
                    raise ImmutableArtifactError(
                        f"{kind} {name!r} already points to {row[0]}; pass force=True to move it (the change is recorded)"
                    )
                new_meta = meta if meta is not None else json.loads(row[1])
                c.execute(
                    "UPDATE refs SET target_kind=?, target_id=?, updated_at=?, meta_json=?, protected=? WHERE kind=? AND name=?",
                    (target_kind, target_id, now, _j(new_meta), int(protected), kind, name),
                )
                old = row[0]
            else:
                c.execute(
                    "INSERT INTO refs(name, kind, target_kind, target_id, created_at, updated_at, protected, meta_json) "
                    "VALUES(?,?,?,?,?,?,?,?)",
                    (name, kind, target_kind, target_id, now, now, int(protected), _j(meta or {})),
                )
                old = None
            if old != target_id:
                c.execute(
                    "INSERT INTO ref_history(kind, name, old_target, new_target, at, reason) VALUES(?,?,?,?,?,?)",
                    (kind, name, old, target_id, now, reason),
                )
        return self.get_ref(kind, name)

    def get_ref(self, kind: str, name: str) -> RefInfo:
        row = self.db.one(
            "SELECT name, kind, target_kind, target_id, created_at, updated_at, protected, meta_json FROM refs "
            "WHERE kind=? AND name=?",
            (kind, name),
        )
        if row is None:
            raise NotFoundError(f"{kind} {name!r} not found")
        d = dict(row)
        d["meta"] = json.loads(d.pop("meta_json"))
        d["protected"] = bool(d["protected"])
        return RefInfo.model_validate(d)

    def find_ref(self, kind: str, name: str) -> RefInfo | None:
        try:
            return self.get_ref(kind, name)
        except NotFoundError:
            return None

    def list_refs(self, kind: str | None = None, *, target_id: str | None = None) -> list[RefInfo]:
        sql = "SELECT name, kind, target_kind, target_id, created_at, updated_at, protected, meta_json FROM refs WHERE 1=1"
        params: list[Any] = []
        if kind:
            sql += " AND kind=?"
            params.append(kind)
        if target_id:
            sql += " AND target_id=?"
            params.append(target_id)
        sql += " ORDER BY kind, name"
        out = []
        for r in self.db.query(sql, tuple(params)):
            d = dict(r)
            d["meta"] = json.loads(d.pop("meta_json"))
            d["protected"] = bool(d["protected"])
            out.append(RefInfo.model_validate(d))
        return out

    def delete_ref(self, kind: str, name: str, reason: str | None = None) -> None:
        with self.db.tx() as c:
            row = c.execute("SELECT target_id FROM refs WHERE kind=? AND name=?", (kind, name)).fetchone()
            if row is None:
                raise NotFoundError(f"{kind} {name!r} not found")
            c.execute("DELETE FROM refs WHERE kind=? AND name=?", (kind, name))
            c.execute(
                "INSERT INTO ref_history(kind, name, old_target, new_target, at, reason) VALUES(?,?,?,?,?,?)",
                (kind, name, row[0], None, now_iso(), reason or "deleted"),
            )

    def ref_history(self, kind: str | None = None, name: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT kind, name, old_target, new_target, at, reason FROM ref_history WHERE 1=1"
        params: list[Any] = []
        if kind:
            sql += " AND kind=?"
            params.append(kind)
        if name:
            sql += " AND name=?"
            params.append(name)
        return [dict(r) for r in self.db.query(sql + " ORDER BY id", tuple(params))]

    # ------------------------------------------------------------------ validations
    def insert_validation(
        self, validation_id: str, original: str, replayed: str, outcome: str, classification: str, result_hash: str
    ) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO validations(validation_id, original_run, replayed_run, outcome, classification, created_at, "
                "result_hash) VALUES(?,?,?,?,?,?,?)",
                (validation_id, original, replayed, outcome, classification, now_iso(), result_hash),
            )

    def list_validations(self, run_id: str | None = None) -> list[dict[str, Any]]:
        if run_id:
            rows = self.db.query(
                "SELECT * FROM validations WHERE original_run=? OR replayed_run=? ORDER BY created_at", (run_id, run_id)
            )
        else:
            rows = self.db.query("SELECT * FROM validations ORDER BY created_at")
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------ dataset versions
    def add_dataset_version(
        self, dataset: str, snapshot_id: str | None, data: dict[str, Any], *, version: str | None = None
    ) -> str:
        with self.db.tx() as c:
            row = c.execute(
                "SELECT version, seq FROM dataset_versions WHERE dataset=? ORDER BY seq DESC LIMIT 1", (dataset,)
            ).fetchone()
            seq = (int(row[1]) + 1) if row else 1
            parent = row[0] if row else None
            ver = version or f"v{seq}"
            c.execute(
                "INSERT INTO dataset_versions(dataset, version, seq, snapshot_id, parent_version, created_at, data_json) "
                "VALUES(?,?,?,?,?,?,?)",
                (dataset, ver, seq, snapshot_id, parent, now_iso(), _j(data)),
            )
        return ver

    def list_dataset_versions(self, dataset: str) -> list[dict[str, Any]]:
        rows = self.db.query("SELECT * FROM dataset_versions WHERE dataset=? ORDER BY seq", (dataset,))
        out = []
        for r in rows:
            d = dict(r)
            d["data"] = json.loads(d.pop("data_json"))
            out.append(d)
        return out

    def list_datasets(self) -> list[str]:
        return [r[0] for r in self.db.query("SELECT DISTINCT dataset FROM dataset_versions ORDER BY dataset")]

    def update_dataset_version(self, dataset: str, version: str, data: dict[str, Any]) -> None:
        self.db.execute(
            "UPDATE dataset_versions SET data_json=? WHERE dataset=? AND version=?", (_j(data), dataset, version)
        )

    # ------------------------------------------------------------------ gc plans
    def save_gc_plan(self, plan_id: str, data: dict[str, Any], status: str = "planned") -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO gc_plans(plan_id, created_at, status, data_json) VALUES(?,?,?,?) "
                "ON CONFLICT(plan_id) DO UPDATE SET status=excluded.status, data_json=excluded.data_json",
                (plan_id, now_iso(), status, _j(data)),
            )

    def get_gc_plan(self, plan_id: str) -> tuple[str, dict[str, Any]]:
        row = self.db.one("SELECT status, data_json FROM gc_plans WHERE plan_id=?", (plan_id,))
        if row is None:
            raise NotFoundError(f"garbage-collection plan {plan_id!r} not found")
        return row[0], json.loads(row[1])

    # ------------------------------------------------------------------ annotations
    def add_annotation(self, target_kind: str, target_id: str, text: str, author: str | None = None) -> int:
        with self.db.tx() as c:
            cur = c.execute(
                "INSERT INTO annotations(target_kind, target_id, author, text, created_at) VALUES(?,?,?,?,?)",
                (target_kind, target_id, author, text, now_iso()),
            )
            return int(cur.lastrowid or 0)

    def list_annotations(self, target_kind: str | None = None, target_id: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM annotations WHERE 1=1"
        params: list[Any] = []
        if target_kind:
            sql += " AND target_kind=?"
            params.append(target_kind)
        if target_id:
            sql += " AND target_id=?"
            params.append(target_id)
        return [dict(r) for r in self.db.query(sql + " ORDER BY id", tuple(params))]

    # ------------------------------------------------------------------ artifacts
    def put_artifact(
        self, run_id: str, name: str, kind: str, object_id: str, meta: dict[str, Any] | None = None
    ) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO artifacts(run_id, name, kind, object_id, created_at, meta_json) VALUES(?,?,?,?,?,?) "
                "ON CONFLICT(run_id, name) DO UPDATE SET kind=excluded.kind, object_id=excluded.object_id, "
                "meta_json=excluded.meta_json",
                (run_id, name, kind, object_id, now_iso(), _j(meta or {})),
            )

    def list_artifacts(self, run_id: str | None = None) -> list[dict[str, Any]]:
        if run_id:
            rows = self.db.query("SELECT * FROM artifacts WHERE run_id=? ORDER BY name", (run_id,))
        else:
            rows = self.db.query("SELECT * FROM artifacts ORDER BY run_id, name")
        out = []
        for r in rows:
            d = dict(r)
            d["meta"] = json.loads(d.pop("meta_json"))
            out.append(d)
        return out

    # ------------------------------------------------------------------ streaming
    def put_stream_batch(self, run_id: str, query_name: str, batch_id: int, data: dict[str, Any]) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO stream_batches(run_id, query_name, batch_id, query_id, query_run_id, snapshot_id, num_rows, at, "
                "data_json) VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(run_id, query_name, batch_id) DO UPDATE SET "
                "query_id=COALESCE(excluded.query_id, query_id), query_run_id=COALESCE(excluded.query_run_id, query_run_id), "
                "snapshot_id=COALESCE(excluded.snapshot_id, snapshot_id), num_rows=COALESCE(excluded.num_rows, num_rows), "
                "data_json=excluded.data_json",
                (
                    run_id,
                    query_name,
                    batch_id,
                    data.get("query_id"),
                    data.get("query_run_id"),
                    data.get("snapshot_id"),
                    data.get("num_rows"),
                    now_iso(),
                    _j(data),
                ),
            )

    def list_stream_batches(
        self, *, run_id: str | None = None, query: str | None = None, batch_id: int | None = None
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM stream_batches WHERE 1=1"
        params: list[Any] = []
        if run_id:
            sql += " AND run_id=?"
            params.append(run_id)
        if query:
            sql += " AND (query_name=? OR query_id=?)"
            params.extend([query, query])
        if batch_id is not None:
            sql += " AND batch_id=?"
            params.append(batch_id)
        out = []
        for r in self.db.query(sql + " ORDER BY at, batch_id", tuple(params)):
            d = dict(r)
            d["data"] = json.loads(d.pop("data_json"))
            out.append(d)
        return out

    # ------------------------------------------------------------------ search index
    def index_text(self, run_id: str, body: str) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO search_text(run_id, body) VALUES(?,?) ON CONFLICT(run_id) DO UPDATE SET body=excluded.body",
                (run_id, body),
            )
            if self.db.fts:
                c.execute("DELETE FROM search_fts WHERE run_id=?", (run_id,))
                c.execute("INSERT INTO search_fts(run_id, body) VALUES(?,?)", (run_id, body))


def _like_prefix(prefix: str) -> str:
    return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


def snapshot_is_live(snap: SnapshotInfo) -> bool:
    return snap.status in (SnapshotStatus.COMPLETE, SnapshotStatus.PENDING)
