"""Recording sessions: the context manager returned by ``SparkReplay.record``.

Lazy evaluation is respected: defining a transformation adds a graph node (and, if
configured, captures its schema, which runs Catalyst analysis but no Spark job). Spark jobs
run only where the user's code runs an action, or where the user explicitly asks for a
materializing snapshot. Runtime durations are attributed to *actions* (measured), never to
individual transformations (Spark fuses them into stages, so no per-transformation timing
evidence exists).
"""

from __future__ import annotations

import contextlib
import logging
import os
import re
import sys
import threading
import time
import traceback
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from ..config import ReplayPolicy
from ..environment import capture_environment
from ..exceptions import BudgetExceededError, RecordingError, SnapshotError
from ..ids import validate_name
from ..models import (
    ActionRecord,
    Determinism,
    EventOrigin,
    Node,
    NodeKind,
    RecordingLevel,
    Replayability,
    RunInfo,
    RunKind,
    RunStatus,
    SideEffect,
    SnapshotInfo,
    SnapshotKind,
    SnapshotRole,
    SourceInfo,
    SourceReproducibility,
)
from ..operations import ACTIONS, AGGREGATE_OPS, JOIN_OPS, TRANSFORMATIONS, WRITER_TERMINALS
from ..security.redaction import redact_text
from ..snapshots.engine import SnapshotEngine, schema_fingerprint
from ..sources import classify_reader, describe_dataframe, latest_delta_version, split_options
from ..sql import classify_sql, sql_fingerprint
from ..utils.hashing import sha256_text
from ..utils.jsonutil import canonical_dumps
from ..utils.timeutil import now_iso
from .breakpoints import BreakpointManager, make_hit
from .params import Encoder, display_call, encode_call, is_spark_dataframe
from .plans import capture_explain, is_adaptive, plan_fingerprints
from .tracked import TrackedDataFrame, TrackedGroupedData, TrackedWriter, unwrap

if TYPE_CHECKING:
    from ..functions import FunctionRegistry
    from ..repository import Repository

log = logging.getLogger("wisen_sparkreplay.recording")
_PKG_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_NUM = re.compile(r"\b\d+\b|0x[0-9a-f]+|[0-9a-f]{8,}")


def failure_signature(exc: BaseException) -> str:
    """Stable signature of an exception: class + message with numbers and ids removed."""
    msg = _NUM.sub("#", str(exc).splitlines()[0] if str(exc) else "")[:300]
    return sha256_text(f"{type(exc).__module__}.{type(exc).__name__}:{msg}")[:16]


def _caller_location() -> str | None:
    frame = sys._getframe(2)
    while frame is not None:
        filename = frame.f_code.co_filename
        if (
            not filename.startswith(_PKG_DIR)
            and "pyspark" not in filename.replace("\\", "/").split("/")[-3:-1]
            and "py4j" not in filename
        ):
            return f"{os.path.basename(filename)}:{frame.f_lineno} in {frame.f_code.co_name}"
        frame = frame.f_back  # type: ignore[assignment]
    return None


class _JobGroup:
    """Tag Spark jobs started by one action so their ids can be read back (classic Spark only)."""

    def __init__(self, spark: Any, group: str, description: str) -> None:
        self.group = group
        self.description = description[:200]
        self.sc = None
        self.previous: tuple[str | None, str | None] | None = None
        try:
            self.sc = spark.sparkContext
        except Exception:  # noqa: BLE001 - Spark Connect: no SparkContext, no job ids
            self.sc = None

    def __enter__(self) -> _JobGroup:
        if self.sc is not None:
            try:
                self.previous = (
                    self.sc.getLocalProperty("spark.jobGroup.id"),
                    self.sc.getLocalProperty("spark.job.description"),
                )
                self.sc.setJobGroup(self.group, self.description, interruptOnCancel=False)
            except Exception:  # noqa: BLE001
                self.sc = None
        return self

    def __exit__(self, *exc: object) -> None:
        if self.sc is None:
            return
        try:
            prev_group, prev_desc = self.previous or (None, None)
            self.sc.setLocalProperty("spark.jobGroup.id", prev_group)
            self.sc.setLocalProperty("spark.job.description", prev_desc)
        except Exception:  # noqa: BLE001
            pass

    def job_summary(self) -> tuple[list[int], dict[str, Any]]:
        if self.sc is None:
            return [], {"available": False, "reason": "no SparkContext (Spark Connect or stopped session)"}
        try:
            tracker = self.sc.statusTracker()
            ids = sorted(int(j) for j in tracker.getJobIdsForGroup(self.group))
            stages = tasks = failed = 0
            statuses: dict[str, int] = {}
            for jid in ids:
                info = tracker.getJobInfo(jid)
                if info is None:
                    continue
                statuses[str(info.status)] = statuses.get(str(info.status), 0) + 1
                for sid in list(info.stageIds):
                    si = tracker.getStageInfo(sid)
                    if si is None:
                        continue
                    stages += 1
                    tasks += int(si.numTasks)
                    failed += int(si.numFailedTasks)
            return ids, {
                "available": True,
                "jobs": len(ids),
                "job_statuses": statuses,
                "stages": stages,
                "tasks": tasks,
                "failed_tasks": failed,
                "source": "SparkStatusTracker, read after the action (retained jobs only)",
            }
        except Exception as exc:  # noqa: BLE001
            return [], {"available": False, "reason": f"status tracker unavailable: {type(exc).__name__}"}


class RecordingSession:
    """One recorded execution. Use as a context manager."""

    def __init__(
        self,
        *,
        repo: Repository,
        policy: ReplayPolicy,
        registry: FunctionRegistry,
        breakpoints: BreakpointManager,
        spark: Any,
        pipeline: str,
        run_id: str,
        level: RecordingLevel,
        kind: RunKind = RunKind.RECORDING,
        parent_run: str | None = None,
        branch: str | None = None,
        params: dict[str, Any] | None = None,
        labels: dict[str, str] | None = None,
        description: str | None = None,
        capture_env: bool = True,
        substitutions: dict[str, Any] | None = None,
        environment_user: dict[str, Any] | None = None,
    ) -> None:
        self.repo = repo
        self.policy = policy
        self.registry = registry
        self.breakpoints = breakpoints
        self.spark = spark
        self.pipeline = validate_name(pipeline, "pipeline name")
        self.run_id = run_id
        self.level = level
        self.kind = kind
        self.parent_run = parent_run
        self.branch = branch
        self.description = description
        self.labels = dict(labels or {})
        self.params: dict[str, Any] = dict(params or {})
        self.substitutions = dict(substitutions or {})
        self._capture_env = capture_env
        self._environment_user = environment_user
        self.snapshots = SnapshotEngine(repo, policy)
        self._lock = threading.RLock()
        self._nodes: dict[str, Node] = {}
        self._names: dict[str, str] = {}
        self._frames: dict[str, Any] = {}
        self._counter = 0
        self._action_counter = 0
        self._stage: list[str] = []
        self._views: dict[str, str] = {}
        self._events = 0
        self._budget_notes: list[str] = []
        self._snapshot_problems: list[str] = []
        self._untracked = 0
        self._truncated = False
        self._functions_used: dict[str, dict[str, Any]] = {}
        self._closed = False
        self._started = False
        self.status = RunStatus.CREATED

    # ------------------------------------------------------------------ lifecycle
    @property
    def id(self) -> str:
        return self.run_id

    def __enter__(self) -> RecordingSession:
        self.start()
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: Any) -> None:
        if exc is None:
            self.finish()
        elif isinstance(exc, KeyboardInterrupt):
            self.finish(error=exc, status=RunStatus.INTERRUPTED)
        else:
            self.finish(error=exc)

    def start(self) -> None:
        if self._started:
            raise RecordingError("recording session already started")
        self._started = True
        info = RunInfo(
            run_id=self.run_id,
            pipeline=self.pipeline,
            kind=self.kind,
            status=RunStatus.CREATED,
            level=self.level,
            parent_run=self.parent_run,
            branch=self.branch,
            created_at=now_iso(),
            description=self.description,
            params=self.params,
            labels=self.labels,
            policy_hash=self.policy.fingerprint(),
        )
        self.repo.store.insert_run(info)
        target = (
            RunStatus.REPLAYING
            if self.kind in (RunKind.REPLAY, RunKind.RECOVERY, RunKind.BRANCH)
            else RunStatus.RECORDING
        )
        self.repo.store.transition(self.run_id, target, reason="session started", started_at=now_iso())
        self.status = target
        self._event("run.started", data={"level": self.level.value, "kind": self.kind.value, "pipeline": self.pipeline})
        self.repo.audit.append(
            "run.started",
            target_kind="run",
            target_id=self.run_id,
            details={"pipeline": self.pipeline, "kind": self.kind.value},
        )
        spark_version = None
        if self.spark is not None:
            try:
                spark_version = str(self.spark.version)
            except Exception:  # noqa: BLE001
                spark_version = None
        env_hash = None
        if self._capture_env and self.policy.recording.capture_environment:
            env = capture_environment(
                self.spark,
                packages=self.policy.recording.capture_packages,
                env_allowlist=self.policy.privacy.env_allowlist,
                user_supplied=self._environment_user,
            )
            env_hash = self.repo.objects.put_json(env.model_dump(mode="json"))
            self._event(
                "environment.captured", data={"environment_hash": env_hash, "redacted_keys": len(env.redacted_keys)}
            )
        self.repo.store.update_run(self.run_id, environment_hash=env_hash, spark_version=spark_version)

    def finish(self, *, error: BaseException | None = None, status: RunStatus | None = None) -> RunInfo:
        if self._closed:
            return self.repo.store.get_run(self.run_id)
        replay_kind = self.kind in (RunKind.REPLAY, RunKind.RECOVERY, RunKind.BRANCH)
        fields: dict[str, Any] = {}
        if error is None:
            try:
                self._auto_snapshots()
            except Exception as exc:  # noqa: BLE001 - auto snapshots are best effort and recorded
                self._snapshot_problems.append(f"automatic snapshots stopped: {exc}")
        self._closed = True
        if error is not None:
            frames = traceback.extract_tb(error.__traceback__)[-12:]
            fields["failure_message"] = redact_text(f"{type(error).__name__}: {error}")[:4000]
            fields["failure_signature"] = failure_signature(error)
            self._event(
                "run.failed",
                data={
                    "exception": f"{type(error).__module__}.{type(error).__name__}",
                    "message": fields["failure_message"],
                    "frames": [f"{os.path.basename(f.filename)}:{f.lineno} in {f.name}" for f in frames],
                },
                force=True,
            )
            final = status or (RunStatus.REPLAY_FAILED if replay_kind else RunStatus.FAILED)
            if status == RunStatus.INTERRUPTED:
                final = RunStatus.INTERRUPTED
        else:
            if replay_kind:
                final = RunStatus.REPLAY_COMPLETED
            elif self._snapshot_problems or self._truncated:
                final = RunStatus.PARTIALLY_RECORDED
            else:
                final = RunStatus.COMPLETED
        coverage = self.coverage()
        fields["coverage"] = coverage
        fields["params"] = self.params
        fields["ended_at"] = now_iso()
        from ..manifest import build_manifest, graph_fingerprint

        fields["graph_fingerprint"] = graph_fingerprint(list(self._nodes.values()))
        self.repo.store.update_run(self.run_id, **{k: v for k, v in fields.items() if k != "ended_at"})
        self._event("run.finished", data={"status": final.value}, force=True)
        manifest = build_manifest(self.repo, self.run_id, extra={"functions_used": list(self._functions_used.values())})
        manifest["run"]["status"] = final.value
        manifest["run"]["ended_at"] = fields["ended_at"]
        manifest_hash = self.repo.objects.put_json(manifest)
        reason = "completed" if error is None else f"{type(error).__name__}"
        info = self.repo.store.transition(
            self.run_id, final, reason=reason, ended_at=fields["ended_at"], manifest_hash=manifest_hash
        )
        self.status = final
        from ..search import index_run

        index_run(self.repo, info, list(self._nodes.values()))
        self.repo.audit.append(
            "run.finalized",
            target_kind="run",
            target_id=self.run_id,
            details={"status": final.value, "manifest": manifest_hash},
        )
        self._frames.clear()
        return info

    # ------------------------------------------------------------------ events & nodes
    def _event(
        self,
        kind: str,
        *,
        node_id: str | None = None,
        action_id: str | None = None,
        data: dict[str, Any] | None = None,
        force: bool = False,
        origin: EventOrigin = EventOrigin.DRIVER,
    ) -> None:
        if not force and self._events >= self.policy.recording.max_events:
            if not self._truncated:
                self._truncated = True
                self._budget_notes.append(
                    f"event budget reached ({self.policy.recording.max_events}); later events dropped"
                )
            return
        self._events += 1
        self.repo.store.add_event(self.run_id, kind, node_id=node_id, action_id=action_id, data=data, origin=origin)

    def _require_open(self) -> None:
        if self._closed:
            raise RecordingError(f"recording session {self.run_id} is closed")
        if not self._started:
            raise RecordingError("use the session as a context manager (with replay.record(...) as run:)")

    def node(self, ref: str) -> Node:
        with self._lock:
            if ref in self._nodes:
                return self._nodes[ref]
            if ref in self._names:
                return self._nodes[self._names[ref]]
        return self.repo.store.get_node(self.run_id, ref)

    def nodes(self) -> list[Node]:
        return list(self._nodes.values())

    def frame(self, ref: str) -> TrackedDataFrame | None:
        node = self.node(ref)
        df = self._frames.get(node.node_id)
        return TrackedDataFrame(df, self, node.node_id) if df is not None else None

    def _schema(self, df: Any) -> str | None:
        if not self.policy.recording.capture_schemas or df is None:
            return None
        try:
            return str(df.schema.json())
        except Exception:  # noqa: BLE001 - schema is evidence; failure is visible as a missing schema
            return None

    def _plan(self, df: Any, *, boundary: bool) -> tuple[str | None, dict[str, str], bool]:
        rec = self.policy.recording
        if self.level == RecordingLevel.METADATA or not rec.capture_execution_plans or rec.plan_capture == "none":
            return None, {}, False
        if rec.plan_capture == "boundaries" and not boundary:
            return None, {}, False
        text = capture_explain(df, max_chars=rec.max_plan_chars)
        if not text:
            return None, {}, False
        return text, plan_fingerprints(text), is_adaptive(text)

    def _auto_name(self, op: str) -> str:
        base = re.sub(r"[^A-Za-z0-9_]+", "_", op).strip("_") or "step"
        while True:
            name = f"{base}_{self._counter}"
            if name not in self._names and not self.repo.store.name_taken(self.run_id, name):
                return name
            self._counter += 1

    def _add_node(
        self,
        *,
        kind: NodeKind,
        op: str,
        parents: list[str],
        params: dict[str, Any],
        df: Any,
        replay: Replayability,
        determinism: Determinism = Determinism.UNKNOWN,
        display: str | None = None,
        name: str | None = None,
        labels: dict[str, Any] | None = None,
    ) -> Node:
        with self._lock:
            self._counter += 1
            node_id = f"n{self._counter:05d}"
            explicit = name is not None
            node_name = validate_name(name, "step name") if name else self._auto_name(op)
            if node_name in self._names:
                raise RecordingError(f"step name {node_name!r} is already used in run {self.run_id}")
            parent_keys = [self._nodes[p].structural_key for p in parents if p in self._nodes]
            key = sha256_text(canonical_dumps([op, params, parent_keys, kind.value]))[:32]
            schema_json = self._schema(df)
            plan_text, plan_fps, _adaptive = self._plan(df, boundary=False) if df is not None else (None, {}, False)
            node = Node(
                run_id=self.run_id,
                node_id=node_id,
                name=node_name,
                kind=kind,
                op=op,
                stage=self._stage[-1] if self._stage else None,
                parents=list(parents),
                params=params,
                display=display,
                schema_json=schema_json,
                schema_fingerprint=schema_fingerprint(schema_json),
                plan_fingerprint=plan_fps.get("analyzed"),
                structural_key=key,
                source_location=_caller_location() if self.policy.recording.capture_source_locations else None,
                created_at=now_iso(),
                replay=replay,
                determinism=determinism,
                explicit_name=explicit,
                labels=dict(labels or {}),
            )
            if plan_text:
                node.labels["plan_object"] = self.repo.objects.put_bytes(plan_text.encode("utf-8"))
                node.labels["plan_fingerprints"] = plan_fps
            self._nodes[node_id] = node
            self._names[node_name] = node_id
            if df is not None:
                self._frames[node_id] = df
            self.repo.store.put_node(node)
        self._event(
            "transformation.defined" if kind != NodeKind.SOURCE else "source.tracked",
            node_id=node_id,
            data={"op": op, "name": node_name},
        )
        return node

    def _rename(self, tracked: TrackedDataFrame, name: str) -> None:
        self._require_open()
        validate_name(name, "step name")
        with self._lock:
            node = self._nodes[tracked.node_id]
            if node.name == name:
                return
            if name in self._names:
                raise RecordingError(f"step name {name!r} is already used in run {self.run_id}")
            del self._names[node.name]
            old = node.name
            node.name = name
            node.explicit_name = True
            self._names[name] = node.node_id
            self.repo.store.put_node(node)
        self._event("transformation.named", node_id=node.node_id, data={"from": old, "to": name})
        self._on_named(tracked, node)

    def _on_named(self, tracked: TrackedDataFrame, node: Node) -> None:
        """Apply per-transformation policies and breakpoints once a step has its final name."""
        tpol = self.policy.transformation(node.name)
        cp = self.policy.snapshots.checkpoint
        if self.breakpoints:
            parents = [self._frames[p] for p in node.parents if p in self._frames]
            self._fire("transformation", node.name, "before", node, parents)
            self._fire("transformation", node.name, "after", node, [tracked.df])
        if tpol and tpol.snapshot:
            self._policy_snapshot(tracked, f"{node.name}", SnapshotKind(tpol.snapshot), SnapshotRole.AUTO)
        if (tpol and tpol.checkpoint) or node.name in cp.after:
            self._policy_snapshot(tracked, f"{node.name}__checkpoint", SnapshotKind.FULL, SnapshotRole.CHECKPOINT)
        if node.name in cp.before:
            for pid in node.parents:
                pdf = self._frames.get(pid)
                if pdf is not None:
                    pnode = self._nodes[pid]
                    self._policy_snapshot(
                        TrackedDataFrame(pdf, self, pid),
                        f"{pnode.name}__before_{node.name}",
                        SnapshotKind.FULL,
                        SnapshotRole.CHECKPOINT,
                    )

    def _policy_snapshot(self, tracked: TrackedDataFrame, name: str, kind: SnapshotKind, role: SnapshotRole) -> None:
        if self.repo.store.find_snapshot(self.run_id, name) is not None:
            return
        try:
            self.snapshot(tracked, name, kind=kind.value, role=role)
        except (SnapshotError, BudgetExceededError) as exc:
            self._snapshot_problems.append(f"{name}: {exc}")

    # ------------------------------------------------------------------ encoding helpers
    def _resolver(self, inputs: list[str]) -> Callable[[Any], int]:
        def resolve(value: Any) -> int:
            if isinstance(value, TrackedDataFrame):
                if value.session is not self:
                    raise RecordingError(
                        "a tracked DataFrame from another recording session cannot be combined with this one"
                    )
                nid = value.node_id
            else:
                nid = self._untracked_input(value).node_id
            if nid not in inputs:
                inputs.append(nid)
            return inputs.index(nid)

        return resolve

    def _encode_only(
        self, args: tuple[Any, ...], kwargs: dict[str, Any], frames: list[TrackedDataFrame]
    ) -> tuple[dict[str, Any], list[str], bool]:
        inputs = [f.node_id for f in frames]
        return encode_call(args, kwargs, self._resolver(inputs), self.registry)

    def _untracked_input(self, df: Any) -> Node:
        for nid, existing in self._frames.items():
            if existing is df:
                return self._nodes[nid]
        files, truncated, location = describe_dataframe(
            df,
            capture_files=self.policy.recording.capture_source_files,
            max_files=self.policy.recording.max_source_files,
        )
        node = self._add_node(
            kind=NodeKind.SOURCE,
            op="input",
            parents=[],
            params={"origin": "untracked_dataframe", "location": location},
            df=df,
            replay=Replayability(
                replayable=False, reasons=["DataFrame entered the pipeline without run.track() or run.source()"]
            ),
            display="untracked input",
            labels={"untracked": True},
        )
        self.repo.store.put_source(
            SourceInfo(
                run_id=self.run_id,
                node_id=node.node_id,
                name=node.name,
                location=location,
                reproducibility=SourceReproducibility.UNKNOWN,
                files=files,
                files_truncated=truncated,
                notes=[
                    "untracked DataFrame used as an input; wrap it with run.track(..., snapshot=True) to make it replayable"
                ],
            )
        )
        return node

    def _budget_ok(self) -> bool:
        if len(self._nodes) >= self.policy.recording.max_nodes:
            if not self._truncated:
                self._truncated = True
                self._budget_notes.append(
                    f"node budget reached ({self.policy.recording.max_nodes}, recording.max_nodes); later steps are not recorded"
                )
                self._event("recording.budget_exhausted", data={"budget": "max_nodes"}, force=True)
            return False
        return True

    # ------------------------------------------------------------------ transformations
    def _wrap(self, df: Any, node: Node) -> TrackedDataFrame:
        return TrackedDataFrame(df, self, node.node_id)

    def _transform(self, tracked: TrackedDataFrame, method: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
        self._require_open()
        real = getattr(tracked.df, method)(*unwrap(args), **unwrap(kwargs))
        if not self._budget_ok():
            return real
        inputs = [tracked.node_id]
        encoded, issues, needs_registered = encode_call(args, kwargs, self._resolver(inputs), self.registry)
        spec = TRANSFORMATIONS[method]
        determinism = spec.determinism
        if method == "sample" and not _has_seed(args, kwargs, position=2):
            determinism = Determinism.NONDETERMINISTIC
        node = self._add_node(
            kind=NodeKind.TRANSFORMATION,
            op=method,
            parents=inputs,
            params=encoded,
            df=real,
            replay=Replayability(
                replayable=not issues, reasons=issues, level="registered" if needs_registered else "strict"
            ),
            determinism=determinism,
            display=display_call(method, encoded),
            labels=self._udf_labels(encoded),
        )
        out = self._wrap(real, node)
        if (
            method in JOIN_OPS
            and self.policy.snapshots.checkpoint.before_joins
            and self.level.rank >= RecordingLevel.SELECTIVE.rank
        ):
            for pid in inputs:
                pdf = self._frames.get(pid)
                if pdf is not None:
                    self._policy_snapshot(
                        TrackedDataFrame(pdf, self, pid),
                        f"{self._nodes[pid].name}__before_join",
                        SnapshotKind.FULL,
                        SnapshotRole.CHECKPOINT,
                    )
        if (
            method in AGGREGATE_OPS
            and self.policy.snapshots.checkpoint.after_aggregations
            and self.level.rank >= RecordingLevel.SELECTIVE.rank
        ):
            self._policy_snapshot(out, f"{node.name}__checkpoint", SnapshotKind.FULL, SnapshotRole.CHECKPOINT)
        self._on_named(out, node)
        return out

    def _group(
        self, tracked: TrackedDataFrame, method: str, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> TrackedGroupedData:
        self._require_open()
        gd = getattr(tracked.df, method)(*unwrap(args), **unwrap(kwargs))
        enc, issues, _ = self._encode_only(args, kwargs, [tracked])
        return TrackedGroupedData(self, tracked, gd, {"method": method, **enc}, issues)

    def _aggregate(
        self, grouped: TrackedGroupedData, method: str, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> Any:
        self._require_open()
        real = getattr(grouped._gd, method)(*unwrap(args), **unwrap(kwargs))
        parent = grouped._parent
        if not self._budget_ok():
            return real
        inputs = [parent.node_id]
        enc, issues, needs_registered = encode_call(args, kwargs, self._resolver(inputs), self.registry)
        all_issues = grouped._issues + issues
        params = {"group": grouped._group, "pivot": grouped._pivot, "agg": {"method": method, **enc}}
        display = display_call(grouped._group["method"], grouped._group)
        if grouped._pivot:
            display += "." + display_call("pivot", grouped._pivot)
        display += "." + display_call(method, enc)
        node = self._add_node(
            kind=NodeKind.TRANSFORMATION,
            op="grouped",
            parents=inputs,
            params=params,
            df=real,
            replay=Replayability(
                replayable=not all_issues, reasons=all_issues, level="registered" if needs_registered else "strict"
            ),
            determinism=Determinism.DEPENDS,
            display=display[:500],
            labels=self._udf_labels(params),
        )
        out = self._wrap(real, node)
        if self.policy.snapshots.checkpoint.after_aggregations and self.level.rank >= RecordingLevel.SELECTIVE.rank:
            self._policy_snapshot(out, f"{node.name}__checkpoint", SnapshotKind.FULL, SnapshotRole.CHECKPOINT)
        self._on_named(out, node)
        return out

    def _udf_labels(self, encoded: Any) -> dict[str, Any]:
        names = self.registry.udf_names()
        if not names:
            return {}
        from .params import iter_texts

        used: set[str] = set()
        for text in iter_texts(encoded):
            used.update(m for m in re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*\(", text) if m in names)
        refs = []
        for name in sorted(used):
            entry = self.registry.get(name)
            refs.append({"name": entry.name, "version": entry.version, "fingerprint": entry.fingerprint})
            self._functions_used[f"{entry.name}@{entry.version}"] = entry.describe()
        return {"udfs": refs} if refs else {}

    def _identity(
        self, parent: TrackedDataFrame, op: str, name: str, labels: dict[str, Any] | None = None
    ) -> TrackedDataFrame:
        """A step that returns its input unchanged (replay of cache hints and native checkpoints)."""
        node = self._add_node(
            kind=NodeKind.TRANSFORMATION,
            op=op,
            parents=[parent.node_id],
            params={"args": [], "kwargs": {}, "identity": True},
            df=parent.df,
            replay=Replayability(replayable=True, reasons=[]),
            determinism=Determinism.DETERMINISTIC,
            display=f"{op}() [identity on replay]",
            name=name,
            labels=labels,
        )
        return self._wrap(parent.df, node)

    def _passthrough(self, tracked: TrackedDataFrame, method: str, attr: Callable[..., Any]) -> Callable[..., Any]:
        def call(*args: Any, **kwargs: Any) -> Any:
            result = attr(*unwrap(args), **unwrap(kwargs))
            if is_spark_dataframe(result):
                return self._untracked_result(tracked, method, result, args, kwargs)
            if isinstance(result, list) and result and all(is_spark_dataframe(r) for r in result):
                return [
                    self._untracked_result(tracked, f"{method}[{i}]", r, args, kwargs) for i, r in enumerate(result)
                ]
            return result

        return call

    def _untracked_result(
        self, tracked: TrackedDataFrame, method: str, result: Any, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> Any:
        if self._closed or not self._budget_ok():
            return result
        self._untracked += 1
        inputs = [tracked.node_id]
        try:
            enc, _issues, _ = encode_call(args, kwargs, self._resolver(inputs), self.registry)
        except RecordingError:
            raise
        except Exception:  # noqa: BLE001 - display only
            enc = {"args": [], "kwargs": {}}
        node = self._add_node(
            kind=NodeKind.TRANSFORMATION,
            op=f"untracked:{method}",
            parents=inputs,
            params=enc,
            df=result,
            replay=Replayability(replayable=False, reasons=[f"{method} is not in the replayable operation catalog"]),
            display=display_call(method, enc),
        )
        self._event("operation.untracked", node_id=node.node_id, data={"method": method})
        out = self._wrap(result, node)
        self._on_named(out, node)
        return out

    def _register_view(self, tracked: TrackedDataFrame, method: str, view: str) -> None:
        getattr(tracked.df, method)(view)
        self._views[view] = tracked.node_id
        self._event("view.registered", node_id=tracked.node_id, data={"view": view, "method": method})

    # ------------------------------------------------------------------ functions & SQL
    def apply(
        self, func: Callable[..., Any] | str, *inputs: Any, name: str | None = None, **kwargs: Any
    ) -> TrackedDataFrame:
        """Apply a (preferably registered) function to tracked inputs as one recorded step."""
        frames = [i if isinstance(i, TrackedDataFrame) else self.track(i) for i in inputs]
        return self._apply_function(func, frames, (), kwargs, name=name)

    def _apply_function(
        self,
        func: Callable[..., Any] | str,
        frames: list[TrackedDataFrame],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        *,
        name: str | None,
    ) -> TrackedDataFrame:
        self._require_open()
        entry = self.registry.get(func) if isinstance(func, str) else self.registry.lookup_callable(func)
        fn = entry.func if entry is not None else func
        if not callable(fn):
            raise RecordingError(f"{func!r} is not callable")
        if self.breakpoints and entry is not None:
            self._fire("function", entry.name, "before", None, [f.df for f in frames])
        inputs = [f.node_id for f in frames]
        resolver = self._resolver(inputs)
        enc = Encoder(resolver, self.registry)
        encoded_args = [enc.encode(a) for a in args]
        encoded_kwargs = {k: enc.encode(v) for k, v in kwargs.items()}
        result = fn(*[f.df for f in frames], *unwrap(args), **unwrap(kwargs))
        if isinstance(result, TrackedDataFrame):
            result = result.df
        if not is_spark_dataframe(result):
            raise RecordingError(
                f"function {getattr(fn, '__name__', fn)} must return a DataFrame, got {type(result).__name__}"
            )
        issues = list(enc.issues)
        if entry is None:
            issues.insert(0, f"function {getattr(fn, '__qualname__', fn)} is not registered; replay cannot call it")
            fref: dict[str, Any] = {
                "name": getattr(fn, "__name__", "anonymous"),
                "qualname": getattr(fn, "__qualname__", None),
                "registered": False,
            }
            determinism = Determinism.UNKNOWN
        else:
            fref = {
                "name": entry.name,
                "version": entry.version,
                "qualname": entry.qualname,
                "module": entry.module,
                "fingerprint": entry.fingerprint,
                "registered": True,
            }
            self._functions_used[f"{entry.name}@{entry.version}"] = entry.describe()
            determinism = (
                Determinism.UNKNOWN
                if entry.deterministic is None
                else (Determinism.DETERMINISTIC if entry.deterministic else Determinism.NONDETERMINISTIC)
            )
        if not self._budget_ok():
            return result  # type: ignore[no-any-return]
        node = self._add_node(
            kind=NodeKind.FUNCTION,
            op="function",
            parents=inputs,
            params={"function": fref, "args": encoded_args, "kwargs": encoded_kwargs},
            df=result,
            replay=Replayability(replayable=not issues, reasons=issues, level="registered"),
            determinism=determinism,
            display=f"{fref['name']}({', '.join(self._nodes[i].name for i in inputs)})",
            name=name,
        )
        out = self._wrap(result, node)
        if self.breakpoints and entry is not None:
            self._fire("function", entry.name, "after", node, [result])
        self._on_named(out, node)
        return out

    def sql(
        self,
        query: str,
        *,
        name: str | None = None,
        views: dict[str, Any] | None = None,
        args: dict[str, Any] | list[Any] | None = None,
    ) -> TrackedDataFrame:
        """Run Spark SQL over tracked temporary views as one recorded step.

        Views come from ``views=`` (registered as temporary views now) and from earlier
        ``tracked.createOrReplaceTempView(...)`` calls. Statements that are not read-only are
        executed (it is your pipeline) and recorded as side-effecting actions; replay never
        re-runs them without separate authorization.
        """
        self._require_open()
        if self.spark is None:
            raise RecordingError("run.sql needs a Spark session")
        view_nodes: dict[str, str] = {}
        for vname, df in (views or {}).items():
            tracked = df if isinstance(df, TrackedDataFrame) else self.track(df, name=None)
            tracked.df.createOrReplaceTempView(vname)
            self._views[vname] = tracked.node_id
        cls = classify_sql(query)
        lowered = {t.lower(): t for t in cls.referenced_tables}
        view_nodes.update({v: n for v, n in self._views.items() if v.lower() in lowered or v.lower() in query.lower()})
        external = [t for t in cls.referenced_tables if t.lower() not in {v.lower() for v in self._views}]
        issues: list[str] = []
        if external:
            issues.append(f"query reads catalog tables that were not recorded as views: {', '.join(external)}")
        if not cls.read_only:
            issues.append(f"statement {cls.statement} is not read-only ({cls.category})")
        if not self.policy.privacy.store_sql_text:
            issues.append("SQL text was not stored (privacy.store_sql_text=false)")
        started = time.perf_counter()
        result = self.spark.sql(query, args=args) if args else self.spark.sql(query)
        inputs = list(dict.fromkeys(view_nodes.values()))
        enc_args = Encoder(self._resolver(inputs), self.registry).encode(args) if args is not None else None
        params = {
            "query": query if self.policy.privacy.store_sql_text else None,
            "fingerprint": sql_fingerprint(query),
            "args": enc_args,
            "views": {v: inputs.index(n) for v, n in view_nodes.items()},
            "classification": {"category": cls.category, "statement": cls.statement, "tables": cls.referenced_tables},
            "external_tables": external,
        }
        node = self._add_node(
            kind=NodeKind.SQL,
            op="sql",
            parents=inputs,
            params=params,
            df=result if cls.read_only else None,
            replay=Replayability(replayable=not issues, reasons=issues),
            determinism=Determinism.DEPENDS,
            display=redact_text(" ".join(query.split()))[:300],
            name=name,
        )
        if not cls.read_only:
            self._action_counter += 1
            action = ActionRecord(
                run_id=self.run_id,
                action_id=f"a{self._action_counter:04d}",
                node_id=node.node_id,
                op=f"sql.{cls.statement.lower()}",
                side_effect=cls.side_effect if cls.side_effect != SideEffect.NONE else SideEffect.UNKNOWN,
                status="succeeded",
                started_at=now_iso(),
                ended_at=now_iso(),
                duration_ms=(time.perf_counter() - started) * 1000,
                destination=", ".join(cls.referenced_tables) or None,
            )
            self.repo.store.put_action(action)
            self._event(
                "action.finished",
                node_id=node.node_id,
                action_id=action.action_id,
                data={"op": action.op, "side_effect": action.side_effect.value},
            )
        out = self._wrap(result, node)
        self._on_named(out, node)
        return out

    # ------------------------------------------------------------------ sources
    def track(
        self, df: Any, name: str | None = None, *, snapshot: bool | str = False, source: dict[str, Any] | None = None
    ) -> TrackedDataFrame:
        """Start tracking a DataFrame (an input) or name an already tracked one.

        ``snapshot=True`` captures every row of the input into the repository, which makes it
        an ``immutable_captured_snapshot`` source and lets replays start from it. ``source``
        optionally describes how to re-read it (format, path, options, version).
        """
        self._require_open()
        if isinstance(df, TrackedDataFrame):
            if df.session is not self:
                raise RecordingError("this DataFrame is tracked by another recording session")
            if name:
                df.named(name)
            if snapshot:
                self.snapshot(
                    df, name or df.name, kind="full" if snapshot is True else str(snapshot), role=SnapshotRole.SOURCE
                )
            return df
        if not is_spark_dataframe(df):
            raise RecordingError(f"run.track expects a PySpark DataFrame, got {type(df).__name__}")
        if self.spark is None:
            try:
                self.spark = df.sparkSession
            except Exception:  # noqa: BLE001
                pass
        files, truncated, location = describe_dataframe(
            df,
            capture_files=self.policy.recording.capture_source_files,
            max_files=self.policy.recording.max_source_files,
        )
        reader = None
        redacted: list[str] = []
        version = None
        repro = SourceReproducibility.MUTABLE if files else SourceReproducibility.UNKNOWN
        if source:
            safe_opts, redacted = split_options(source.get("options"))
            reader = {k: v for k, v in source.items() if k in ("format", "path", "table", "schema")}
            reader["options"] = safe_opts
            version = source.get("version")
            repro = classify_reader(reader.get("format"), safe_opts, version)
        node = self._add_node(
            kind=NodeKind.SOURCE,
            op="input",
            parents=[],
            params={
                "origin": "dataframe" if files else "in_memory_or_unknown",
                "location": location,
                "reader": reader,
                "version": version,
            },
            df=df,
            replay=Replayability(
                replayable=reader is not None,
                reasons=[]
                if reader is not None
                else ["no re-read descriptor; replay needs a captured snapshot or a replacement input"],
            ),
            display=f"input {location or '(in-memory)'}",
            name=name,
        )
        self.repo.store.put_source(
            SourceInfo(
                run_id=self.run_id,
                node_id=node.node_id,
                name=node.name,
                format=(reader or {}).get("format"),
                location=location or (reader or {}).get("path"),
                reproducibility=repro,
                rereadable=reader is not None,
                reader=reader,
                redacted_options=redacted,
                files=files,
                files_truncated=truncated,
                version=version,
            )
        )
        out = self._wrap(df, node)
        if snapshot:
            self.snapshot(out, node.name, kind="full" if snapshot is True else str(snapshot), role=SnapshotRole.SOURCE)
        self._on_named(out, node)
        return out

    def source(
        self,
        name: str,
        *,
        format: str,
        path: str | None = None,
        table: str | None = None,
        options: dict[str, Any] | None = None,
        schema: Any = None,
        version: dict[str, Any] | int | None = None,
        snapshot: bool | str = False,
    ) -> TrackedDataFrame:
        """Read a source through the recorder so it can be re-read (or pinned) at replay time.

        Delta sources are pinned to the latest committed version (read from ``_delta_log``)
        unless ``version`` is given. Credentials in ``options`` are used for this read but
        never stored.
        """
        self._require_open()
        if self.spark is None:
            raise RecordingError("run.source needs a Spark session")
        if (path is None) == (table is None):
            raise RecordingError("pass exactly one of path= or table=")
        reader = self.spark.read.format(format)
        if options:
            reader = reader.options(**options)
        schema_text = None
        if schema is not None:
            reader = reader.schema(schema)
            schema_text = schema if isinstance(schema, str) else schema.json()
        pinned: dict[str, Any] | None = None
        fmt = format.lower()
        if isinstance(version, int):
            version = {"versionAsOf": version}
        if fmt == "delta" and version is None and path:
            latest = latest_delta_version(path)
            if latest is not None:
                version = {"versionAsOf": latest, "pinned_automatically": True}
        if version:
            pinned = dict(version)
            for key in ("versionAsOf", "timestampAsOf", "snapshot-id", "as-of-timestamp"):
                if key in version:
                    reader = reader.option(key, version[key])
        if fmt == "kafka" and options and all(k in options for k in ("startingOffsets", "endingOffsets")):
            if str(options["startingOffsets"]).strip().startswith("{") and str(
                options["endingOffsets"]
            ).strip().startswith("{"):
                pinned = {"startingOffsets": options["startingOffsets"], "endingOffsets": options["endingOffsets"]}
        df = reader.load(path) if path else reader.table(table)
        safe_opts, redacted = split_options(options)
        descriptor = {"format": format, "path": path, "table": table, "options": safe_opts, "schema": schema_text}
        files, truncated, location = describe_dataframe(
            df,
            capture_files=self.policy.recording.capture_source_files,
            max_files=self.policy.recording.max_source_files,
        )
        repro = classify_reader(format, safe_opts, pinned)
        node = self._add_node(
            kind=NodeKind.SOURCE,
            op="input",
            parents=[],
            params={
                "origin": "reader",
                "reader": descriptor,
                "version": pinned,
                "location": redact_text(path or table or ""),
            },
            df=df,
            replay=Replayability(replayable=True, reasons=[]),
            display=f"read {format} {redact_text(path or table or '')}",
            name=name,
        )
        self.repo.store.put_source(
            SourceInfo(
                run_id=self.run_id,
                node_id=node.node_id,
                name=node.name,
                format=format,
                location=redact_text(path or table or "") or location,
                reproducibility=repro,
                rereadable=True,
                reader=descriptor,
                redacted_options=redacted,
                files=files,
                files_truncated=truncated,
                version=pinned,
                notes=["credentials in reader options were not stored; supply them again for a re-read"]
                if redacted
                else [],
            )
        )
        out = self._wrap(df, node)
        if snapshot:
            self.snapshot(out, name, kind="full" if snapshot is True else str(snapshot), role=SnapshotRole.SOURCE)
        self._on_named(out, node)
        return out

    # ------------------------------------------------------------------ snapshots & checkpoints
    def snapshot(
        self,
        df: Any,
        name: str,
        *,
        kind: str = "full",
        role: SnapshotRole | str = SnapshotRole.SNAPSHOT,
        sample_rows: int | None = None,
        statistics: bool | None = None,
        fingerprint: bool | None = None,
        external_ref: dict[str, Any] | None = None,
        dataset: str | None = None,
        description: str | None = None,
    ) -> SnapshotInfo:
        """Capture a dataset at this point of the pipeline.

        ``full`` writes every row (a Spark job) and supports exact replay; ``sample`` writes a
        bounded subset for inspection only; ``statistics`` and ``fingerprint`` run one
        aggregation job; ``schema`` and ``metadata`` start no job. Under the ``metadata`` and
        ``lightweight`` recording levels materializing kinds are downgraded to ``schema`` and
        the downgrade is recorded.
        """
        self._require_open()
        validate_name(name, "snapshot name")
        tracked = df if isinstance(df, TrackedDataFrame) else self.track(df)
        role = SnapshotRole(role)
        snap_kind = SnapshotKind(kind)
        node = self._nodes[tracked.node_id]
        if self.repo.store.find_snapshot(self.run_id, name) is not None:
            raise RecordingError(f"snapshot name {name!r} is already used in run {self.run_id}")
        notes: list[str] = []
        if (
            snap_kind in (SnapshotKind.FULL, SnapshotKind.SAMPLE, SnapshotKind.STATISTICS, SnapshotKind.FINGERPRINT)
            and self.level.rank < RecordingLevel.SELECTIVE.rank
        ):
            notes.append(
                f"requested {snap_kind.value} snapshot downgraded to schema (recording level {self.level.value})"
            )
            snap_kind = SnapshotKind.SCHEMA
        plan_text, plan_fps, adaptive = self._plan(tracked.df, boundary=True)
        if plan_text and "plan_object" not in node.labels:
            node.labels["plan_object"] = self.repo.objects.put_bytes(plan_text.encode("utf-8"))
            node.labels["plan_fingerprints"] = plan_fps
            node.labels["adaptive"] = adaptive
            node.plan_fingerprint = plan_fps.get("analyzed")
            self.repo.store.put_node(node)
        self._event(
            "snapshot.started", node_id=node.node_id, data={"name": name, "kind": snap_kind.value, "role": role.value}
        )
        started = time.perf_counter()
        try:
            info = self.snapshots.create(
                tracked.df,
                run_id=self.run_id,
                node_id=node.node_id,
                name=name,
                kind=snap_kind,
                role=role,
                schema_json=node.schema_json,
                sample_rows=sample_rows,
                statistics=statistics,
                fingerprint=fingerprint,
                sensitive_columns=self.policy.sensitive_columns,
                external_ref=external_ref,
            )
        except (SnapshotError, BudgetExceededError) as exc:
            self._snapshot_problems.append(f"{name}: {exc}")
            self._event(
                "snapshot.failed", node_id=node.node_id, data={"name": name, "error": str(exc)[:1000]}, force=True
            )
            raise
        if notes or description:
            info.notes = [*notes, *info.notes, *([description] if description else [])]
            self.repo.store.put_snapshot(info)
        self._event(
            "snapshot.completed",
            node_id=node.node_id,
            data={
                "snapshot_id": info.snapshot_id,
                "name": name,
                "kind": info.kind.value,
                "rows": info.row_count,
                "bytes": info.bytes,
                "seconds": round(time.perf_counter() - started, 4),
                "deduplicated": bool(info.data_ref and info.data_ref != info.snapshot_id),
            },
        )
        if info.kind == SnapshotKind.FULL and role == SnapshotRole.SOURCE:
            for src in self.repo.store.list_sources(self.run_id):
                if src.node_id == node.node_id:
                    src.reproducibility = SourceReproducibility.CAPTURED
                    src.notes.append(f"rows captured in snapshot {info.snapshot_id}")
                    self.repo.store.put_source(src)
        if info.kind in (SnapshotKind.FULL, SnapshotKind.EXTERNAL_VERSION):
            from ..datasets import register_version

            register_version(self.repo, dataset or name, info, pipeline=self.pipeline)
        if self.breakpoints and role == SnapshotRole.CHECKPOINT:
            self._fire("checkpoint", name, "after", node, [tracked.df], snapshot_info=info)
        return info

    def checkpoint(self, df: Any, name: str, *, kind: str = "full") -> TrackedDataFrame:
        """A replay checkpoint: a durable full snapshot usable as a replay and recovery boundary.

        This is not Spark's ``DataFrame.checkpoint()``: it is written into the replay
        repository with a manifest, survives the application, and keeps the lineage intact.
        """
        tracked = df if isinstance(df, TrackedDataFrame) else self.track(df)
        self.snapshot(tracked, name, kind=kind, role=SnapshotRole.CHECKPOINT)
        return tracked

    @contextlib.contextmanager
    def stage(self, name: str) -> Iterator[None]:
        """Group the steps defined inside the block into a named pipeline stage."""
        validate_name(name, "stage name")
        self._stage.append(name)
        self._event("stage.started", data={"stage": name})
        try:
            yield
        finally:
            self._stage.pop()
            self._event("stage.finished", data={"stage": name})
        if self.policy.snapshots.checkpoint.every_named_stage and self.level.rank >= RecordingLevel.SELECTIVE.rank:
            last = [n for n in self._nodes.values() if n.stage == name]
            if last:
                tail = last[-1]
                df = self._frames.get(tail.node_id)
                if df is not None:
                    self._policy_snapshot(
                        TrackedDataFrame(df, self, tail.node_id),
                        f"{name}__stage_checkpoint",
                        SnapshotKind.FULL,
                        SnapshotRole.CHECKPOINT,
                    )

    # ------------------------------------------------------------------ actions
    def _action(self, tracked: TrackedDataFrame, op: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
        spec = ACTIONS[op]
        call = getattr(tracked.df, op)
        result = self._run_action(tracked, op, lambda: call(*unwrap(args), **unwrap(kwargs)), spec.side_effect)
        if spec.returns_dataframe and is_spark_dataframe(result):
            node = self._add_node(
                kind=NodeKind.TRANSFORMATION,
                op=op,
                parents=[tracked.node_id],
                params={"args": [], "kwargs": {}, "native_checkpoint": True},
                df=result,
                replay=Replayability(replayable=True, reasons=[], level="strict"),
                determinism=Determinism.DETERMINISTIC,
                display=f"{op}() [Spark native checkpoint; replayed as identity]",
            )
            return self._wrap(result, node)
        return result

    def _write(self, writer: TrackedWriter, op: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
        side = WRITER_TERMINALS[op]
        dest = (
            kwargs.get("path")
            or kwargs.get("name")
            or kwargs.get("tableName")
            or kwargs.get("table")
            or (args[0] if args else None)
        )
        if op == "jdbc":
            dest = kwargs.get("table") or (args[1] if len(args) > 1 else None)
        fmt = writer.write_format or (
            op if op in ("parquet", "csv", "json", "orc", "text", "jdbc") else kwargs.get("format")
        )
        mode = kwargs.get("mode") or writer.write_mode
        call = getattr(writer._writer, op)
        return self._run_action(
            writer._tracked,
            f"write.{op}",
            lambda: call(*args, **kwargs),
            side,
            destination=redact_text(str(dest)) if dest is not None else None,
            fmt=fmt,
            mode=str(mode) if mode else None,
            extra={"writer_config": writer.config},
        )

    def _run_action(
        self,
        tracked: TrackedDataFrame,
        op: str,
        func: Callable[[], Any],
        side_effect: SideEffect,
        *,
        destination: str | None = None,
        fmt: str | None = None,
        mode: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> Any:
        self._require_open()
        node = self._nodes.get(tracked.node_id)
        self._action_counter += 1
        action_id = f"a{self._action_counter:04d}"
        record = ActionRecord(
            run_id=self.run_id,
            action_id=action_id,
            node_id=tracked.node_id,
            op=op,
            side_effect=side_effect,
            status="running",
            started_at=now_iso(),
            destination=destination,
            destination_format=fmt,
            write_mode=mode,
            result_meta=dict(extra or {}),
        )
        if (
            self.level != RecordingLevel.METADATA
            and self.policy.recording.capture_execution_plans
            and node is not None
            and "plan_object" not in node.labels
        ):
            plan_text, plan_fps, adaptive = self._plan(tracked.df, boundary=True)
            if plan_text:
                node.labels["plan_object"] = self.repo.objects.put_bytes(plan_text.encode("utf-8"))
                node.labels["plan_fingerprints"] = plan_fps
                node.labels["adaptive"] = adaptive
                node.plan_fingerprint = plan_fps.get("analyzed")
                self.repo.store.put_node(node)
        self.repo.store.put_action(record)
        self._event(
            "action.started",
            node_id=tracked.node_id,
            action_id=action_id,
            data={"op": op, "side_effect": side_effect.value},
        )
        if self.breakpoints:
            self._fire("action", op, "before", node, [tracked.df])
        spark = self.spark
        if spark is None:
            try:
                spark = tracked.df.sparkSession
            except Exception:  # noqa: BLE001
                spark = None
        group = (
            _JobGroup(spark, f"wsr:{self.run_id}:{action_id}", f"sparkreplay {self.pipeline} {op}")
            if spark is not None and self.policy.recording.capture_runtime_metrics
            else None
        )
        t0 = time.perf_counter()
        try:
            if group is not None:
                with group:
                    result = func()
            else:
                result = func()
        except BaseException as exc:
            record.status = "failed"
            record.error = redact_text(f"{type(exc).__name__}: {exc}")[:4000]
            record.ended_at = now_iso()
            record.duration_ms = (time.perf_counter() - t0) * 1000
            if group is not None:
                record.job_ids, record.stage_summary = group.job_summary()
            self.repo.store.put_action(record)
            self._event(
                "action.failed",
                node_id=tracked.node_id,
                action_id=action_id,
                data={"op": op, "error": record.error[:1000], "signature": failure_signature(exc)},
                force=True,
            )
            raise
        record.status = "succeeded"
        record.ended_at = now_iso()
        record.duration_ms = (time.perf_counter() - t0) * 1000
        if group is not None:
            record.job_ids, record.stage_summary = group.job_summary()
        record.result_meta.update(_result_meta(op, result))
        self.repo.store.put_action(record)
        self._event(
            "action.finished",
            node_id=tracked.node_id,
            action_id=action_id,
            data={
                "op": op,
                "ms": round(record.duration_ms, 3),
                "jobs": record.job_ids,
                "side_effect": side_effect.value,
            },
        )
        if self.breakpoints:
            self._fire("action", op, "after", node, [tracked.df])
        return result

    # ------------------------------------------------------------------ breakpoints
    def _fire(
        self,
        kind: str,
        name: str | None,
        position: str,
        node: Node | None,
        frames: list[Any],
        *,
        snapshot_info: SnapshotInfo | None = None,
    ) -> None:
        for bp in self.breakpoints.candidates(pipeline=self.pipeline, kind=kind, name=name, position=position):
            reason = f"{position} {kind} {name}"
            if bp.on_schema_change:
                if node is None or not self._schema_changed(node, bp.baseline_run):
                    continue
                reason = f"schema of {node.name} differs from the baseline"
            if bp.condition:
                pred = self.registry.get(bp.condition)
                value = bool(pred.func(frames[0])) if frames else False
                if value != bp.fire_when:
                    continue
                reason += f"; predicate {bp.condition} returned {value}"
            hit = make_hit(
                bp, self.run_id, node.node_id if node else None, node.name if node else name, position, reason, frames
            )
            if bp.snapshot and node is not None and frames:
                kind_s = "full" if bp.snapshot is True else str(bp.snapshot)
                snap_name = f"bp_{bp.id}_{node.name}_{position}_{bp.hits + 1}"
                try:
                    target = TrackedDataFrame(
                        frames[0],
                        self,
                        node.node_id if position == "after" else (node.parents[0] if node.parents else node.node_id),
                    )
                    hit.snapshot = self.snapshot(target, snap_name, kind=kind_s, role=SnapshotRole.BREAKPOINT)
                except (SnapshotError, BudgetExceededError) as exc:
                    self._snapshot_problems.append(f"{snap_name}: {exc}")
            self._event("breakpoint.hit", node_id=node.node_id if node else None, data=hit.describe(), force=True)
            self.breakpoints.record(hit, bp)

    def _schema_changed(self, node: Node, baseline: str | None) -> bool:
        if not node.schema_fingerprint:
            return False
        if baseline:
            try:
                base_node = self.repo.store.get_node(self.repo.resolve_run(baseline), node.name)
            except Exception:  # noqa: BLE001 - no baseline step of that name
                return False
            return base_node.schema_fingerprint is not None and base_node.schema_fingerprint != node.schema_fingerprint
        return any(
            self._nodes[p].schema_fingerprint not in (None, node.schema_fingerprint)
            for p in node.parents
            if p in self._nodes
        )

    # ------------------------------------------------------------------ parameters & substitutions
    def param(self, name: str, value: Any = None) -> Any:
        """Record a pipeline parameter. During a replay the recorded value is returned instead."""
        if name in self.substitutions:
            value = self.substitutions[name]
        self.params[name] = value
        self._event(
            "parameter.recorded",
            data={
                "name": name,
                "value": value if isinstance(value, (str, int, float, bool, type(None))) else repr(value)[:200],
            },
        )
        return value

    def now(self, name: str = "now") -> datetime:
        """The current UTC time, recorded; a replay of this run gets the recorded time back."""
        key = f"time:{name}"
        if key in self.substitutions:
            value = datetime.fromisoformat(str(self.substitutions[key]))
        else:
            value = datetime.now(timezone.utc)
        self.params[key] = value.isoformat()
        self._event("parameter.recorded", data={"name": key, "value": value.isoformat()})
        return value

    def seed(self, name: str = "seed") -> int:
        """A random seed, recorded; a replay of this run gets the recorded seed back."""
        key = f"seed:{name}"
        if key in self.substitutions:
            value = int(self.substitutions[key])
        else:
            value = int.from_bytes(os.urandom(4), "big") & 0x7FFFFFFF
        self.params[key] = value
        self._event("parameter.recorded", data={"name": key, "value": value})
        return value

    def annotate(self, text: str, author: str | None = None) -> None:
        self.repo.store.add_annotation("run", self.run_id, text, author)

    def event(self, kind: str, **data: Any) -> None:
        """Record a user event on the timeline (``user.<kind>``)."""
        self._event(
            f"user.{kind}",
            data={
                k: (v if isinstance(v, (str, int, float, bool, type(None))) else repr(v)[:500]) for k, v in data.items()
            },
            origin=EventOrigin.USER,
        )

    # ------------------------------------------------------------------ automatic snapshots & coverage
    def _auto_snapshots(self) -> None:
        if self.level != RecordingLevel.FULL or self.policy.snapshots.strategy == "explicit":
            return
        existing = {s.node_id for s in self.repo.store.list_snapshots(self.run_id) if s.kind == SnapshotKind.FULL}
        for node in list(self._nodes.values()):
            if node.node_id in existing or (node.kind == NodeKind.SOURCE and node.node_id not in self._frames):
                continue
            if self.policy.snapshots.strategy == "named" and not node.explicit_name:
                continue
            df = self._frames.get(node.node_id)
            if df is None:
                continue
            reason = self.snapshots.check_count_budget(self.run_id) or self.snapshots.check_storage_budget()
            if reason:
                self._budget_notes.append(f"automatic snapshots stopped: {reason}")
                self.snapshots.record_skipped(
                    self.run_id,
                    node.node_id,
                    f"{node.name}__auto",
                    SnapshotKind.FULL,
                    SnapshotRole.AUTO,
                    reason,
                    node.schema_json,
                )
                break
            try:
                self.snapshot(
                    TrackedDataFrame(df, self, node.node_id), f"{node.name}__auto", kind="full", role=SnapshotRole.AUTO
                )
            except (SnapshotError, BudgetExceededError) as exc:
                self._snapshot_problems.append(f"{node.name}__auto: {exc}")

    def coverage(self) -> dict[str, Any]:
        nodes = list(self._nodes.values())
        snaps = self.repo.store.list_snapshots(self.run_id)
        by_kind: dict[str, int] = {}
        by_status: dict[str, int] = {}
        for s in snaps:
            by_kind[s.kind.value] = by_kind.get(s.kind.value, 0) + 1
            by_status[s.status.value] = by_status.get(s.status.value, 0) + 1
        sources = self.repo.store.list_sources(self.run_id)
        repro: dict[str, int] = {}
        for src in sources:
            repro[src.reproducibility.value] = repro.get(src.reproducibility.value, 0) + 1
        actions = self.repo.store.list_actions(self.run_id)
        snapshotted_nodes = {s.node_id for s in snaps if s.is_exact}
        return {
            "level": self.level.value,
            "nodes": len(nodes),
            "nodes_with_schema": sum(1 for n in nodes if n.schema_json),
            "nodes_with_plan": sum(1 for n in nodes if n.plan_fingerprint),
            "replayable_nodes": sum(1 for n in nodes if n.replay.replayable),
            "untracked_operations": self._untracked,
            "nodes_with_exact_snapshot": len(snapshotted_nodes),
            "snapshots_by_kind": by_kind,
            "snapshots_by_status": by_status,
            "sources": len(sources),
            "sources_by_reproducibility": repro,
            "actions": len(actions),
            "side_effecting_actions": sum(
                1
                for a in actions
                if a.side_effect in (SideEffect.EXTERNAL_WRITE, SideEffect.CATALOG_WRITE, SideEffect.USER_CODE)
            ),
            "failed_actions": sum(1 for a in actions if a.status == "failed"),
            "events": self._events,
            "truncated": self._truncated,
            "budget_notes": self._budget_notes,
            "snapshot_problems": self._snapshot_problems,
            "runtime_metrics": "per action (Spark status tracker); not per transformation",
        }


def _has_seed(args: tuple[Any, ...], kwargs: dict[str, Any], *, position: int) -> bool:
    if "seed" in kwargs and kwargs["seed"] is not None:
        return True
    # sample(withReplacement, fraction, seed) / sample(fraction, seed)
    if len(args) > position and args[position] is not None:
        return True
    return len(args) == 2 and isinstance(args[0], float) and isinstance(args[1], int)


def _result_meta(op: str, result: Any) -> dict[str, Any]:
    if op in ("count",) and isinstance(result, int):
        return {"value": result}
    if op == "isEmpty" and isinstance(result, bool):
        return {"value": result}
    if op in ("collect", "take", "tail", "head") and isinstance(result, list):
        return {"rows": len(result)}
    if op == "toPandas":
        try:
            return {"rows": len(result), "columns": len(result.columns)}
        except Exception:  # noqa: BLE001
            return {}
    return {}
