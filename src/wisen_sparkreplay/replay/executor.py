"""Replay execution.

A replay runs in an isolated Spark session (``spark.newSession()``: separate temporary views
and SQL settings, same cluster) with the recorded result-affecting SQL settings applied. It is
recorded as a new run (kind ``replay``, ``recovery`` or ``branch``) whose parent is the
original, so every replay leaves the same kind of evidence as a recording. Results are written
only into the replay repository; original artifacts and production locations are never
written. Side-effecting actions of the original run are not re-executed; with
``replay_writes="isolated"`` their inputs are captured as output snapshots of the replay run.
"""

from __future__ import annotations

import copy
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from rich.console import Console
from rich.table import Table

from ..config import ReplayPolicy
from ..environment import SEMANTIC_SQL_CONF
from ..exceptions import (
    ApprovalRequiredError,
    ReplayCancelledError,
    ReplayError,
    SparkUnavailableError,
    UnsupportedReplayError,
)
from ..ids import new_id
from ..models import (
    EnvironmentManifest,
    RecordingLevel,
    ReplayCapability,
    RunKind,
    RunStatus,
    SnapshotInfo,
    SnapshotKind,
    SnapshotRole,
    SnapshotStatus,
)
from ..operations import GROUPING_METHODS, TRANSFORMATIONS
from ..recording.breakpoints import BreakpointManager
from ..recording.params import decode
from ..recording.session import RecordingSession, _JobGroup
from ..recording.tracked import TrackedDataFrame
from ..utils.timeutil import now_iso
from .planner import ReplayMode, ReplayPlan, StepPlan

if TYPE_CHECKING:
    from ..functions import FunctionRegistry
    from ..repository import Repository
    from ..validation import ValidationResult

log = logging.getLogger("wisen_sparkreplay.replay")


class CancellationToken:
    def __init__(self) -> None:
        self._event = threading.Event()
        self.reason: str | None = None

    def cancel(self, reason: str = "cancelled by caller") -> None:
        self.reason = reason
        self._event.set()

    @property
    def cancelled(self) -> bool:
        return self._event.is_set()

    def check(self) -> None:
        if self.cancelled:
            raise ReplayCancelledError(self.reason or "cancelled")


@dataclass
class ReplayResult:
    status: str  # completed | partial | failed | unsupported | requires_approval | cancelled | planned | metadata_reconstructed
    original_run: str
    plan: ReplayPlan
    run_id: str | None = None
    mode: str = "strict"
    steps: list[dict[str, Any]] = field(default_factory=list)
    snapshots: list[str] = field(default_factory=list)
    reused_targets: list[str] = field(default_factory=list)
    deviations: list[str] = field(default_factory=list)
    skipped_side_effects: list[dict[str, Any]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    duration_s: float | None = None
    validation: ValidationResult | None = None
    reconstructed: dict[str, Any] = field(default_factory=dict)

    @property
    def id(self) -> str | None:
        return self.run_id

    @property
    def ok(self) -> bool:
        return self.status in ("completed", "metadata_reconstructed", "planned")

    def raise_for_status(self) -> ReplayResult:
        if self.status == "unsupported":
            raise UnsupportedReplayError(
                f"replay of {self.original_run} is not supported in {self.mode} mode", self.plan.blocked
            )
        if self.status == "requires_approval":
            raise ApprovalRequiredError("replay needs approval: " + "; ".join(self.plan.approval_reasons))
        if self.status not in ("completed", "metadata_reconstructed", "planned"):
            raise ReplayError(
                f"replay {self.run_id or ''} ended with status {self.status}: {'; '.join(self.errors[:3])}"
            )
        return self

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "original_run": self.original_run,
            "replay_run": self.run_id,
            "mode": self.mode,
            "steps": self.steps,
            "snapshots": self.snapshots,
            "reused_targets": self.reused_targets,
            "deviations": self.deviations,
            "skipped_side_effects": self.skipped_side_effects,
            "errors": self.errors,
            "duration_s": self.duration_s,
            "plan": self.plan.as_dict(),
            "validation": self.validation.as_dict() if self.validation else None,
            "reconstructed": self.reconstructed,
        }

    def summary(self, console: Console | None = None) -> None:
        c = console or Console()
        c.print(
            f"[bold]Replay of {self.original_run}[/] -> {self.run_id or '(not executed)'}: [bold]{self.status}[/] (mode {self.mode})"
        )
        if self.steps:
            t = Table("step", "strategy", "result")
            for s in self.steps:
                t.add_row(s["name"], s["strategy"], s.get("result", ""))
            c.print(t)
        if self.reused_targets:
            c.print(
                "targets reused from history (not recomputed, not evidence of reproduction): "
                + ", ".join(self.reused_targets)
            )
        for label, items in (
            ("blocked", self.plan.blocked if self.status == "unsupported" else []),
            ("deviations", self.deviations),
            ("errors", self.errors),
        ):
            if items:
                c.print(f"[bold]{label}:[/]")
                for item in items:
                    c.print(f"  - {item}")
        for se in self.skipped_side_effects:
            c.print(f"  side effect not re-executed: {se['op']} on {se['step']} ({se.get('destination')})")
        if self.validation is not None:
            c.print(f"validation: [bold]{self.validation.outcome.value}[/] ({self.validation.classification})")


def replay_policy(policy: ReplayPolicy) -> ReplayPolicy:
    """The policy a replay session records under: explicit snapshots only, no auto checkpoints."""
    p = copy.deepcopy(policy)
    p.recording.mode = RecordingLevel.SELECTIVE
    p.snapshots.strategy = "explicit"
    p.snapshots.checkpoint = type(p.snapshots.checkpoint)()
    p.transformations = {}
    return p


class ReplayExecutor:
    def __init__(self, repo: Repository, policy: ReplayPolicy, registry: FunctionRegistry, spark: Any) -> None:
        self.repo = repo
        self.policy = policy
        self.registry = registry
        self.spark = spark

    # ------------------------------------------------------------------ helpers
    def _session(self) -> tuple[Any, list[str]]:
        notes: list[str] = []
        if self.spark is None:
            raise SparkUnavailableError("this replay needs a Spark session: SparkReplay(spark=...)")
        if self.policy.replay.isolated_session:
            try:
                return self.spark.newSession(), notes
            except Exception as exc:  # noqa: BLE001 - Spark Connect sessions may not support it
                notes.append(f"isolated session unavailable ({type(exc).__name__}); the caller's session is used")
        return self.spark, notes

    def _apply_conf(self, session: Any, run_env: EnvironmentManifest | None, mode: ReplayMode) -> list[str]:
        notes: list[str] = []
        if run_env is None or not self.policy.replay.apply_recorded_sql_conf or mode == ReplayMode.METADATA_ONLY:
            return notes
        for key in SEMANTIC_SQL_CONF:
            value = run_env.sql_conf.get(key)
            if value is None:
                continue
            try:
                if session.conf.get(key, None) != value:
                    session.conf.set(key, value)
            except Exception as exc:  # noqa: BLE001 - static settings cannot change at runtime
                notes.append(f"recorded {key}={value} could not be applied ({type(exc).__name__})")
        return notes

    def _label(self, rec: RecordingSession, tracked: TrackedDataFrame, **labels: Any) -> None:
        node = rec.node(tracked.node_id)
        node.labels.update(labels)
        self.repo.store.put_node(node)

    # ------------------------------------------------------------------ execution
    def execute(
        self,
        plan: ReplayPlan,
        *,
        approved: bool = False,
        overrides: dict[str, Callable[..., Any]] | None = None,
        inputs: dict[str, Any] | None = None,
        source_options: dict[str, dict[str, Any]] | None = None,
        replay_writes: str = "skip",
        branch: str | None = None,
        kind: RunKind = RunKind.REPLAY,
        run_id: str | None = None,
        cancel: CancellationToken | None = None,
        progress: Callable[[int, int, StepPlan], None] | None = None,
        max_runtime_seconds: float | None = None,
        raise_on_unsupported: bool = False,
        continue_with: Callable[[RecordingSession, dict[str, TrackedDataFrame]], None] | None = None,
    ) -> ReplayResult:
        result = ReplayResult(status="planned", original_run=plan.run_id, plan=plan, mode=plan.mode.value)
        result.deviations = list(plan.deviations)
        result.skipped_side_effects = [s for s in plan.side_effects if s["plan"] == "not re-executed"]
        if plan.status == "unsupported":
            result.status = "unsupported"
            if raise_on_unsupported:
                result.raise_for_status()
            return result
        if plan.requires_approval and self.policy.replay.require_approval and not approved:
            result.status = "requires_approval"
            return result
        if plan.mode == ReplayMode.METADATA_ONLY:
            result.status = "metadata_reconstructed"
            result.reconstructed = {
                s.name: {
                    "op": s.op,
                    "parents": s.parents,
                    "schema": self.repo.store.get_node(plan.run_id, s.node_id).schema_json,
                }
                for s in plan.steps
            }
            return result
        overrides = dict(overrides or {})
        inputs = dict(inputs or {})
        cancel = cancel or CancellationToken()
        original = self.repo.store.get_run(plan.run_id)
        run_env = None
        if original.environment_hash:
            run_env = EnvironmentManifest.model_validate(self.repo.objects.get_json(original.environment_hash))
        session, notes = self._session()
        notes += self._apply_conf(session, run_env, plan.mode)
        result.deviations.extend(notes)
        try:
            self.registry.install(session)
        except Exception as exc:  # noqa: BLE001
            result.deviations.append(f"UDF registration in the replay session failed: {exc}")
        rid = run_id or new_id("replay" if kind == RunKind.REPLAY else kind.value)
        rec = RecordingSession(
            repo=self.repo,
            policy=replay_policy(self.policy),
            registry=self.registry,
            breakpoints=BreakpointManager(),
            spark=session,
            pipeline=plan.pipeline,
            run_id=rid,
            level=RecordingLevel.SELECTIVE,
            kind=kind,
            parent_run=plan.run_id,
            branch=branch,
            params={
                "replay_of": plan.run_id,
                "plan_id": plan.plan_id,
                "mode": plan.mode.value,
                "targets": None if plan.kind == "pipeline" else plan.targets,
                "substitutions": original.params,
            },
            substitutions=original.params,
            description=f"{kind.value} of {plan.run_id}",
        )
        result.run_id = rid
        budget = max_runtime_seconds or self.policy.replay.max_runtime_seconds
        group = _JobGroup(session, f"wsr-replay:{rid}", f"sparkreplay {kind.value} of {plan.run_id}")
        timer = threading.Timer(budget, lambda: self._timeout(cancel, group, budget))
        timer.daemon = True
        t0 = time.perf_counter()
        frames: dict[str, TrackedDataFrame] = {}
        orig_snaps = self.repo.store.list_snapshots(plan.run_id)
        try:
            rec.start()
            timer.start()
            with group:
                total = len(plan.steps)
                for i, step in enumerate(plan.steps):
                    cancel.check()
                    if progress:
                        progress(i, total, step)
                    frame = self._run_step(
                        rec, session, step, frames, overrides, inputs, source_options or {}, orig_snaps, result
                    )
                    if frame is not None:
                        frames[step.node_id] = frame
                    result.steps.append({"name": step.name, "strategy": step.strategy, "result": "ok"})
                for step in plan.steps:
                    cancel.check()
                    if not step.target or step.node_id not in frames:
                        continue
                    self._capture_target(rec, step, frames[step.node_id], orig_snaps, result)
                if replay_writes == "isolated":
                    for se in plan.side_effects:
                        if se["plan"].startswith("captured"):
                            nid = next((s.node_id for s in plan.steps if s.name == se["step"]), None)
                            if nid and nid in frames:
                                info = rec.snapshot(
                                    frames[nid], f"output__{se['action_id']}", kind="full", role=SnapshotRole.OUTPUT
                                )
                                result.snapshots.append(info.snapshot_id)
                if continue_with is not None:
                    by_name = {plan.step(nid).name: f for nid, f in frames.items()}
                    continue_with(rec, by_name)
            rec.finish()
            result.status = "completed"
        except ReplayCancelledError as exc:
            result.status = "cancelled"
            result.errors.append(str(exc))
            if rec._started:
                rec.finish(error=exc, status=RunStatus.INTERRUPTED)
        except Exception as exc:  # noqa: BLE001 - any failure ends the replay with a recorded, partial result
            result.status = "partial" if result.snapshots else "failed"
            result.errors.append(f"{type(exc).__name__}: {exc}"[:2000])
            if rec._started:
                rec.finish(error=exc)
            log.warning("replay %s failed: %s", rid, exc)
        finally:
            timer.cancel()
            result.duration_s = round(time.perf_counter() - t0, 3)
        self.repo.audit.append(
            f"{kind.value}.executed",
            target_kind="run",
            target_id=rid,
            details={"original": plan.run_id, "status": result.status, "mode": plan.mode.value, "approved": approved},
        )
        return result

    def _timeout(self, cancel: CancellationToken, group: _JobGroup, budget: float) -> None:
        cancel.cancel(f"replay exceeded its runtime budget of {budget} s (replay.max_runtime_seconds)")
        if group.sc is not None:
            try:
                group.sc.cancelJobGroup(group.group)
            except Exception:  # noqa: BLE001
                pass

    def _run_step(
        self,
        rec: RecordingSession,
        session: Any,
        step: StepPlan,
        frames: dict[str, TrackedDataFrame],
        overrides: dict[str, Callable[..., Any]],
        inputs: dict[str, Any],
        source_options: dict[str, dict[str, Any]],
        orig_snaps: list[SnapshotInfo],
        result: ReplayResult,
    ) -> TrackedDataFrame | None:
        node = self.repo.store.get_node(rec.parent_run or "", step.node_id)
        parents = [frames[p] for p in node.parents if p in frames]
        strategy = step.strategy
        if strategy in ("reuse_snapshot", "load_captured_input"):
            snap = self.repo.store.get_snapshot(step.snapshot_id or "")
            from ..snapshots.engine import SnapshotEngine

            df = SnapshotEngine(self.repo, self.policy).load(snap, session)
            t = rec.track(df, name=node.name)
            self._label(
                rec,
                t,
                provenance="reused_snapshot" if strategy == "reuse_snapshot" else "captured_input",
                from_snapshot=snap.snapshot_id,
                replayed_from=node.node_id,
            )
            return t
        if strategy == "replacement_input":
            t = rec.track(inputs[node.name], name=node.name)
            self._label(rec, t, provenance="replacement_input", replayed_from=node.node_id)
            return t
        if strategy in ("load_external_version", "reread_source"):
            reader = dict(node.params.get("reader") or {})
            opts = dict(reader.get("options") or {})
            opts.update(source_options.get(node.name, {}))
            version = node.params.get("version") if strategy == "load_external_version" else None
            version = {k: v for k, v in (version or {}).items() if k != "pinned_automatically"} or None
            schema = reader.get("schema")
            t = rec.source(
                node.name,
                format=reader["format"],
                path=reader.get("path"),
                table=reader.get("table"),
                options=opts or None,
                schema=schema,
                version=version,
            )
            self._label(
                rec, t, provenance="external_version" if version else "reread_source", replayed_from=node.node_id
            )
            return t
        if strategy == "override":
            fn = overrides[node.name]
            t = rec._apply_function(fn, parents, (), {}, name=node.name)
            self._label(rec, t, provenance="override", replayed_from=node.node_id)
            return t
        if strategy == "recompute":
            t = self._recompute(rec, node, parents)
            self._label(rec, t, provenance="recomputed", replayed_from=node.node_id)
            return t
        raise ReplayError(f"step {step.name} has strategy {strategy} and cannot be executed")

    def _recompute(self, rec: RecordingSession, node: Any, parents: list[TrackedDataFrame]) -> TrackedDataFrame:
        if len(parents) != len(list(node.parents)):
            raise ReplayError(f"step {node.name}: not all inputs are available")
        params = node.params

        def dec(v: Any) -> Any:
            return decode(v, parents, self.registry, keep_expr=True)

        def dkw(v: dict[str, Any] | None) -> dict[str, Any]:
            return {k: dec(x) for k, x in (v or {}).items()}

        op = node.op
        if (
            params.get("identity")
            or params.get("native_checkpoint")
            or (op in TRANSFORMATIONS and TRANSFORMATIONS[op].identity_on_replay)
        ):
            return rec._identity(parents[0], op, node.name)
        if op in TRANSFORMATIONS:
            out = getattr(parents[0], op)(*dec(params.get("args", [])), **dkw(params.get("kwargs")))
            return out.named(node.name)  # type: ignore[no-any-return]
        if op == "grouped":
            g = params["group"]
            if g["method"] not in GROUPING_METHODS:
                raise ReplayError(f"unknown grouping method {g['method']}")
            gd = getattr(parents[0], g["method"])(*dec(g["args"]), **dkw(g["kwargs"]))
            if params.get("pivot"):
                pv = params["pivot"]
                gd = gd.pivot(*dec(pv["args"]), **dkw(pv["kwargs"]))
            a = params["agg"]
            out = getattr(gd, a["method"])(*dec(a["args"]), **dkw(a["kwargs"]))
            return out.named(node.name)  # type: ignore[no-any-return]
        if op == "function":
            f = params["function"]
            entry = self.registry.require(str(f["name"]), str(f["version"]))
            return rec._apply_function(
                entry.func, parents, tuple(dec(params.get("args", []))), dkw(params.get("kwargs")), name=node.name
            )
        if op == "sql":
            views = {v: parents[int(i)] for v, i in (params.get("views") or {}).items()}
            args = dec(params.get("args")) if params.get("args") is not None else None
            return rec.sql(str(params["query"]), name=node.name, views=views, args=args)
        raise ReplayError(f"operation {op} is not replayable")

    def _capture_target(
        self,
        rec: RecordingSession,
        step: StepPlan,
        frame: TrackedDataFrame,
        orig_snaps: list[SnapshotInfo],
        result: ReplayResult,
    ) -> None:
        names = [
            s.name
            for s in orig_snaps
            if s.node_id == step.node_id and s.kind == SnapshotKind.FULL and s.status == SnapshotStatus.COMPLETE
        ]
        if not names:
            names = [step.name]
        for name in names:
            if self.repo.store.find_snapshot(rec.run_id, name) is not None:
                continue
            if step.strategy in ("reuse_snapshot", "load_captured_input"):
                orig = (
                    next(s for s in orig_snaps if s.name == name) if any(s.name == name for s in orig_snaps) else None
                )
                if orig is None:
                    continue
                info = SnapshotInfo(
                    snapshot_id=f"{orig.snapshot_id}_r{rec.run_id[-8:]}",
                    run_id=rec.run_id,
                    node_id=frame.node_id,
                    name=name,
                    kind=SnapshotKind.FULL,
                    role=SnapshotRole.REUSED,
                    status=SnapshotStatus.COMPLETE,
                    capability=ReplayCapability.EXACT,
                    format=orig.format,
                    location=orig.location,
                    data_ref=orig.data_ref or orig.snapshot_id,
                    row_count=orig.row_count,
                    row_count_source=orig.row_count_source,
                    bytes=orig.bytes,
                    file_count=orig.file_count,
                    schema_json=orig.schema_json,
                    schema_fingerprint=orig.schema_fingerprint,
                    content_hash=orig.content_hash,
                    fingerprint=orig.fingerprint,
                    created_at=now_iso(),
                    completed_at=now_iso(),
                    manifest_hash=orig.manifest_hash,
                    notes=[
                        f"provenance:reused - historical data of snapshot {orig.snapshot_id}; not recomputed by this replay"
                    ],
                )
                self.repo.store.put_snapshot(info)
                result.reused_targets.append(name)
                continue
            info = rec.snapshot(frame, name, kind="full", role=SnapshotRole.SNAPSHOT)
            result.snapshots.append(info.snapshot_id)
