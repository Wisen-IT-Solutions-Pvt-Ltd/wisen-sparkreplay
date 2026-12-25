"""Failure recovery from persisted replay boundaries.

Recovery never resumes a failed Spark job at the failed task: once the application ended,
its in-memory state is gone. It continues from *persisted* boundaries (complete exact
snapshots and checkpoints recorded before the failure), recomputes the missing steps with
recorded descriptors or corrected registered functions, and records the attempt as a run of
kind ``recovery``. Steps the original pipeline never reached are unknown to the recording;
continue them with ``continue_with=`` (your pipeline code) or a fresh run. External writes of
the failed run are never re-executed automatically.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from rich.console import Console

from ..exceptions import ReplayError
from ..graph import ExecutionGraph
from ..models import EnvironmentManifest, RunStatus, SideEffect, SnapshotKind, SnapshotStatus
from ..timeline import Timeline
from .planner import ReplayMode, ReplayPlan, plan_replay

if TYPE_CHECKING:
    from ..functions import FunctionRegistry
    from ..repository import Repository

RECOVERABLE = {RunStatus.FAILED, RunStatus.INTERRUPTED, RunStatus.PARTIALLY_RECORDED, RunStatus.REPLAY_FAILED}


@dataclass
class RecoveryPoint:
    step: str
    snapshot_id: str
    snapshot_name: str
    role: str
    created_at: str
    rows: int | None

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


@dataclass
class RecoveryPlan:
    run_id: str
    status: str
    failure: dict[str, Any]
    targets: list[str]
    recovery_points: list[RecoveryPoint]
    replay_plan: ReplayPlan
    pending_side_effects: list[dict[str, Any]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    @property
    def executable(self) -> bool:
        return self.replay_plan.status != "unsupported"

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "status": self.status,
            "failure": self.failure,
            "targets": self.targets,
            "recovery_points": [p.as_dict() for p in self.recovery_points],
            "pending_side_effects": self.pending_side_effects,
            "notes": self.notes,
            "replay_plan": self.replay_plan.as_dict(),
        }

    def preview(self, console: Console | None = None) -> None:
        c = console or Console()
        c.print(f"[bold]Recovery plan for {self.run_id}[/] ({self.status})")
        if self.failure:
            c.print(
                f"failure: {self.failure.get('message') or self.failure.get('kind')} at step {self.failure.get('step')}"
            )
        c.print(
            "recovery points (persisted, complete): "
            + (", ".join(f"{p.snapshot_name}@{p.step}" for p in self.recovery_points) or "none")
        )
        c.print("targets: " + ", ".join(self.targets))
        for n in self.notes:
            c.print(f"  note: {n}")
        for se in self.pending_side_effects:
            c.print(f"  pending side effect (not re-executed): {se['op']} -> {se.get('destination')}")
        self.replay_plan.preview(c)


def create_recovery_plan(
    repo: Repository,
    registry: FunctionRegistry,
    run_id: str,
    *,
    targets: list[str] | None = None,
    corrected: dict[str, Any] | None = None,
    inputs: dict[str, Any] | None = None,
    mode: ReplayMode | str = ReplayMode.COMPATIBLE,
    allow_source_reread: bool = False,
    current_environment: EnvironmentManifest | None = None,
) -> RecoveryPlan:
    run = repo.store.get_run(run_id)
    if run.status not in RECOVERABLE:
        raise ReplayError(
            f"run {run_id} is {run.status.value}; recovery applies to failed, interrupted or partially recorded runs"
        )
    graph = ExecutionGraph.from_repo(repo, run_id)
    failure: dict[str, Any] = {"signature": run.failure_signature, "message": run.failure_message}
    failed_nodes: list[str] = []
    for a in graph.actions:
        if a.status in ("failed", "running"):
            failed_nodes.append(a.node_id)
            failure.setdefault("step", graph.nodes[a.node_id].name if a.node_id in graph.nodes else a.node_id)
            failure.setdefault("action", a.op)
    first = Timeline(repo, run_id).first_failure()
    if first is not None:
        failure["kind"] = first.kind
        failure["seq"] = first.seq
    for s in graph.snapshots:
        if (
            s.status in (SnapshotStatus.FAILED, SnapshotStatus.PENDING, SnapshotStatus.SKIPPED)
            and s.kind == SnapshotKind.FULL
            and s.node_id in graph.nodes
        ):
            failed_nodes.append(s.node_id)
    target_names = targets or sorted({graph.nodes[n].name for n in failed_nodes})
    notes = [
        "Spark evaluates lazily: the step that ran the failing action is known, the operator that raised may be any of its ancestors",
        "steps the pipeline never reached before failing are not in the recording; use continue_with= to run them",
    ]
    if not target_names:
        notes.append("no failed action or incomplete snapshot was recorded; pass targets= explicitly")
        target_names = [graph.nodes[n].name for n in graph.sinks()]
    points = [
        RecoveryPoint(
            graph.nodes[s.node_id].name if s.node_id in graph.nodes else s.node_id,
            s.snapshot_id,
            s.name,
            s.role.value,
            s.completed_at or s.created_at,
            s.row_count,
        )
        for s in graph.snapshots
        if s.is_exact
    ]
    rp = plan_replay(
        repo,
        registry,
        run_id,
        mode=mode,
        targets=target_names,
        reuse_snapshots=True,
        overrides=corrected,
        inputs=inputs,
        allow_source_reread=allow_source_reread,
        current_environment=current_environment,
        kind="recovery",
        prefer_snapshots=True,
    )
    # the original failure itself is not a reason to block: the failed run is the input
    rp.general_blockers = [b for b in rp.general_blockers if "still" not in b]
    pending = [
        {"action_id": a.action_id, "op": a.op, "destination": a.destination, "status": a.status}
        for a in graph.actions
        if a.side_effect in (SideEffect.EXTERNAL_WRITE, SideEffect.CATALOG_WRITE) and a.status != "succeeded"
    ]
    return RecoveryPlan(run_id, run.status.value, failure, target_names, points, rp, pending, notes)
