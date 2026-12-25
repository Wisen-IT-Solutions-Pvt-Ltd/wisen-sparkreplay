"""Replay planning: decide, step by step, how every required dataset will be obtained.

Strategies (one per required step):

``reuse_snapshot``         historical rows from a complete exact snapshot (not recomputed)
``load_captured_input``    a source whose rows were captured at recording time
``load_external_version``  a source pinned to an immutable external version (Delta, Iceberg)
``reread_source``          re-read a mutable source (needs ``allow_source_reread`` and approval)
``replacement_input``      a DataFrame supplied by the caller instead of the source
``recompute``              run the recorded operation descriptor again
``override``               run a caller-supplied callable instead (branches, corrections)
``blocked``                cannot be obtained under the chosen mode; the plan is unsupported

Modes: ``strict`` refuses any step whose inputs, code or environment cannot be reproduced
from recorded evidence; ``compatible`` accepts verified-compatible deviations and reports
each; ``best_effort`` accepts every possible deviation and reports each; ``snapshot_only``
reconstructs states only from snapshots; ``metadata_only`` reconstructs the graph and schemas
without Spark. No mode ever substitutes current source data for historical data silently.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Any

from rich.console import Console
from rich.table import Table

from ..environment import compare_environments
from ..exceptions import NotFoundError, ReplayError
from ..graph import ExecutionGraph
from ..ids import new_short_id
from ..models import EnvironmentManifest, NodeKind, Severity, SideEffect, SnapshotKind, SnapshotStatus, SourceInfo
from ..operations import AGGREGATE_OPS, JOIN_OPS
from ..recording.params import iter_texts
from ..sources import delta_version_available, verify_files_unchanged

if TYPE_CHECKING:
    from ..functions import FunctionRegistry
    from ..repository import Repository


class ReplayMode(str, Enum):
    STRICT = "strict"
    COMPATIBLE = "compatible"
    BEST_EFFORT = "best_effort"
    SNAPSHOT_ONLY = "snapshot_only"
    METADATA_ONLY = "metadata_only"


@dataclass
class StepPlan:
    node_id: str
    name: str
    op: str
    kind: str
    strategy: str
    parents: list[str] = field(default_factory=list)
    snapshot_id: str | None = None
    reasons: list[str] = field(default_factory=list)
    deviations: list[str] = field(default_factory=list)
    target: bool = False
    bytes_to_read: int | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "name": self.name,
            "op": self.op,
            "kind": self.kind,
            "strategy": self.strategy,
            "parents": self.parents,
            "snapshot_id": self.snapshot_id,
            "reasons": self.reasons,
            "deviations": self.deviations,
            "target": self.target,
            "bytes_to_read": self.bytes_to_read,
        }


@dataclass
class ReplayPlan:
    plan_id: str
    run_id: str
    pipeline: str
    mode: ReplayMode
    targets: list[str]
    steps: list[StepPlan]
    from_transformation: str | None = None
    to_transformation: str | None = None
    reuse_snapshots: bool = True
    environment: list[dict[str, Any]] = field(default_factory=list)
    environment_notes: list[str] = field(default_factory=list)
    side_effects: list[dict[str, Any]] = field(default_factory=list)
    approval_reasons: list[str] = field(default_factory=list)
    general_blockers: list[str] = field(default_factory=list)
    cost: dict[str, Any] = field(default_factory=dict)
    kind: str = "replay"

    @property
    def blocked(self) -> list[str]:
        out = list(self.general_blockers)
        for s in self.steps:
            if s.strategy == "blocked":
                out.extend(f"{s.name}: {r}" for r in (s.reasons or ["blocked"]))
        return out

    @property
    def deviations(self) -> list[str]:
        out: list[str] = []
        for s in self.steps:
            out.extend(f"{s.name}: {d}" for d in s.deviations)
        out.extend(self.environment_notes)
        return out

    @property
    def requires_approval(self) -> bool:
        return bool(self.approval_reasons)

    @property
    def status(self) -> str:
        if self.blocked:
            return "unsupported"
        if self.requires_approval:
            return "requires_approval"
        return "ready"

    def step(self, name: str) -> StepPlan:
        for s in self.steps:
            if s.name == name or s.node_id == name:
                return s
        raise NotFoundError(f"step {name!r} is not part of this plan")

    def as_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan_id,
            "run_id": self.run_id,
            "pipeline": self.pipeline,
            "kind": self.kind,
            "mode": self.mode.value,
            "status": self.status,
            "targets": self.targets,
            "from_transformation": self.from_transformation,
            "to_transformation": self.to_transformation,
            "reuse_snapshots": self.reuse_snapshots,
            "steps": [s.as_dict() for s in self.steps],
            "blocked": self.blocked,
            "deviations": self.deviations,
            "environment": self.environment,
            "side_effects": self.side_effects,
            "approval_reasons": self.approval_reasons,
            "cost": self.cost,
        }

    def preview(self, console: Console | None = None) -> None:
        c = console or Console()
        c.print(
            f"[bold]Replay plan {self.plan_id}[/] for run {self.run_id} ({self.pipeline}) mode={self.mode.value} status=[bold]{self.status}[/]"
        )
        t = Table("step", "op", "strategy", "notes", show_lines=False)
        for s in self.steps:
            style = {
                "blocked": "red",
                "recompute": "cyan",
                "reuse_snapshot": "green",
                "load_captured_input": "green",
                "override": "magenta",
                "reread_source": "yellow",
                "replacement_input": "yellow",
            }.get(s.strategy, "")
            notes = "; ".join(s.reasons + s.deviations)[:160]
            t.add_row(
                ("* " if s.target else "  ") + s.name, s.op, f"[{style}]{s.strategy}[/]" if style else s.strategy, notes
            )
        c.print(t)
        for label, items in (
            ("blocked", self.blocked),
            ("deviations", self.deviations),
            ("approval needed", self.approval_reasons),
        ):
            if items:
                c.print(f"[bold]{label}:[/]")
                for item in items:
                    c.print(f"  - {item}")
        for se in self.side_effects:
            c.print(f"  side effect {se['op']} on {se['step']}: {se['plan']}")
        c.print(f"cost indicators (relative, not a time estimate): {self.cost}")

    summary = preview


_IDENT = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*\(")


def plan_replay(
    repo: Repository,
    registry: FunctionRegistry,
    run_id: str,
    *,
    mode: ReplayMode | str = ReplayMode.STRICT,
    from_transformation: str | None = None,
    to_transformation: str | None = None,
    targets: list[str] | None = None,
    reuse_snapshots: bool = True,
    overrides: dict[str, Any] | None = None,
    inputs: dict[str, Any] | None = None,
    allow_source_reread: bool = False,
    replay_writes: str = "skip",
    current_environment: EnvironmentManifest | None = None,
    kind: str = "replay",
    prefer_snapshots: bool = False,
) -> ReplayPlan:
    mode = ReplayMode(mode)
    run = repo.store.get_run(run_id)
    graph = ExecutionGraph.from_repo(repo, run_id)
    if not graph.nodes:
        raise ReplayError(f"run {run_id} recorded no steps")
    overrides = dict(overrides or {})
    inputs = dict(inputs or {})
    for name in list(overrides) + list(inputs):
        graph.resolve(name)  # raises NotFoundError for unknown names
    sources = {s.node_id: s for s in repo.store.list_sources(run_id)}
    plan = ReplayPlan(
        plan_id=new_short_id("plan", 5),
        run_id=run_id,
        pipeline=run.pipeline,
        mode=mode,
        targets=[],
        steps=[],
        from_transformation=from_transformation,
        to_transformation=to_transformation,
        reuse_snapshots=reuse_snapshots,
        kind=kind,
    )
    if not run.status.finished:
        plan.general_blockers.append(f"run is still {run.status.value}; replay a finished run")

    # ---------------------------------------------------------------- targets
    if targets:
        target_ids = [graph.resolve(t) for t in targets]
    elif to_transformation:
        target_ids = [graph.resolve(to_transformation)]
    else:
        snap_nodes = {
            s.node_id
            for s in graph.snapshots
            if s.kind == SnapshotKind.FULL
            and s.status == SnapshotStatus.COMPLETE
            and s.role.value not in ("source", "breakpoint")
        }
        region = graph.between(from_transformation) if from_transformation else set(graph.nodes)
        target_ids = sorted((snap_nodes | set(graph.sinks())) & region)
        target_ids = [t for t in target_ids if graph.nodes[t].kind != NodeKind.SOURCE] or target_ids
    if from_transformation:
        start = graph.resolve(from_transformation)
        region = graph.between(start, to_transformation)
        target_ids = [t for t in target_ids if t in region] or (
            [graph.resolve(to_transformation)] if to_transformation else sorted(region & set(graph.sinks()))
        )
    plan.targets = [graph.nodes[t].name for t in target_ids]
    needed = graph.closure(target_ids)

    # ---------------------------------------------------------------- recompute region
    if not reuse_snapshots:
        recompute = {n for n in needed if graph.nodes[n].kind != NodeKind.SOURCE}
    elif from_transformation:
        recompute = graph.between(from_transformation, to_transformation) & needed
    else:
        recompute = {n for n in needed if graph.nodes[n].kind != NodeKind.SOURCE}
        if mode == ReplayMode.SNAPSHOT_ONLY or prefer_snapshots:
            recompute = set()  # nearest complete snapshots are boundaries; uncovered steps are still recomputed
    for name in overrides:
        oid = graph.resolve(name)
        recompute |= ({oid} | graph.descendants(oid)) & needed

    # ---------------------------------------------------------------- environment
    recorded_env = None
    if run.environment_hash:
        try:
            recorded_env = EnvironmentManifest.model_validate(repo.objects.get_json(run.environment_hash))
        except Exception as exc:  # noqa: BLE001
            plan.environment_notes.append(f"recorded environment manifest unreadable: {exc}")
    if mode not in (ReplayMode.METADATA_ONLY, ReplayMode.SNAPSHOT_ONLY):
        if recorded_env is None:
            msg = "no environment manifest was recorded"
            if mode == ReplayMode.STRICT:
                plan.general_blockers.append(msg + " (strict mode needs it)")
            else:
                plan.environment_notes.append(msg)
        elif current_environment is not None:
            cmp = compare_environments(recorded_env, current_environment)
            plan.environment = [d.as_dict() for d in cmp.differences if d.severity.rank >= Severity.LOW.rank]
            for d in cmp.differences:
                if d.category == "sql_conf":
                    plan.environment_notes.append(
                        f"{d.key}: recorded value {d.before!r} will be applied to the isolated replay session"
                    )
                elif d.key == "spark.version" and d.severity == Severity.HIGH:
                    if mode == ReplayMode.STRICT:
                        plan.general_blockers.append(
                            f"Spark {d.before} recorded, {d.after} available (strict replay needs the same Spark minor version)"
                        )
                    else:
                        plan.environment_notes.append(f"Spark version differs: {d.before} -> {d.after}")
                elif d.severity.rank >= Severity.MEDIUM.rank and d.category in ("runtime", "spark"):
                    plan.environment_notes.append(f"{d.key} differs: {d.before} -> {d.after}")
        else:
            plan.environment_notes.append("current environment not compared (no Spark session supplied to the planner)")

    # ---------------------------------------------------------------- per-step resolution
    decided: dict[str, StepPlan] = {}

    def snapshot_for(nid: str) -> Any:
        return graph.exact_snapshot(nid)

    def resolve(nid: str) -> None:
        if nid in decided:
            return
        node = graph.nodes[nid]
        step = StepPlan(
            nid,
            node.name,
            node.op,
            node.kind.value,
            "blocked",
            parents=[graph.nodes[p].name for p in node.parents if p in graph.nodes],
            target=nid in target_ids,
        )
        decided[nid] = step
        snap = snapshot_for(nid)
        if node.name in overrides:
            step.strategy = "override"
            step.deviations.append("caller-supplied override replaces the recorded operation")
        elif node.kind == NodeKind.SOURCE:
            _plan_source(step, node, sources.get(nid), snap, inputs, mode, allow_source_reread, plan)
        elif mode == ReplayMode.METADATA_ONLY:
            step.strategy = "metadata"
        elif nid not in recompute and snap is not None:
            step.strategy = "reuse_snapshot"
            step.snapshot_id = snap.snapshot_id
            step.bytes_to_read = snap.bytes
        elif mode == ReplayMode.SNAPSHOT_ONLY:
            step.reasons.append("snapshot-only reconstruction: no complete exact snapshot of this step")
        else:
            ok, reasons, deviations = _replayable(node, registry, mode)
            if ok:
                step.strategy = "recompute"
                step.deviations.extend(deviations)
            elif snap is not None and mode != ReplayMode.STRICT:
                step.strategy = "reuse_snapshot"
                step.snapshot_id = snap.snapshot_id
                step.bytes_to_read = snap.bytes
                step.deviations.append(
                    "cannot be recomputed (" + "; ".join(reasons) + "); historical snapshot reused instead"
                )
            else:
                step.reasons.extend(reasons)
                if snap is not None:
                    step.reasons.append(
                        "a snapshot exists, but strict mode requires recomputing steps inside the replay range"
                    )
        if step.strategy in ("recompute", "override", "metadata"):
            for p in node.parents:
                if p in graph.nodes:
                    resolve(p)

    for t in target_ids:
        resolve(t)
    order = graph.topological()
    plan.steps = [decided[n] for n in order if n in decided]

    # ---------------------------------------------------------------- side effects of the original run
    for a in graph.actions:
        if (
            a.side_effect in (SideEffect.EXTERNAL_WRITE, SideEffect.CATALOG_WRITE, SideEffect.USER_CODE)
            and a.node_id in decided
        ):
            what = (
                "captured as an isolated output snapshot of the replay run"
                if replay_writes == "isolated" and a.side_effect != SideEffect.USER_CODE
                else "not re-executed"
            )
            plan.side_effects.append(
                {
                    "action_id": a.action_id,
                    "op": a.op,
                    "step": graph.nodes[a.node_id].name,
                    "destination": a.destination,
                    "side_effect": a.side_effect.value,
                    "plan": what,
                }
            )

    # ---------------------------------------------------------------- cost indicators
    rec_steps = [s for s in plan.steps if s.strategy in ("recompute", "override")]
    plan.cost = {
        "steps_recomputed": len(rec_steps),
        "steps_reused": sum(1 for s in plan.steps if s.strategy in ("reuse_snapshot", "load_captured_input")),
        "joins_recomputed": sum(1 for s in rec_steps if s.op in JOIN_OPS),
        "aggregations_recomputed": sum(1 for s in rec_steps if s.op in AGGREGATE_OPS),
        "snapshot_bytes_to_read": sum(s.bytes_to_read or 0 for s in plan.steps),
        "sources_reread": sum(1 for s in plan.steps if s.strategy == "reread_source"),
        "targets_to_write": sum(1 for s in plan.steps if s.target and s.strategy in ("recompute", "override")),
    }
    return plan


def _plan_source(
    step: StepPlan,
    node: Any,
    src: SourceInfo | None,
    snap: Any,
    inputs: dict[str, Any],
    mode: ReplayMode,
    allow_reread: bool,
    plan: ReplayPlan,
) -> None:
    if node.name in inputs:
        step.strategy = "replacement_input"
        step.deviations.append("replacement input supplied by the caller (not the recorded source data)")
        return
    if snap is not None:
        step.strategy = "load_captured_input"
        step.snapshot_id = snap.snapshot_id
        step.bytes_to_read = snap.bytes
        return
    if mode in (ReplayMode.METADATA_ONLY,):
        step.strategy = "metadata"
        return
    if mode == ReplayMode.SNAPSHOT_ONLY:
        step.reasons.append("snapshot-only reconstruction: the source was not captured")
        return
    if src is None or not src.rereadable or not src.reader:
        step.reasons.append("the source was not captured, has no immutable version and no re-read descriptor")
        return
    version = src.version or {}
    fmt = (src.format or "").lower()
    if (
        version
        and fmt in ("delta", "iceberg")
        and any(k in version for k in ("versionAsOf", "snapshot-id", "timestampAsOf", "as-of-timestamp"))
    ):
        if fmt == "delta" and "versionAsOf" in version and src.reader.get("path"):
            available = delta_version_available(str(src.reader["path"]), int(version["versionAsOf"]))
            if available is False:
                step.reasons.append(
                    f"Delta version {version['versionAsOf']} is no longer in the transaction log (VACUUM or log retention)"
                )
                return
            if available is None:
                step.deviations.append("availability of the pinned version could not be checked (remote table)")
        step.strategy = "load_external_version"
        plan.approval_reasons.append(f"{node.name}: reads an external table version outside the repository")
        return
    if not allow_reread:
        step.reasons.append(
            "mutable source: re-reading would return current data, not the recorded data (pass allow_source_reread=True to accept a re-read in compatible or best_effort mode)"
        )
        return
    if mode == ReplayMode.STRICT:
        step.reasons.append("strict mode never re-reads a mutable source")
        return
    status, details = verify_files_unchanged(src)
    if status in ("changed", "missing") and mode != ReplayMode.BEST_EFFORT:
        step.reasons.append(f"source files {status} since recording: " + "; ".join(details[:3]))
        return
    step.strategy = "reread_source"
    note = {
        "unchanged": "re-read; recorded file sizes and modification times are unchanged (not proof of identical content)",
        "unverifiable": "re-read; changes since recording cannot be detected",
        "changed": "re-read although source files changed since recording",
        "missing": "re-read although recorded source files are missing",
    }[status]
    step.deviations.append(note)
    if src.redacted_options:
        step.deviations.append(
            f"options {', '.join(src.redacted_options)} were not stored and must be supplied again (source_options=)"
        )
    plan.approval_reasons.append(f"{node.name}: re-reads a mutable external source")


def _replayable(node: Any, registry: FunctionRegistry, mode: ReplayMode) -> tuple[bool, list[str], list[str]]:
    if not node.replay.replayable:
        return False, list(node.replay.reasons or ["not replayable from its descriptor"]), []
    deviations: list[str] = []
    if node.op == "function":
        f = node.params.get("function") or {}
        status, _ = registry.check(str(f.get("name")), str(f.get("version")), f.get("fingerprint"))
        if status in ("missing", "version_missing"):
            return (
                False,
                [
                    f"registered function {f.get('name')} {f.get('version')} is not registered in this process ({status})"
                ],
                [],
            )
        if status == "fingerprint_changed":
            if mode == ReplayMode.STRICT:
                return (
                    False,
                    [f"function {f.get('name')} {f.get('version')} has different source code than when recorded"],
                    [],
                )
            deviations.append(f"function {f.get('name')} source changed since recording")
        if status == "fingerprint_unknown":
            if mode == ReplayMode.STRICT:
                return False, [f"source of function {f.get('name')} cannot be compared with the recording"], []
            deviations.append(f"function {f.get('name')} source could not be compared")
    if node.op == "sql":
        cls = (node.params.get("classification") or {}).get("category")
        if cls != "read_only":
            return False, ["modifying SQL is never replayed"], []
        if node.params.get("query") is None:
            return False, ["SQL text was not stored"], []
    for ref in node.labels.get("udfs", []):
        status, _ = registry.check(ref["name"], ref["version"], ref.get("fingerprint"))
        if status in ("missing", "version_missing"):
            return False, [f"UDF {ref['name']} {ref['version']} is not registered in this process"], []
        if status == "fingerprint_changed":
            if mode == ReplayMode.STRICT:
                return False, [f"UDF {ref['name']} source changed since recording"], []
            deviations.append(f"UDF {ref['name']} source changed since recording")
    for text in iter_texts(node.params):
        for fn in _IDENT.findall(text):
            if fn in registry.udf_names() and not any(r["name"] == fn for r in node.labels.get("udfs", [])):
                deviations.append(f"expression calls {fn}, registered now but not recorded as a UDF reference")
    return True, [], deviations
