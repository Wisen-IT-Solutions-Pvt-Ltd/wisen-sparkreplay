"""Time-travel debugging over recorded steps.

Granularity: recorded pipeline steps, materialization boundaries and timeline events. This is
not instruction-level reverse execution of the JVM or of Python.

Every state shown is labelled:

``captured``       a complete full snapshot of the step (exact historical rows)
``sampled``        only a sample snapshot (a bounded subset)
``statistics``     only column statistics or a fingerprint
``schema_only``    only the recorded schema
``recomputed``     rows produced now by replaying recorded descriptors (not historical evidence)
``unavailable``    nothing beyond the step's metadata
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from rich.console import Console
from rich.table import Table

from .diff import diff_snapshots, schema_diff
from .exceptions import NotFoundError, SparkUnavailableError
from .graph import ExecutionGraph
from .models import SnapshotKind, SnapshotStatus
from .timeline import Timeline
from .utils.jsonutil import safe_loads

if TYPE_CHECKING:
    from .replay import ReplayResult


@dataclass
class StepState:
    step: str
    node_id: str
    op: str
    kind: str  # captured | sampled | statistics | schema_only | recomputed | unavailable
    snapshot: str | None = None
    rows: int | None = None
    schema: list[dict[str, Any]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


class TimeTravelDebugger:
    def __init__(self, replay: Any, run_id: str, *, console: Console | None = None) -> None:
        self.replay = replay
        self.repo = replay.repo
        self.run_id = run_id
        self.graph = ExecutionGraph.from_repo(self.repo, run_id)
        if not self.graph.nodes:
            raise NotFoundError(f"run {run_id} recorded no steps")
        self.order = self.graph.topological()
        self.position = 0
        self.console = console or Console()
        self._recomputed: dict[str, Any] = {}
        self.history: list[str] = [self.order[0]]

    # ------------------------------------------------------------------ navigation
    @property
    def current(self) -> Any:
        return self.graph.nodes[self.order[self.position]]

    def goto(self, ref: str) -> StepState:
        nid = self.graph.resolve(ref)
        self.position = self.order.index(nid)
        self.history.append(nid)
        return self.state()

    def next(self) -> StepState:
        if self.position < len(self.order) - 1:
            self.position += 1
            self.history.append(self.order[self.position])
        return self.state()

    def previous(self) -> StepState:
        if self.position > 0:
            self.position -= 1
            self.history.append(self.order[self.position])
        return self.state()

    def back(self) -> StepState:
        """Go to the current step's first input (moving backwards through the graph)."""
        parents = self.current.parents
        if parents:
            return self.goto(parents[0])
        return self.state()

    def forward(self) -> StepState:
        """Go to the current step's first consumer."""
        kids = self.graph.children(self.current.node_id)
        if kids:
            return self.goto(kids[0])
        return self.state()

    def checkpoints(self) -> list[str]:
        return [
            s.name for s in self.graph.snapshots if s.role.value == "checkpoint" and s.status == SnapshotStatus.COMPLETE
        ]

    def goto_checkpoint(self, name: str) -> StepState:
        for s in self.graph.snapshots:
            if s.name == name:
                return self.goto(s.node_id)
        raise NotFoundError(f"no checkpoint named {name!r}")

    def steps(self) -> list[dict[str, Any]]:
        return [{"position": i, **self._state_for(nid).as_dict()} for i, nid in enumerate(self.order)]

    # ------------------------------------------------------------------ state
    def _state_for(self, nid: str) -> StepState:
        node = self.graph.nodes[nid]
        schema = []
        if node.schema_json:
            schema = [
                {
                    "name": f["name"],
                    "type": f["type"] if isinstance(f["type"], str) else f["type"].get("type"),
                    "nullable": f.get("nullable", True),
                }
                for f in safe_loads(node.schema_json).get("fields", [])
            ]
        snaps = [s for s in self.graph.snapshots_of(nid) if s.status == SnapshotStatus.COMPLETE]
        exact = next((s for s in snaps if s.kind == SnapshotKind.FULL), None)
        if nid in self._recomputed:
            return StepState(
                node.name,
                nid,
                node.op,
                "recomputed",
                schema=schema,
                notes=["rows produced now by replay; not historical evidence"],
            )
        if exact is not None:
            notes = [] if exact.capability.value == "exact" else [f"capability {exact.capability.value}"]
            return StepState(node.name, nid, node.op, "captured", exact.name, exact.row_count, schema, notes)
        sample = next((s for s in snaps if s.kind == SnapshotKind.SAMPLE), None)
        if sample is not None:
            return StepState(
                node.name, nid, node.op, "sampled", sample.name, sample.row_count, schema, ["bounded subset only"]
            )
        stats = next((s for s in snaps if s.kind in (SnapshotKind.STATISTICS, SnapshotKind.FINGERPRINT)), None)
        if stats is not None:
            return StepState(node.name, nid, node.op, "statistics", stats.name, stats.row_count, schema)
        if schema:
            return StepState(
                node.name,
                nid,
                node.op,
                "schema_only",
                schema=schema,
                notes=["recompute() can rebuild the rows if the step is replayable"],
            )
        return StepState(node.name, nid, node.op, "unavailable")

    def state(self) -> StepState:
        return self._state_for(self.current.node_id)

    def where(self) -> None:
        st = self.state()
        self.console.print(
            f"[bold]{st.step}[/] ({st.op}) - state: [bold]{st.kind}[/]"
            + (f", snapshot {st.snapshot}" if st.snapshot else "")
            + (f", {st.rows} rows" if st.rows is not None else "")
        )
        n = self.current
        self.console.print(
            f"  inputs: {', '.join(self.graph.nodes[p].name for p in n.parents) or '-'}; consumers: {', '.join(self.graph.nodes[c].name for c in self.graph.children(n.node_id)) or '-'}"
        )
        if n.display:
            self.console.print(f"  {n.display}")
        if n.source_location:
            self.console.print(f"  defined at {n.source_location}")

    def schema(self) -> list[dict[str, Any]]:
        st = self.state()
        t = Table("column", "type", "nullable", title=f"schema of {st.step}")
        for f in st.schema:
            t.add_row(f["name"], str(f["type"]), str(f["nullable"]))
        self.console.print(t)
        return st.schema

    def _snapshot(self) -> Any:
        st = self.state()
        if st.snapshot is None:
            return None
        return self.repo.store.find_snapshot(self.run_id, st.snapshot)

    def show(self, limit: int = 10, *, columns: list[str] | None = None) -> Any:
        """Bounded preview of the current state (offline for captured and sampled states)."""
        if self.current.node_id in self._recomputed:
            df = self._recomputed[self.current.node_id]
            self.console.print("[yellow]recomputed state (starts a Spark job)[/]")
            rows = [r.asDict() for r in df.limit(min(limit, self.replay.policy.privacy.preview_max_rows)).collect()]
            sens = self.replay.policy.sensitive_columns
            rows = [{k: ("****" if k.lower() in sens else v) for k, v in r.items()} for r in rows]
            t = Table(*(rows[0].keys() if rows else []))
            for r in rows:
                t.add_row(*[str(v) for v in r.values()])
            self.console.print(t)
            return rows
        snap = self._snapshot()
        if snap is None or snap.kind not in (SnapshotKind.FULL, SnapshotKind.SAMPLE):
            self.console.print(f"no rows captured for {self.current.name} (state {self.state().kind}); use recompute()")
            return None
        preview = self.replay.inspector.preview(snap, limit=limit, columns=columns)
        preview.show(self.console)
        return preview

    def statistics(self) -> dict[str, Any] | None:
        snap = self._snapshot()
        if snap is None:
            return None
        if snap.statistics:
            return snap.statistics  # type: ignore[no-any-return]
        if snap.kind in (SnapshotKind.FULL, SnapshotKind.SAMPLE):
            return self.replay.inspector.profile_metadata(snap)  # type: ignore[no-any-return]
        return None

    def exceptions(self) -> list[dict[str, Any]]:
        tl = Timeline(self.repo, self.run_id)
        return [e.as_dict() for e in tl.failures() if e.node in (None, self.current.name)]

    def events(self) -> list[dict[str, Any]]:
        return [e.as_dict() for e in Timeline(self.repo, self.run_id).entries(node=self.current.node_id)]

    # ------------------------------------------------------------------ comparisons
    def _compare(self, other_nid: str) -> dict[str, Any]:
        a, b = self.current, self.graph.nodes[other_nid]
        out: dict[str, Any] = {
            "from": a.name,
            "to": b.name,
            "schema_changes": schema_diff(a.schema_json, b.schema_json),
        }
        sa, sb = self.graph.exact_snapshot(a.node_id), self.graph.exact_snapshot(b.node_id)
        if sa and sb:
            if sa.schema_fingerprint == sb.schema_fingerprint:
                try:
                    res = diff_snapshots(
                        self.repo,
                        self.replay.snapshots,
                        sa,
                        sb,
                        engine="auto",
                        spark=self.replay.spark,
                        sensitive_columns=self.replay.policy.sensitive_columns,
                    )
                    out["data"] = res.as_dict()
                except Exception as exc:  # noqa: BLE001
                    out["data_error"] = str(exc)
            out["rows"] = [sa.row_count, sb.row_count]
        else:
            out["rows"] = [sa.row_count if sa else None, sb.row_count if sb else None]
            out["note"] = "row comparison needs captured states on both sides"
        for ch in out["schema_changes"]:
            self.console.print(f"schema: {ch}")
        self.console.print(f"rows: {out['rows'][0]} -> {out['rows'][1]}")
        return out

    def compare_next(self) -> dict[str, Any]:
        kids = self.graph.children(self.current.node_id)
        if not kids:
            raise NotFoundError(f"{self.current.name} has no consumer")
        return self._compare(kids[0])

    def compare_previous(self) -> dict[str, Any]:
        if not self.current.parents:
            raise NotFoundError(f"{self.current.name} has no input")
        return self._compare(self.current.parents[0])

    def compare_with_run(self, other_run: str) -> dict[str, Any]:
        """Compare the current step with the same-named step of another run (e.g. current vs historical)."""
        other = self.repo.resolve_run(other_run)
        a = self.graph.exact_snapshot(self.current.node_id)
        node_b = self.repo.store.get_node(other, self.current.name)
        b = next((s for s in self.repo.store.list_snapshots(other, node_id=node_b.node_id) if s.is_exact), None)
        out: dict[str, Any] = {
            "step": self.current.name,
            "schema_changes": schema_diff(self.current.schema_json, node_b.schema_json),
        }
        if a and b:
            out["data"] = diff_snapshots(
                self.repo,
                self.replay.snapshots,
                a,
                b,
                engine="auto",
                spark=self.replay.spark,
                sensitive_columns=self.replay.policy.sensitive_columns,
            ).as_dict()
        else:
            out["note"] = "both runs need a full snapshot of this step for a row comparison"
        return out

    # ------------------------------------------------------------------ recomputation & bisection
    def recompute(self, *, mode: str = "compatible") -> Any:
        """Rebuild the current step's rows by replay (needs Spark). The state becomes ``recomputed``."""
        if self.replay.spark is None:
            raise SparkUnavailableError("recompute() needs SparkReplay(spark=...)")
        res: ReplayResult = self.replay.replay(
            run_id=self.run_id, targets=[self.current.name], mode=mode, reuse_snapshots=True
        )
        res.raise_for_status()
        snap = self.repo.store.find_snapshot(res.run_id, self.current.name) if res.run_id else None
        if snap is None:
            snaps = [s for s in self.repo.store.list_snapshots(res.run_id) if s.is_exact] if res.run_id else []
            snap = snaps[-1] if snaps else None
        if snap is None:
            raise NotFoundError("the replay produced no snapshot for this step")
        self._recomputed[self.current.node_id] = self.replay.snapshots.load(snap, self.replay.spark)
        return self._recomputed[self.current.node_id]

    def bisect(self, target: str, check: Any) -> dict[str, Any]:
        """Find the first captured step on the path to ``target`` where ``check(state)`` turns False.

        ``check`` receives a dict with ``step``, ``rows``, ``schema`` and ``profile`` (Parquet
        footer statistics) of each captured ancestor in topological order; it is evaluated only
        on captured states, so no Spark job runs.
        """
        tid = self.graph.resolve(target)
        path = [n for n in self.order if n in (self.graph.ancestors(tid) | {tid})]
        last_good = None
        for nid in path:
            snap = self.graph.exact_snapshot(nid)
            if snap is None:
                continue
            st = {
                "step": self.graph.nodes[nid].name,
                "rows": snap.row_count,
                "schema": self._state_for(nid).schema,
                "profile": self.replay.inspector.profile_metadata(snap),
            }
            if bool(check(st)):
                last_good = st["step"]
                continue
            return {
                "first_bad": st["step"],
                "last_good": last_good,
                "between": [
                    self.graph.nodes[x].name
                    for x in path
                    if self.order.index(x) <= self.order.index(nid)
                    and (last_good is None or self.order.index(x) > self.order.index(self.graph.resolve(last_good)))
                ],
            }
        return {"first_bad": None, "last_good": last_good, "note": "every captured state passed the check"}
