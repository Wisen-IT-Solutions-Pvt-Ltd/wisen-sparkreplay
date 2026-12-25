"""The recorded *source-level* transformation graph.

This graph describes how the program combined DataFrames (one node per recorded step). It is
not Spark's optimized logical plan and not the scheduler's job/stage DAG: Catalyst fuses,
reorders and prunes steps, and one action can run many jobs. The three are linked only
through evidence (plan fingerprints on nodes, job ids on actions) and are never treated as
interchangeable.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import networkx as nx

from .exceptions import AmbiguousReferenceError, NotFoundError
from .manifest import graph_fingerprint
from .models import ActionRecord, Node, SnapshotInfo


class ExecutionGraph:
    def __init__(
        self, nodes: list[Node], snapshots: list[SnapshotInfo] | None = None, actions: list[ActionRecord] | None = None
    ) -> None:
        self.nodes: dict[str, Node] = {n.node_id: n for n in nodes}
        self.by_name: dict[str, str] = {n.name: n.node_id for n in nodes}
        self.snapshots = list(snapshots or [])
        self.actions = list(actions or [])
        self.g = nx.DiGraph()
        for n in nodes:
            self.g.add_node(n.node_id)
        for n in nodes:
            for p in n.parents:
                if p in self.nodes:
                    self.g.add_edge(p, n.node_id)

    @classmethod
    def from_repo(cls, repo: Any, run_id: str) -> ExecutionGraph:
        return cls(repo.store.get_nodes(run_id), repo.store.list_snapshots(run_id), repo.store.list_actions(run_id))

    # ------------------------------------------------------------------ lookup
    def resolve(self, ref: str) -> str:
        """Node id for a node id, step name, snapshot name or unique name prefix."""
        if ref in self.nodes:
            return ref
        if ref in self.by_name:
            return self.by_name[ref]
        for s in self.snapshots:
            if s.name == ref:
                return s.node_id
        matches = [nid for name, nid in self.by_name.items() if name.startswith(ref)]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            raise AmbiguousReferenceError(f"step reference {ref!r} matches {len(matches)} steps")
        raise NotFoundError(f"no step or snapshot named {ref!r}")

    def node(self, ref: str) -> Node:
        return self.nodes[self.resolve(ref)]

    def topological(self) -> list[str]:
        return list(nx.lexicographical_topological_sort(self.g, key=lambda nid: nid))

    def ancestors(self, ref: str) -> set[str]:
        return set(nx.ancestors(self.g, self.resolve(ref)))

    def descendants(self, ref: str) -> set[str]:
        return set(nx.descendants(self.g, self.resolve(ref)))

    def parents(self, ref: str) -> list[str]:
        return list(self.nodes[self.resolve(ref)].parents)

    def children(self, ref: str) -> list[str]:
        return sorted(self.g.successors(self.resolve(ref)))

    def sources(self) -> list[str]:
        return [n for n in self.topological() if self.g.in_degree(n) == 0]

    def sinks(self) -> list[str]:
        return [n for n in self.topological() if self.g.out_degree(n) == 0]

    def is_dag(self) -> bool:
        return bool(nx.is_directed_acyclic_graph(self.g))

    def snapshots_of(self, node_id: str) -> list[SnapshotInfo]:
        return [s for s in self.snapshots if s.node_id == node_id]

    def exact_snapshot(self, node_id: str) -> SnapshotInfo | None:
        for s in self.snapshots:
            if s.node_id == node_id and s.is_exact:
                return s
        return None

    # ------------------------------------------------------------------ subgraphs
    def closure(self, targets: list[str]) -> set[str]:
        """Targets plus all their ancestors."""
        out: set[str] = set()
        for t in targets:
            nid = self.resolve(t)
            out.add(nid)
            out |= set(nx.ancestors(self.g, nid))
        return out

    def between(self, start: str, end: str | None = None) -> set[str]:
        """``start`` and its descendants, limited to ancestors of ``end`` (inclusive)."""
        s = self.resolve(start)
        region = {s} | set(nx.descendants(self.g, s))
        if end:
            e = self.resolve(end)
            region &= {e} | set(nx.ancestors(self.g, e))
            if e not in region:
                raise NotFoundError(f"{end!r} is not downstream of {start!r}")
        return region

    def affected_by(self, ref: str) -> set[str]:
        """Steps whose results can change when ``ref`` changes (its descendants)."""
        return self.descendants(ref)

    def nearest_exact_snapshots(self, node_id: str) -> list[str]:
        """Closest ancestors (or the node itself) holding a complete exact snapshot, per path."""
        found: list[str] = []
        seen: set[str] = set()
        frontier = [node_id]
        while frontier:
            nid = frontier.pop()
            if nid in seen:
                continue
            seen.add(nid)
            if self.exact_snapshot(nid) is not None:
                found.append(nid)
                continue
            frontier.extend(self.nodes[nid].parents)
        return sorted(set(found))

    def boundary_problems(self, recompute: set[str]) -> list[str]:
        """Parents outside the recompute set that are neither snapshots nor sources."""
        problems = []
        for nid in recompute:
            for p in self.nodes[nid].parents:
                if p not in recompute and self.exact_snapshot(p) is None and self.nodes[p].kind.value != "source":
                    problems.append(f"{self.nodes[nid].name} needs {self.nodes[p].name}, which is not captured")
        return sorted(problems)

    # ------------------------------------------------------------------ identity & comparison
    def fingerprint(self) -> str:
        return graph_fingerprint(list(self.nodes.values()))

    def to_dict(self) -> dict[str, Any]:
        snaps: dict[str, list[dict[str, Any]]] = {}
        for s in self.snapshots:
            snaps.setdefault(s.node_id, []).append(
                {
                    "id": s.snapshot_id,
                    "name": s.name,
                    "kind": s.kind.value,
                    "status": s.status.value,
                    "capability": s.capability.value,
                }
            )
        acts: dict[str, list[dict[str, Any]]] = {}
        for a in self.actions:
            acts.setdefault(a.node_id, []).append(
                {"id": a.action_id, "op": a.op, "status": a.status, "side_effect": a.side_effect.value}
            )
        return {
            "fingerprint": self.fingerprint(),
            "nodes": [
                {
                    "id": n.node_id,
                    "name": n.name,
                    "kind": n.kind.value,
                    "op": n.op,
                    "stage": n.stage,
                    "display": n.display,
                    "replayable": n.replay.replayable,
                    "replay_reasons": n.replay.reasons,
                    "determinism": n.determinism.value,
                    "schema_fingerprint": n.schema_fingerprint,
                    "plan_fingerprint": n.plan_fingerprint,
                    "snapshots": snaps.get(n.node_id, []),
                    "actions": acts.get(n.node_id, []),
                    "source_location": n.source_location,
                }
                for n in (self.nodes[i] for i in self.topological())
            ],
            "edges": [{"from": a, "to": b} for a, b in sorted(self.g.edges())],
        }

    def to_dot(self) -> str:
        lines = ["digraph sparkreplay {", "  rankdir=LR;", '  node [shape=box, fontname="Helvetica", fontsize=10];']
        for nid in self.topological():
            n = self.nodes[nid]
            label = f"{n.name}\\n{n.op}".replace('"', "'")
            style = []
            if self.exact_snapshot(nid):
                style.append('style="filled", fillcolor="#d9ead3"')
            if not n.replay.replayable:
                style.append('color="#cc0000"')
            if any(a.status == "failed" for a in self.actions if a.node_id == nid):
                style.append('penwidth=3, color="#cc0000"')
            attrs = ", ".join([f'label="{label}"', *style])
            lines.append(f'  "{nid}" [{attrs}];')
        for a, b in sorted(self.g.edges()):
            lines.append(f'  "{a}" -> "{b}";')
        lines.append("}")
        return "\n".join(lines)

    def to_mermaid(self) -> str:
        lines = ["flowchart LR"]
        for nid in self.topological():
            n = self.nodes[nid]
            mark = " [snapshot]" if self.exact_snapshot(nid) else ""
            text = f"{n.name}<br/>{n.op}{mark}".replace('"', "'")
            lines.append(f'  {nid}["{text}"]')
        for a, b in sorted(self.g.edges()):
            lines.append(f"  {a} --> {b}")
        return "\n".join(lines)

    def layers(self) -> list[list[str]]:
        """Longest-path layering (for drawing)."""
        depth: dict[str, int] = {}
        for nid in self.topological():
            ps = [p for p in self.nodes[nid].parents if p in depth]
            depth[nid] = 1 + max((depth[p] for p in ps), default=-1)
        out: list[list[str]] = []
        for nid, d in depth.items():
            while len(out) <= d:
                out.append([])
            out[d].append(nid)
        return out


@dataclass
class GraphDiff:
    added: list[str] = field(default_factory=list)  # step names only in the candidate
    removed: list[str] = field(default_factory=list)
    changed: list[dict[str, Any]] = field(default_factory=list)  # same name, different op/params/parents
    schema_changed: list[dict[str, Any]] = field(default_factory=list)
    plan_changed: list[str] = field(default_factory=list)
    same_structure: bool = False

    @property
    def identical(self) -> bool:
        return not (self.added or self.removed or self.changed or self.schema_changed)

    def as_dict(self) -> dict[str, Any]:
        return {
            "same_structure": self.same_structure,
            "added": self.added,
            "removed": self.removed,
            "changed": self.changed,
            "schema_changed": self.schema_changed,
            "plan_changed": self.plan_changed,
        }


def compare_graphs(base: ExecutionGraph, cand: ExecutionGraph) -> GraphDiff:
    """Compare by step *name* (stable across runs), ignoring node ids and timestamps."""
    diff = GraphDiff(same_structure=base.fingerprint() == cand.fingerprint())
    bn, cn = set(base.by_name), set(cand.by_name)
    diff.added = sorted(cn - bn)
    diff.removed = sorted(bn - cn)
    for name in sorted(bn & cn):
        a, b = base.nodes[base.by_name[name]], cand.nodes[cand.by_name[name]]
        pa = [base.nodes[p].name for p in a.parents if p in base.nodes]
        pb = [cand.nodes[p].name for p in b.parents if p in cand.nodes]
        if a.op != b.op or a.params != b.params or pa != pb:
            diff.changed.append(
                {"step": name, "op": [a.op, b.op], "params_changed": a.params != b.params, "parents": [pa, pb]}
            )
        if a.schema_fingerprint and b.schema_fingerprint and a.schema_fingerprint != b.schema_fingerprint:
            diff.schema_changed.append({"step": name, "before": a.schema_fingerprint, "after": b.schema_fingerprint})
        if a.plan_fingerprint and b.plan_fingerprint and a.plan_fingerprint != b.plan_fingerprint:
            diff.plan_changed.append(name)
    return diff
