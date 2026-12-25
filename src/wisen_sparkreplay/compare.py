"""Comparison of two executions (runs, commits, branches, baseline vs candidate).

Differences are grouped as:

* **structural**: steps added, removed or changed (by step name), schema changes, plan changes;
* **behavioral**: outputs (row counts, content hashes, data diffs), failures, validation and
  nondeterminism findings;
* **environment**: runtime, package and configuration drift;
* **performance**: action durations (wall clock, as measured; a single run is one sample).

Unstable values (node ids, snapshot ids, timestamps, expression ids in plans) are ignored.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from rich.console import Console
from rich.table import Table

from .determinism import analyze_run
from .diff import diff_snapshots
from .environment import compare_environments
from .graph import ExecutionGraph, compare_graphs
from .models import EnvironmentManifest, SnapshotKind, SnapshotStatus
from .timeline import Timeline

if TYPE_CHECKING:
    from .repository import Repository
    from .snapshots.engine import SnapshotEngine


@dataclass
class ExecutionComparison:
    baseline: str
    candidate: str
    structural: dict[str, Any] = field(default_factory=dict)
    behavioral: dict[str, Any] = field(default_factory=dict)
    environment: dict[str, Any] = field(default_factory=dict)
    performance: dict[str, Any] = field(default_factory=dict)
    _repo: Any = None
    _snapshots: Any = None
    _spark: Any = None
    _sensitive: set[str] = field(default_factory=set)

    @property
    def has_changes(self) -> bool:
        s = self.structural
        b = self.behavioral
        return bool(
            s.get("added")
            or s.get("removed")
            or s.get("changed")
            or s.get("schema_changed")
            or b.get("outputs_changed")
            or b.get("status_changed")
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "baseline": self.baseline,
            "candidate": self.candidate,
            "has_changes": self.has_changes,
            "structural": self.structural,
            "behavioral": self.behavioral,
            "environment": self.environment,
            "performance": self.performance,
        }

    def show_changes(self, console: Console | None = None) -> None:
        c = console or Console()
        c.print(
            f"[bold]{self.baseline}[/] -> [bold]{self.candidate}[/]: {'changes found' if self.has_changes else 'no structural or output changes'}"
        )
        s = self.structural
        for label in ("added", "removed"):
            if s.get(label):
                c.print(f"  steps {label}: {', '.join(s[label])}")
        for ch in s.get("changed", []):
            c.print(f"  step changed: {ch['step']} ({ch['op'][0]} -> {ch['op'][1]})")
        for ch in s.get("schema_changed", []):
            c.print(f"  schema changed: {ch['step']}")
        if s.get("plan_changed"):
            c.print(f"  plan changed: {', '.join(s['plan_changed'])}")
        b = self.behavioral
        if b.get("status_changed"):
            c.print(f"  status: {b['status'][0]} -> {b['status'][1]}")
        t = Table("output", "rows (baseline)", "rows (candidate)", "content")
        for o in b.get("outputs", []):
            t.add_row(o["name"], str(o["rows"][0]), str(o["rows"][1]), o["content"])
        if b.get("outputs"):
            c.print(t)
        if b.get("determinism_new"):
            c.print("  new nondeterminism findings: " + ", ".join(b["determinism_new"]))
        for d in self.environment.get("differences", [])[:20]:
            c.print(f"  env {d['category']} {d['key']}: {d['before']} -> {d['after']} ({d['severity']})")
        for p in self.performance.get("actions", [])[:20]:
            c.print(f"  perf {p['action']}: {p['baseline_ms']} ms -> {p['candidate_ms']} ms")

    def show_data_differences(
        self,
        *,
        keys: dict[str, list[str]] | list[str] | None = None,
        limit: int = 20,
        engine: str = "auto",
        console: Console | None = None,
    ) -> dict[str, Any]:
        """Row-level comparison of every output captured as a full snapshot in both runs."""
        c = console or Console()
        out = {}
        for o in self.behavioral.get("outputs", []):
            if o["content"] == "byte-identical":
                c.print(f"{o['name']}: byte-identical files (no scan needed)")
                out[o["name"]] = {"equal": True, "basis": "identical content hash"}
                continue
            if not o.get("comparable"):
                continue
            a = self._repo.store.find_snapshot(self.baseline, o["name"])
            b = self._repo.store.find_snapshot(self.candidate, o["name"])
            k = keys.get(o["name"]) if isinstance(keys, dict) else keys
            res = diff_snapshots(
                self._repo,
                self._snapshots,
                a,
                b,
                engine=engine,
                spark=self._spark,
                keys=k,
                sample_limit=limit,
                sensitive_columns=self._sensitive,
            )
            res.summary(c)
            res.show_differences(limit, c)
            out[o["name"]] = res.as_dict()
        return out


def _env(repo: Repository, h: str | None) -> EnvironmentManifest | None:
    if not h:
        return None
    try:
        return EnvironmentManifest.model_validate(repo.objects.get_json(h))
    except Exception:  # noqa: BLE001
        return None


def compare_runs(
    repo: Repository,
    snapshots: SnapshotEngine,
    baseline: str,
    candidate: str,
    *,
    spark: Any = None,
    sensitive: set[str] | None = None,
) -> ExecutionComparison:
    a, b = repo.store.get_run(baseline), repo.store.get_run(candidate)
    ga, gb = ExecutionGraph.from_repo(repo, baseline), ExecutionGraph.from_repo(repo, candidate)
    gd = compare_graphs(ga, gb)
    cmp = ExecutionComparison(
        baseline, candidate, _repo=repo, _snapshots=snapshots, _spark=spark, _sensitive=set(sensitive or set())
    )
    cmp.structural = {
        **gd.as_dict(),
        "graph_fingerprints": [ga.fingerprint(), gb.fingerprint()],
        "pipelines": [a.pipeline, b.pipeline],
    }

    # outputs
    sa = {s.name: s for s in repo.store.list_snapshots(baseline) if s.status == SnapshotStatus.COMPLETE}
    sb = {s.name: s for s in repo.store.list_snapshots(candidate) if s.status == SnapshotStatus.COMPLETE}
    outputs = []
    changed = []
    for name in sorted(set(sa) | set(sb)):
        x, y = sa.get(name), sb.get(name)
        entry: dict[str, Any] = {
            "name": name,
            "rows": [x.row_count if x else None, y.row_count if y else None],
            "comparable": False,
        }
        if x is None or y is None:
            entry["content"] = "only in " + ("candidate" if x is None else "baseline")
            changed.append(name)
        elif x.content_hash and x.content_hash == y.content_hash:
            entry["content"] = "byte-identical"
        elif x.fingerprint and y.fingerprint:
            from .snapshots.spark_ops import fingerprints_equal

            eq = fingerprints_equal(x.fingerprint, y.fingerprint)
            entry["content"] = {
                True: "fingerprint match (probabilistic)",
                False: "fingerprint differs",
                None: "not comparable",
            }[eq]
            entry["comparable"] = x.kind == y.kind == SnapshotKind.FULL
            if eq is False:
                changed.append(name)
        else:
            entry["content"] = (
                "not compared (run show_data_differences)"
                if x.kind == y.kind == SnapshotKind.FULL
                else f"{x.kind.value}/{y.kind.value}"
            )
            entry["comparable"] = x.kind == y.kind == SnapshotKind.FULL
            if x.row_count is not None and y.row_count is not None and x.row_count != y.row_count:
                changed.append(name)
        outputs.append(entry)
    det_a = {f"{f.id}@{f.step}" for f in analyze_run(repo, baseline).findings}
    det_b = {f"{f.id}@{f.step}" for f in analyze_run(repo, candidate).findings}
    vals = {v["validation_id"]: v for v in repo.store.list_validations(candidate)}
    cmp.behavioral = {
        "status": [a.status.value, b.status.value],
        "status_changed": a.status != b.status,
        "failures": [a.failure_message, b.failure_message],
        "same_failure": bool(a.failure_signature and a.failure_signature == b.failure_signature),
        "outputs": outputs,
        "outputs_changed": changed,
        "determinism_new": sorted(det_b - det_a),
        "determinism_resolved": sorted(det_a - det_b),
        "validations": [
            {"id": k, "outcome": v["outcome"], "classification": v["classification"]} for k, v in vals.items()
        ],
        "timeline": Timeline(repo, baseline).compare(Timeline(repo, candidate)),
    }
    ea, eb = _env(repo, a.environment_hash), _env(repo, b.environment_hash)
    if ea and eb:
        cmp.environment = compare_environments(ea, eb).as_dict()
    else:
        cmp.environment = {"differences": [], "missing": ["environment manifest missing"]}

    acts_a = {(ga.nodes[x.node_id].name if x.node_id in ga.nodes else x.node_id, x.op): x for x in ga.actions}
    acts_b = {(gb.nodes[x.node_id].name if x.node_id in gb.nodes else x.node_id, x.op): x for x in gb.actions}
    perf = []
    for key in sorted(set(acts_a) & set(acts_b)):
        xa, ya = acts_a[key], acts_b[key]
        if xa.duration_ms is not None and ya.duration_ms is not None:
            perf.append(
                {
                    "action": f"{key[1]} on {key[0]}",
                    "baseline_ms": round(xa.duration_ms, 1),
                    "candidate_ms": round(ya.duration_ms, 1),
                    "ratio": round(ya.duration_ms / xa.duration_ms, 3) if xa.duration_ms else None,
                    "jobs": [len(xa.job_ids), len(ya.job_ids)],
                }
            )
    cmp.performance = {
        "actions": perf,
        "note": "single-run wall-clock measurements; use a benchmark for statistically meaningful comparisons",
    }
    return cmp
