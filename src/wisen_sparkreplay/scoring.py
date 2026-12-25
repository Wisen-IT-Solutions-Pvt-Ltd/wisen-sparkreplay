"""Explainable replay fidelity scores (0-100).

Two different things are scored and never mixed:

* **replay readiness** (predicted): how well the recorded evidence supports a replay;
* **observed replay fidelity** (measured): what validations of actual replays found.

Scores are heuristics with published formulas, not calibrated probabilities. Every category
lists its methodology, contributing factors, evidence coverage, missing information and
recommendations. A category without evidence is ``None`` (not evaluated), and the overall
score is capped when essential evidence is missing: it can only be 100 when every category
was evaluated at 100.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from rich.console import Console
from rich.table import Table

from .determinism import DETECTED, POTENTIAL, analyze_run
from .environment import KEY_PACKAGES, SQL_CONF_CATALOG, compare_environments
from .graph import ExecutionGraph
from .models import EnvironmentManifest, NodeKind, Severity, SnapshotKind, SnapshotStatus, SourceReproducibility
from .sources import verify_files_unchanged
from .utils.jsonutil import safe_loads

if TYPE_CHECKING:
    from .functions import FunctionRegistry
    from .repository import Repository

WEIGHTS = {
    "input_data": 0.25,
    "transformation_coverage": 0.20,
    "code": 0.15,
    "environment": 0.10,
    "dependencies": 0.05,
    "configuration": 0.05,
    "snapshot_completeness": 0.10,
    "determinism": 0.10,
}
ESSENTIAL = ("input_data", "transformation_coverage")


@dataclass
class CategoryScore:
    name: str
    score: float | None
    methodology: str
    factors: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)
    deviations: list[str] = field(default_factory=list)
    recommendations: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "score": None if self.score is None else round(self.score, 1),
            "methodology": self.methodology,
            "factors": self.factors,
            "missing": self.missing,
            "deviations": self.deviations,
            "recommendations": self.recommendations,
        }


@dataclass
class FidelityReport:
    run_id: str
    categories: dict[str, CategoryScore]
    readiness: float | None
    readiness_cap: str | None
    observed: float | None
    observed_basis: str
    confidence: str
    evidence_coverage: float
    output_equivalence: CategoryScore

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "replay_readiness": None if self.readiness is None else round(self.readiness, 1),
            "readiness_cap": self.readiness_cap,
            "observed_replay_fidelity": None if self.observed is None else round(self.observed, 1),
            "observed_basis": self.observed_basis,
            "confidence": self.confidence,
            "evidence_coverage": round(self.evidence_coverage, 3),
            "categories": {k: v.as_dict() for k, v in self.categories.items()},
            "output_equivalence": self.output_equivalence.as_dict(),
            "note": "heuristic scores with published formulas; not calibrated probabilities",
        }

    def show(self, console: Console | None = None) -> None:
        c = console or Console()
        r = "n/a" if self.readiness is None else f"{self.readiness:.0f}"
        o = "not measured" if self.observed is None else f"{self.observed:.0f}"
        c.print(
            f"[bold]Replay readiness {r}/100[/] (confidence {self.confidence}, evidence coverage {self.evidence_coverage:.0%}); observed fidelity: {o}"
        )
        if self.readiness_cap:
            c.print(f"capped: {self.readiness_cap}")
        t = Table("category", "score", "factors / missing")
        for cat in [*self.categories.values(), self.output_equivalence]:
            t.add_row(
                cat.name,
                "n/a" if cat.score is None else f"{cat.score:.0f}",
                "; ".join(cat.factors + [f"missing: {m}" for m in cat.missing])[:150],
            )
        c.print(t)
        recs = [r for cat in self.categories.values() for r in cat.recommendations]
        for rec in dict.fromkeys(recs):
            c.print(f"  next: {rec}")
        c.print("[dim]Scores are explainable heuristics, not probabilities.[/]")


def _clamp(x: float) -> float:
    return max(0.0, min(100.0, x))


def score_run(
    repo: Repository,
    run_id: str,
    *,
    registry: FunctionRegistry | None = None,
    current_environment: EnvironmentManifest | None = None,
    persist: bool = True,
) -> FidelityReport:
    run = repo.store.get_run(run_id)
    graph = ExecutionGraph.from_repo(repo, run_id)
    cats: dict[str, CategoryScore] = {}

    # ---------------------------------------------------------------- inputs
    sources = repo.store.list_sources(run_id)
    c = CategoryScore(
        "input_data",
        None,
        "mean over sources: captured 100, pinned version 90, pinned offsets 50, mutable re-readable 30 (40 if file metadata unchanged), unknown/unavailable 0",
    )
    if sources:
        vals = []
        for s in sources:
            v = {
                SourceReproducibility.CAPTURED: 100,
                SourceReproducibility.VERIFIED_VERSION: 90,
                SourceReproducibility.PARTIAL: 50,
            }.get(s.reproducibility)
            if v is None:
                if s.reproducibility == SourceReproducibility.MUTABLE and s.rereadable:
                    status, _ = verify_files_unchanged(s)
                    v = 40 if status == "unchanged" else 30
                    c.deviations.append(f"{s.name}: mutable ({status})")
                else:
                    v = 0
                    c.recommendations.append(f"capture input {s.name} with run.track(..., snapshot=True)")
            vals.append(v)
            c.factors.append(f"{s.name}: {s.reproducibility.value} -> {v}")
        c.score = sum(vals) / len(vals)
    else:
        c.missing.append("no sources were recorded")
    cats[c.name] = c

    # ---------------------------------------------------------------- transformation coverage
    steps = [n for n in graph.nodes.values() if n.kind != NodeKind.SOURCE]
    c = CategoryScore(
        "transformation_coverage",
        None,
        "share of non-source steps that are replayable from descriptors or covered by an exact snapshot",
    )
    if steps:
        covered = [n for n in steps if n.replay.replayable or graph.exact_snapshot(n.node_id)]
        c.score = 100.0 * len(covered) / len(steps)
        c.factors.append(f"{len(covered)}/{len(steps)} steps covered")
        bad = [n.name for n in steps if n not in covered]
        if bad:
            c.recommendations.append("make these steps replayable or snapshot them: " + ", ".join(bad[:5]))
    else:
        c.missing.append("no transformation steps recorded")
    cats[c.name] = c

    # ---------------------------------------------------------------- code
    c = CategoryScore(
        "code",
        None,
        "per function/UDF reference: available with matching source 100, source not comparable 60, changed source 30, not registered 0",
    )
    refs = []
    for n in graph.nodes.values():
        f = n.params.get("function") or {}
        if n.op == "function":
            refs.append((n.name, f.get("name"), f.get("version"), f.get("fingerprint"), bool(f.get("registered"))))
        for u in n.labels.get("udfs", []):
            refs.append((n.name, u["name"], u["version"], u.get("fingerprint"), True))
    if not refs:
        c.score = 100.0
        c.factors.append("no registered functions or UDFs are needed")
    elif registry is None:
        c.missing.append("no function registry supplied (cannot check code availability)")
    else:
        vals = []
        for step, name, version, fp, registered in refs:
            if not registered:
                vals.append(0)
                c.factors.append(f"{step}: unregistered callable")
                continue
            status, _ = registry.check(str(name), str(version), fp)
            v = {"available": 100, "fingerprint_unknown": 60, "fingerprint_changed": 30}.get(status, 0)
            vals.append(v)
            c.factors.append(f"{step}: {name} {version} {status} -> {v}")
            if status in ("missing", "version_missing"):
                c.recommendations.append(f"register {name} {version} before replaying")
        c.score = sum(vals) / len(vals)
    cats[c.name] = c

    # ---------------------------------------------------------------- environment, dependencies, configuration
    recorded = None
    if run.environment_hash:
        try:
            recorded = EnvironmentManifest.model_validate(repo.objects.get_json(run.environment_hash))
        except Exception:  # noqa: BLE001
            recorded = None
    ce = CategoryScore("environment", None, "100 minus 40 per high, 15 per medium, 5 per low runtime/system difference")
    cd = CategoryScore(
        "dependencies",
        None,
        "100 minus 20 per differing key package (pyspark, pyarrow, pandas, numpy, delta-spark, py4j) minus 1 per other package (max 30)",
    )
    cc = CategoryScore(
        "configuration",
        None,
        "100 minus 25 per differing result-affecting setting not re-applied by replay, 10 per re-applied one, 5 per performance setting",
    )
    if recorded is None:
        for cat in (ce, cd, cc):
            cat.missing.append("no environment manifest recorded")
            cat.recommendations.append("keep recording.capture_environment enabled")
    elif current_environment is None:
        for cat in (ce, cd, cc):
            cat.missing.append("current environment not supplied (pass a Spark session)")
    else:
        cmp = compare_environments(recorded, current_environment)
        pen = 0.0
        for d in cmp.differences:
            if d.category in ("runtime", "spark", "system", "source_control"):
                pen += {Severity.HIGH: 40, Severity.MEDIUM: 15, Severity.LOW: 5}.get(d.severity, 0)
                ce.factors.append(f"{d.key}: {d.before} -> {d.after}")
        ce.score = _clamp(100 - pen)
        key_diffs = [d for d in cmp.differences if d.category == "package" and d.key in KEY_PACKAGES]
        other = [d for d in cmp.differences if d.category == "package" and d.key not in KEY_PACKAGES]
        cd.score = _clamp(100 - 20 * len(key_diffs) - min(30, len(other)))
        cd.factors += [f"{d.key}: {d.before} -> {d.after}" for d in key_diffs] + (
            [f"{len(other)} other package(s) differ"] if other else []
        )
        pen = 0.0
        for d in cmp.differences:
            if d.category == "sql_conf":
                semantic = SQL_CONF_CATALOG.get(d.key, ("", False, Severity.LOW))[1]
                pen += 10 if semantic else 5
                cc.factors.append(
                    f"{d.key}: {d.before!r} -> {d.after!r}" + (" (re-applied by replay)" if semantic else "")
                )
        cc.score = _clamp(100 - pen)
        if not ce.factors:
            ce.factors.append("no runtime or system drift")
    cats[ce.name], cats[cd.name], cats[cc.name] = ce, cd, cc

    # ---------------------------------------------------------------- snapshots
    snaps = graph.snapshots
    c = CategoryScore(
        "snapshot_completeness",
        None,
        "60% x share of requested materializing snapshots that completed + 40% x share of outputs with an exact snapshot",
    )
    requested = [s for s in snaps if s.kind in (SnapshotKind.FULL, SnapshotKind.SAMPLE)]
    sinks = [n for n in graph.sinks() if graph.nodes[n].kind != NodeKind.SOURCE]
    if requested or sinks:
        ok = [s for s in requested if s.status == SnapshotStatus.COMPLETE]
        part1 = len(ok) / len(requested) if requested else 0.0
        part2 = sum(1 for n in sinks if graph.exact_snapshot(n)) / len(sinks) if sinks else 1.0
        c.score = 100.0 * (0.6 * part1 + 0.4 * part2)
        c.factors.append(f"{len(ok)}/{len(requested)} materializing snapshots complete")
        c.factors.append(f"{sum(1 for n in sinks if graph.exact_snapshot(n))}/{len(sinks)} outputs captured")
        failed = [s.name for s in requested if s.status != SnapshotStatus.COMPLETE]
        if failed:
            c.deviations.append("incomplete: " + ", ".join(failed[:5]))
        if part2 < 1:
            c.recommendations.append("snapshot every output you will compare")
    else:
        c.missing.append("no snapshots requested and no outputs")
    cats[c.name] = c

    # ---------------------------------------------------------------- determinism
    det = analyze_run(repo, run_id)
    c = CategoryScore(
        "determinism",
        None,
        "100 minus 25 per detected and 8 per potential nondeterminism finding that affects a captured output (controlled findings cost nothing)",
    )
    pen = 0.0
    for f in det.findings:
        if f.classification in (DETECTED, POTENTIAL) and (f.affects_outputs or f.step == "<run>"):
            pen += 25 if f.classification == DETECTED else 8
            c.factors.append(f"{f.classification} {f.id} at {f.step}")
    c.score = _clamp(100 - pen)
    if det.unanalyzable_steps:
        c.missing.append("not analyzable: " + ", ".join(det.unanalyzable_steps[:5]))
        c.score = min(c.score, 80.0)
    cats[c.name] = c

    # ---------------------------------------------------------------- overall readiness
    evaluated = {k: v for k, v in cats.items() if v.score is not None}
    coverage = sum(WEIGHTS[k] for k in evaluated) / sum(WEIGHTS.values())
    readiness = None
    cap_reason = None
    if evaluated:
        readiness = sum(WEIGHTS[k] * float(v.score or 0.0) for k, v in evaluated.items()) / sum(
            WEIGHTS[k] for k in evaluated
        )
        missing_essential = [k for k in ESSENTIAL if cats[k].score is None]
        if missing_essential:
            readiness = min(readiness, 60.0)
            cap_reason = "essential evidence missing: " + ", ".join(missing_essential)
        elif coverage < 1:
            readiness = min(readiness, 90.0)
            cap_reason = "not every category could be evaluated"
        if readiness >= 100 and any(v.deviations for v in cats.values()):
            readiness = 99.0
    confidence = "high" if coverage >= 0.9 else "medium" if coverage >= 0.6 else "low"

    # ---------------------------------------------------------------- observed fidelity
    oe = CategoryScore(
        "output_equivalence",
        None,
        "latest validation of a replay of this run: exact 100, within tolerance 95, statistically consistent 80, partially reproduced = 70 x share of passed dataset checks, failed = 50 x share of passed dataset checks",
    )
    observed = None
    basis = "no validated replay of this run"
    validations = [v for v in repo.store.list_validations(run_id) if v["original_run"] == run_id]
    if validations:
        latest = validations[-1]
        data = repo.objects.get_json(latest["result_hash"])
        checks = [ch for ch in data.get("checks", []) if ch["category"] == "rows"]
        passed = sum(1 for ch in checks if ch["outcome"] == "passed")
        share = passed / len(checks) if checks else 0.0
        cls = latest["classification"]
        observed = {
            "exact match under the declared comparison policy": 100.0,
            "equivalent within tolerance": 95.0,
            "statistically consistent": 80.0,
            "partially reproduced": 70.0 * share,
            "not reproduced": 50.0 * share,
        }.get(cls)
        basis = f"validation {latest['validation_id']} ({latest['outcome']}, {cls})"
        oe.score = observed
        oe.factors.append(basis)
        oe.factors.append(f"{passed}/{len(checks)} dataset checks passed")
        if observed is None:
            oe.missing.append("the latest validation was inconclusive")
    else:
        oe.missing.append("no replay of this run has been validated")
        oe.recommendations.append("replay with validate=True to measure fidelity")
    report = FidelityReport(run_id, cats, readiness, cap_reason, observed, basis, confidence, coverage, oe)
    if persist and readiness is not None:
        repo.store.update_run(run_id, fidelity=round(readiness, 1))
    return report


def schema_columns(schema_json: str | None) -> list[str]:
    if not schema_json:
        return []
    return [f["name"] for f in safe_loads(schema_json).get("fields", [])]
