"""Replay diagnostic rule framework.

A rule declares what it checks, which evidence it needs, its severity and confidence, the
replay impact, a remediation and how to validate the fix. Rules only read recorded evidence
(and, when supplied, the current environment or a baseline run); they never run Spark jobs.
A rule whose required evidence is missing is reported as *not evaluated*, never as passing.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING, Any

from ..graph import ExecutionGraph
from ..models import EnvironmentManifest, Finding, Severity

if TYPE_CHECKING:
    from ..config import ReplayPolicy
    from ..determinism import DeterminismReport
    from ..functions import FunctionRegistry
    from ..repository import Repository

log = logging.getLogger("wisen_sparkreplay.rules")

EVIDENCE = (
    "manifest",
    "graph",
    "snapshots",
    "sources",
    "actions",
    "events",
    "environment",
    "current_environment",
    "baseline",
    "registry",
    "integrity",
)


@dataclass
class RuleHit:
    message: str
    node: str | None = None
    evidence: list[str] = field(default_factory=list)
    severity: Severity | None = None
    confidence: str | None = None


@dataclass(frozen=True)
class Rule:
    id: str
    name: str
    category: str
    severity: Severity
    description: str
    replay_impact: str
    remediation: str
    check: Callable[[RuleContext], Iterable[RuleHit]]
    requires: tuple[str, ...] = ("graph",)
    applicability: str = "every recorded run"
    validation: str = "re-run the diagnostics on a new recording"
    confidence: str = "high"
    spark_versions: str = "3.4+"

    def describe(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "category": self.category,
            "severity": self.severity.value,
            "confidence": self.confidence,
            "description": self.description,
            "applicability": self.applicability,
            "requires": list(self.requires),
            "replay_impact": self.replay_impact,
            "remediation": self.remediation,
            "validation": self.validation,
            "spark_versions": self.spark_versions,
        }


class RuleContext:
    """Lazily loaded evidence for one run."""

    def __init__(
        self,
        repo: Repository,
        run_id: str,
        *,
        policy: ReplayPolicy,
        registry: FunctionRegistry | None = None,
        current_environment: EnvironmentManifest | None = None,
        baseline_run: str | None = None,
        verify_integrity: bool = False,
    ) -> None:
        self.repo = repo
        self.run_id = run_id
        self.policy = policy
        self.registry = registry
        self.current_environment = current_environment
        self.baseline_run = baseline_run
        self.verify_integrity = verify_integrity

    @cached_property
    def run(self) -> Any:
        return self.repo.store.get_run(self.run_id)

    @cached_property
    def graph(self) -> ExecutionGraph:
        return ExecutionGraph.from_repo(self.repo, self.run_id)

    @cached_property
    def nodes(self) -> list[Any]:
        return list(self.graph.nodes.values())

    @cached_property
    def snapshots(self) -> list[Any]:
        return self.graph.snapshots

    @cached_property
    def sources(self) -> list[Any]:
        return self.repo.store.list_sources(self.run_id)

    @cached_property
    def actions(self) -> list[Any]:
        return self.graph.actions

    @cached_property
    def events(self) -> list[Any]:
        return self.repo.store.list_events(self.run_id)

    @cached_property
    def manifest(self) -> dict[str, Any] | None:
        if not self.run.manifest_hash:
            return None
        try:
            data = self.repo.objects.get_json(self.run.manifest_hash)
        except Exception:  # noqa: BLE001 - reported by the integrity rule
            return None
        return data if isinstance(data, dict) else None

    @cached_property
    def environment(self) -> EnvironmentManifest | None:
        if not self.run.environment_hash:
            return None
        try:
            return EnvironmentManifest.model_validate(self.repo.objects.get_json(self.run.environment_hash))
        except Exception:  # noqa: BLE001
            return None

    @cached_property
    def baseline(self) -> Any:
        if not self.baseline_run:
            return None
        return self.repo.store.get_run(self.baseline_run)

    @cached_property
    def baseline_graph(self) -> ExecutionGraph | None:
        if not self.baseline_run:
            return None
        return ExecutionGraph.from_repo(self.repo, self.baseline_run)

    @cached_property
    def baseline_environment(self) -> EnvironmentManifest | None:
        b = self.baseline
        if b is None or not b.environment_hash:
            return None
        return EnvironmentManifest.model_validate(self.repo.objects.get_json(b.environment_hash))

    @cached_property
    def determinism(self) -> DeterminismReport:
        from ..determinism import analyze_run

        return analyze_run(self.repo, self.run_id)

    @cached_property
    def comparison_environment(self) -> tuple[EnvironmentManifest | None, str]:
        """The environment the recording is compared with: current, else the baseline's."""
        if self.current_environment is not None:
            return self.current_environment, "current"
        if self.baseline_environment is not None:
            return self.baseline_environment, "baseline"
        return None, "none"

    def has(self, evidence: str) -> bool:
        if evidence in ("graph", "snapshots", "sources", "actions", "events", "registry"):
            return evidence != "registry" or self.registry is not None
        if evidence == "manifest":
            return self.manifest is not None
        if evidence == "environment":
            return self.environment is not None
        if evidence == "current_environment":
            return self.environment is not None and self.comparison_environment[0] is not None
        if evidence == "baseline":
            return self.baseline_run is not None
        if evidence == "integrity":
            return self.verify_integrity
        return False

    def node_name(self, node_id: str | None) -> str | None:
        if node_id is None:
            return None
        n = self.graph.nodes.get(node_id)
        return n.name if n else node_id


@dataclass
class RuleReport:
    run_id: str
    findings: list[Finding]
    evaluated: list[str]
    not_evaluated: dict[str, str]
    errors: dict[str, str]

    def by_severity(self, minimum: Severity = Severity.INFO) -> list[Finding]:
        return [f for f in self.findings if f.severity.rank >= minimum.rank]

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "findings": [f.model_dump(mode="json") for f in self.findings],
            "evaluated": len(self.evaluated),
            "not_evaluated": self.not_evaluated,
            "errors": self.errors,
        }


class RuleRegistry:
    def __init__(self) -> None:
        self._rules: dict[str, Rule] = {}

    def add(self, rule: Rule) -> Rule:
        if rule.id in self._rules:
            raise ValueError(f"duplicate rule id {rule.id}")
        self._rules[rule.id] = rule
        return rule

    def rule(
        self,
        id: str,
        name: str,
        category: str,
        severity: Severity,
        description: str,
        replay_impact: str,
        remediation: str,
        **kw: Any,
    ) -> Callable[[Callable[[RuleContext], Iterable[RuleHit]]], Callable[[RuleContext], Iterable[RuleHit]]]:
        def deco(fn: Callable[[RuleContext], Iterable[RuleHit]]) -> Callable[[RuleContext], Iterable[RuleHit]]:
            self.add(Rule(id, name, category, severity, description, replay_impact, remediation, fn, **kw))
            return fn

        return deco

    def __iter__(self) -> Any:
        return iter(sorted(self._rules.values(), key=lambda r: r.id))

    def __len__(self) -> int:
        return len(self._rules)

    def get(self, rule_id: str) -> Rule:
        return self._rules[rule_id]

    def categories(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for r in self._rules.values():
            out[r.category] = out.get(r.category, 0) + 1
        return dict(sorted(out.items()))

    def evaluate(
        self, ctx: RuleContext, *, categories: set[str] | None = None, disabled: set[str] | None = None
    ) -> RuleReport:
        findings: list[Finding] = []
        evaluated: list[str] = []
        skipped: dict[str, str] = {}
        errors: dict[str, str] = {}
        for rule in self:
            if disabled and rule.id in disabled:
                skipped[rule.id] = "disabled"
                continue
            if categories and rule.category not in categories:
                continue
            missing = [e for e in rule.requires if not ctx.has(e)]
            if missing:
                skipped[rule.id] = "missing evidence: " + ", ".join(missing)
                continue
            try:
                hits = list(rule.check(ctx))
            except Exception as exc:
                errors[rule.id] = f"{type(exc).__name__}: {exc}"[:500]
                log.debug("rule %s failed", rule.id, exc_info=True)
                continue
            evaluated.append(rule.id)
            for h in hits:
                findings.append(
                    Finding(
                        rule_id=rule.id,
                        title=rule.name,
                        category=rule.category,
                        severity=h.severity or rule.severity,
                        confidence=h.confidence or rule.confidence,
                        message=h.message,
                        node=h.node,
                        evidence=h.evidence,
                        replay_impact=rule.replay_impact,
                        remediation=rule.remediation,
                        validation=rule.validation,
                    )
                )
        findings.sort(key=lambda f: (-f.severity.rank, f.rule_id, f.node or ""))
        return RuleReport(ctx.run_id, findings, evaluated, skipped, errors)
