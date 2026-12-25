"""Replay-based regression checks for CI pipelines.

``run_gate`` validates a candidate run against a baseline (a tag such as
``production-baseline-v1``, a commit or a run id), checks environment drift, graph changes and
diagnostic findings, and returns a ``GateResult`` with CI exit codes:

* 0  passed
* 1  failed (validation failed or a blocking finding)
* 2  inconclusive (treated as failure unless ``allow_inconclusive``)
* 3  configuration or usage error (raised by the CLI)

CI jobs must run in isolated test environments: candidate pipelines read the baseline's
*captured inputs* (``replay.replay(baseline, pipeline=...)``), and nothing is written outside
the replay repository. No production credentials are needed or read.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .models import Outcome, Severity
from .reporting import findings_junit

if TYPE_CHECKING:
    from .replay_api import SparkReplay
    from .validation import ValidationResult


@dataclass
class GateResult:
    baseline: str
    candidate: str
    passed: bool
    exit_code: int
    reasons: list[str] = field(default_factory=list)
    validation: ValidationResult | None = None
    findings: list[dict[str, Any]] = field(default_factory=list)
    environment: list[dict[str, Any]] = field(default_factory=list)
    graph: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "baseline": self.baseline,
            "candidate": self.candidate,
            "passed": self.passed,
            "exit_code": self.exit_code,
            "reasons": self.reasons,
            "validation": self.validation.as_dict() if self.validation else None,
            "findings": self.findings,
            "environment": self.environment,
            "graph": self.graph,
        }

    def junit_xml(self) -> str:
        parts = []
        if self.validation is not None:
            parts.append(self.validation.junit_xml("sparkreplay.validation"))
        parts.append(findings_junit(self.findings, suite="sparkreplay.findings"))
        bodies = [p.split("\n", 1)[1] for p in parts]
        return '<?xml version="1.0" encoding="UTF-8"?>\n<testsuites>\n' + "".join(bodies) + "</testsuites>\n"


def run_gate(
    replay: SparkReplay,
    *,
    baseline: str,
    candidate: str,
    policy: dict[str, Any] | None = None,
    fail_on_severity: str = "high",
    max_env_severity: str | None = None,
    require_same_graph: bool = False,
    allow_inconclusive: bool = False,
) -> GateResult:
    base = replay.resolve(baseline)
    cand = replay.resolve(candidate)
    reasons: list[str] = []
    validation = replay.validate(original=base, replayed=cand, policy=policy)
    if validation.outcome == Outcome.FAILED:
        reasons.append(f"validation failed ({validation.classification})")
    elif validation.outcome != Outcome.PASSED:
        reasons.append(f"validation {validation.outcome.value} ({validation.classification})")
    threshold = Severity(fail_on_severity)
    diag = replay.diagnose(cand, baseline=base)
    blocking = [f for f in diag.findings if f.severity.rank >= threshold.rank]
    if blocking:
        reasons.append(
            f"{len(blocking)} finding(s) at or above {threshold.value}: "
            + ", ".join(sorted({f.rule_id for f in blocking}))[:300]
        )
    cmp = replay.compare(baseline=base, candidate=cand)
    env = cmp.environment.get("differences", [])
    if max_env_severity is not None:
        limit = Severity(max_env_severity)
        too_much = [d for d in env if Severity(d["severity"]).rank > limit.rank]
        if too_much:
            reasons.append(f"environment drift above {limit.value}: " + ", ".join(d["key"] for d in too_much[:10]))
    if require_same_graph and (
        cmp.structural.get("added") or cmp.structural.get("removed") or cmp.structural.get("changed")
    ):
        reasons.append("transformation graph changed")
    failed = (
        validation.outcome == Outcome.FAILED
        or bool(blocking)
        or any(r.startswith(("environment drift", "transformation graph")) for r in reasons)
    )
    inconclusive = validation.outcome not in (Outcome.PASSED, Outcome.FAILED)
    if failed:
        code = 1
    elif inconclusive and not allow_inconclusive:
        code = 2
    else:
        code = 0
    return GateResult(
        base,
        cand,
        code == 0,
        code,
        reasons,
        validation,
        [f.model_dump(mode="json") for f in diag.findings],
        env,
        cmp.structural,
    )


CI_TEMPLATES = {
    "github": """# .github/workflows/replay-regression.yml
name: Replay regression
on: [pull_request]
jobs:
  replay:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: {python-version: "3.12"}
      - uses: actions/setup-java@v4
        with: {distribution: temurin, java-version: "17"}
      - run: pip install "wisen-sparkreplay[spark,duckdb]" -e .
      # The repository with the recorded baseline (captured inputs, no production credentials)
      - run: python ci/replay_candidate.py   # records the candidate run from the baseline inputs
      - run: sparkreplay --repo ./spark-replay ci check --baseline production-baseline-v1 --candidate latest:customer_etl --junit replay-junit.xml
      - uses: actions/upload-artifact@v4
        if: always()
        with: {name: replay-junit, path: replay-junit.xml}
""",
    "gitlab": """replay-regression:
  image: python:3.12
  before_script:
    - apt-get update && apt-get install -y openjdk-17-jre-headless
    - pip install "wisen-sparkreplay[spark,duckdb]" -e .
  script:
    - python ci/replay_candidate.py
    - sparkreplay --repo ./spark-replay ci check --baseline production-baseline-v1 --candidate latest:customer_etl --junit replay-junit.xml
  artifacts:
    when: always
    reports: {junit: replay-junit.xml}
""",
    "jenkins": """pipeline {
  agent any
  stages {
    stage('Replay regression') {
      steps {
        sh 'pip install "wisen-sparkreplay[spark,duckdb]" -e .'
        sh 'python ci/replay_candidate.py'
        sh 'sparkreplay --repo ./spark-replay ci check --baseline production-baseline-v1 --candidate latest:customer_etl --junit replay-junit.xml'
      }
    }
  }
  post { always { junit 'replay-junit.xml' } }
}
""",
    "azure": """steps:
  - task: UsePythonVersion@0
    inputs: {versionSpec: '3.12'}
  - script: pip install "wisen-sparkreplay[spark,duckdb]" -e .
  - script: python ci/replay_candidate.py
  - script: sparkreplay --repo ./spark-replay ci check --baseline production-baseline-v1 --candidate latest:customer_etl --junit replay-junit.xml
  - task: PublishTestResults@2
    condition: always()
    inputs: {testResultsFiles: replay-junit.xml}
""",
    "generic": """# Any CI system: exit code 0 = passed, 1 = failed, 2 = inconclusive, 3 = usage error
pip install "wisen-sparkreplay[spark,duckdb]"
python ci/replay_candidate.py
sparkreplay --repo ./spark-replay ci check --baseline production-baseline-v1 --candidate latest:customer_etl --junit replay-junit.xml --json gate.json
""",
}
