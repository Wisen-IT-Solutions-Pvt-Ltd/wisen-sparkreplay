from wisen_sparkreplay.environment import (
    capture_environment,
    compare_environments,
    dockerfile_candidate,
    requirements_txt,
)
from wisen_sparkreplay.models import EnvironmentManifest, EnvValue, Outcome, Provenance, Severity
from wisen_sparkreplay.validation import Check, _verdict


def env(**values):
    m = EnvironmentManifest(
        captured_at="2026-01-01T00:00:00+00:00",
        values={k: EnvValue(value=v, provenance=Provenance.OBSERVED) for k, v in values.items()},
    )
    return m


def test_capture_without_spark_marks_missing_values():
    m = capture_environment(None, packages=True)
    assert m.values["python.version"].provenance == Provenance.OBSERVED
    assert m.values["spark.version"].provenance == Provenance.MISSING
    assert "pydantic" in m.packages
    # only allowlisted variables, never the whole environment
    assert set(m.env_vars) <= set(
        __import__("wisen_sparkreplay.security.redaction", fromlist=["x"]).DEFAULT_ENV_ALLOWLIST
    )


def test_compare_environment_severities():
    a = env(**{"spark.version": "3.5.1", "python.version": "3.11.4", "java.version": "17.0.2"})
    b = env(**{"spark.version": "4.0.0", "python.version": "3.11.9", "java.version": "21.0.1"})
    a.sql_conf = {"spark.sql.session.timeZone": "UTC"}
    b.sql_conf = {"spark.sql.session.timeZone": "Asia/Kolkata"}
    diffs = {d.key: d for d in compare_environments(a, b).differences}
    assert diffs["spark.version"].severity == Severity.HIGH
    assert "python.version" not in diffs  # same minor
    assert diffs["java.version"].severity == Severity.MEDIUM
    assert diffs["spark.sql.session.timeZone"].severity == Severity.HIGH
    assert not compare_environments(a, a).differences


def test_reproduction_candidates_are_text_only():
    m = env(**{"python.version": "3.12.1", "java.version": "17.0.1"})
    m.packages = {"pyspark": "4.0.0", "pyarrow": "17.0.0"}
    assert "pyspark==4.0.0" in requirements_txt(m)
    assert "FROM python:3.12-slim" in dockerfile_candidate(m) and "openjdk-17" in dockerfile_candidate(m)


def c(cat, outcome, mode=None):
    return Check("x", cat, outcome, details={"mode": mode} if mode else {})


POLICY = {"numeric_tolerance": 0, "require_all_snapshots": True}


def test_verdict_never_passes_without_data_evidence():
    assert _verdict([c("graph", Outcome.PASSED)], POLICY) == (Outcome.INCONCLUSIVE, "not evaluated")
    assert _verdict([c("rows", Outcome.NOT_EXECUTED)], POLICY) == (Outcome.INCONCLUSIVE, "not evaluated")


def test_verdict_missing_artifacts_make_it_inconclusive():
    out = _verdict([c("rows", Outcome.PASSED), c("rows", Outcome.NOT_EXECUTED)], POLICY)
    assert out == (Outcome.INCONCLUSIVE, "partially reproduced")


def test_verdict_failure_and_classes():
    assert _verdict([c("rows", Outcome.PASSED), c("rows", Outcome.FAILED)], POLICY) == (
        Outcome.FAILED,
        "partially reproduced",
    )
    assert _verdict([c("rows", Outcome.FAILED)], POLICY) == (Outcome.FAILED, "not reproduced")
    assert _verdict([c("rows", Outcome.PASSED)], POLICY)[1] == "exact match under the declared comparison policy"
    assert (
        _verdict([c("rows", Outcome.PASSED)], {**POLICY, "numeric_tolerance": 1e-6})[1] == "equivalent within tolerance"
    )
    assert _verdict([c("rows", Outcome.PASSED, "statistical")], POLICY)[1] == "statistically consistent"
    # environment drift is informational only
    assert _verdict([c("rows", Outcome.PASSED), c("environment", Outcome.INCONCLUSIVE)], POLICY)[0] == Outcome.PASSED
