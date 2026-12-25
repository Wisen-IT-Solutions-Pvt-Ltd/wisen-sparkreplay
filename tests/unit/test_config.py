import pytest

from wisen_sparkreplay.config import load_policy, parse_overrides
from wisen_sparkreplay.exceptions import ConfigurationError
from wisen_sparkreplay.models import RecordingLevel


def test_defaults_are_least_intrusive():
    p = load_policy()
    assert p.replay.mode == "strict"
    assert not p.replay.allow_source_reread and not p.replay.allow_external_writes
    assert p.replay.require_approval
    assert p.recording.mode == RecordingLevel.SELECTIVE
    assert p.snapshots.strategy == "explicit"
    assert not p.ai.enabled and not p.privacy.capture_raw_records


def test_unknown_keys_rejected():
    with pytest.raises(ConfigurationError, match="replay.mod"):
        load_policy({"replay": {"mod": "strict"}})


def test_spec_example_policy_loads(tmp_path):
    f = tmp_path / "p.yaml"
    f.write_text(
        """
repository: {location: "./spark-replay", backend: local}
recording: {mode: selective, capture_environment: true, capture_execution_plans: true, capture_runtime_metrics: true}
snapshots: {format: parquet, strategy: explicit, max_total_size_gb: 20, max_snapshot_count: 50}
replay: {mode: strict, allow_source_reread: false, allow_external_writes: false, require_approval: true, max_runtime_seconds: 3600}
validation: {compare_schema: true, compare_rows: true, numeric_tolerance: 0.000001}
privacy: {redact_credentials: true, capture_raw_records: false, sensitive_columns: [email, phone_number]}
retention: {days: 30, preserve_tagged_runs: true}
ai: {enabled: false}
"""
    )
    p = load_policy(f)
    assert p.sensitive_columns == {"email", "phone_number"}
    assert p.validation.numeric_tolerance == 1e-6


def test_extends_profiles_pipelines_and_overrides(tmp_path):
    (tmp_path / "base.yaml").write_text("snapshots: {max_snapshot_count: 5}\nreplay: {mode: strict}\n")
    (tmp_path / "child.yaml").write_text(
        "extends: base.yaml\nprofiles: {ci: {replay: {mode: compatible}}}\npipelines: {etl: {snapshots: {max_snapshot_count: 9}}}\n"
    )
    p = load_policy(tmp_path / "child.yaml", profile="ci", overrides=["replay.max_runtime_seconds=60"])
    assert p.snapshots.max_snapshot_count == 5
    assert p.replay.mode == "compatible"
    assert p.replay.max_runtime_seconds == 60
    assert p.for_pipeline("etl").snapshots.max_snapshot_count == 9
    assert p.for_pipeline("other").snapshots.max_snapshot_count == 5
    assert (
        p.fingerprint()
        == load_policy(tmp_path / "child.yaml", profile="ci", overrides=["replay.max_runtime_seconds=60"]).fingerprint()
    )


def test_extends_cycle_detected(tmp_path):
    (tmp_path / "a.yaml").write_text("extends: b.yaml\n")
    (tmp_path / "b.yaml").write_text("extends: a.yaml\n")
    with pytest.raises(ConfigurationError, match="cycle"):
        load_policy(tmp_path / "a.yaml")


def test_privacy_wins_over_convenience():
    p = load_policy({"ai": {"include_sample_rows": True}, "privacy": {"capture_raw_records": False}})
    assert p.ai.include_sample_rows is False
    with pytest.raises(ConfigurationError, match="redact_credentials"):
        load_policy({"privacy": {"redact_credentials": False}})


def test_unknown_profile():
    with pytest.raises(ConfigurationError, match="profile"):
        load_policy({}, profile="nope")


def test_parse_overrides_types():
    assert parse_overrides(["a.b=true", "a.c=3", "a.d=1.5", "a.e=null", "a.f=[x, y]", "a.g=text"]) == {
        "a": {"b": True, "c": 3, "d": 1.5, "e": None, "f": ["x", "y"], "g": "text"}
    }
    with pytest.raises(ConfigurationError):
        parse_overrides(["novalue"])
