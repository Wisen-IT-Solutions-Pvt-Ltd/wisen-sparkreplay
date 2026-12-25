"""Policies from YAML with profiles, per-pipeline sections and overrides (no Spark)."""

from _common import OUT

from wisen_sparkreplay import load_policy

(OUT).mkdir(parents=True, exist_ok=True)
path = OUT / "policy.yaml"
path.write_text(
    """
snapshots: {max_snapshot_count: 20, fingerprint: true}
privacy: {sensitive_columns: [email]}
profiles:
  ci: {replay: {mode: strict}, validation: {numeric_tolerance: 0.000001}}
pipelines:
  customer_etl: {recording: {mode: full}, snapshots: {strategy: named}}
"""
)
policy = load_policy(path, profile="ci", overrides=["replay.max_runtime_seconds=600"])
print(policy.replay.mode, policy.validation.numeric_tolerance, policy.replay.max_runtime_seconds)
print(policy.for_pipeline("customer_etl").recording.mode.value, policy.fingerprint()[:12])
