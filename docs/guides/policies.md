# Policies

```yaml
extends: base.yaml
recording: {mode: selective}
snapshots: {strategy: explicit, max_total_size_gb: 20}
replay: {mode: strict, allow_source_reread: false, allow_external_writes: false, require_approval: true}
privacy: {sensitive_columns: [email, phone_number]}
profiles:
  ci: {validation: {numeric_tolerance: 0.000001}}
pipelines:
  customer_etl: {recording: {mode: full}, snapshots: {strategy: named}}
transformations:
  customer_join: {checkpoint: true}
```

```python
SparkReplay(spark=spark, repository="./spark-replay", config="policy.yaml", profile="ci", overrides=["replay.max_runtime_seconds=600"])
```

Precedence: defaults < extended file < this file < profile < pipeline section < overrides.
Unknown keys are rejected. Privacy wins over convenience: `redact_credentials` cannot be
disabled, and AI sample rows are off unless raw records are allowed. The policy fingerprint
is stored with every run, and policy loads are audited. All keys are listed in
[Policy settings](../reference/policy.md).
