# Environment, dependencies, sources and determinism

## Environment capture

Captured at the start of every run (`recording.capture_environment`): Python, PySpark, Spark,
Java (from `JAVA_HOME/release`), Scala (inferred from PySpark's jars), OS, CPU architecture,
locale, time zones, Spark and SQL configuration (redacted), JVM dependency coordinates,
allowlisted environment variables, container image, deployment hints and git commit (read
from `.git`, no git process is run). Each value is marked observed, user_supplied, inferred
or missing. Add facts with `replay.record(..., environment={"cluster": "prod-a"})`.

```python
environment = replay.environment(run_id="run_2026_001")
environment.compare_current()          # drift with severities and impact
environment.export("environment.json")
environment.requirements(); environment.dockerfile(); environment.conda()   # candidates, never run
```

Matching versions do not guarantee identical behavior; drift is reported, not certified.

## Source reproducibility

| Class | Meaning |
|---|---|
| immutable_captured_snapshot | rows are in the repository |
| verified_immutable_version | Delta version / Iceberg snapshot pinned (subject to VACUUM or expiry) |
| partially_reproducible_source | Kafka offsets pinned (subject to topic retention) |
| mutable_source | files or tables that can change; size and mtime let a replay detect some changes |
| unavailable_source / unknown_source_state | nothing to reproduce it from |

Replays detect changed, missing and new files for local sources and refuse them outside
best-effort mode.

## Nondeterminism

```python
report = replay.analyze_determinism(run_id="run_2026_001")
report.show_findings()
```

30 finding types: unseeded/seeded `rand`/`randn`, `uuid`, `shuffle`, current time and date,
partition-dependent ids, input file metadata, order-sensitive `first/last` and `collect_list`,
window ties, floating-point reductions over doubles, unseeded `sample`, `limit` without
ordering, `dropDuplicates(subset)`, round-robin repartition before partition-dependent steps,
unregistered or nondeterministic functions and UDFs, mutable inputs, speculation, task
retries, time-zone dependent functions and recorded substitutions. Each is classified
detected, potential, controlled or unresolved, and lists the captured outputs it can affect.
Column display text cannot show whether a seed was given, so such matches are "potential".

## Deterministic validation

Record seeds and times (`run.seed()`, `run.now()`); replays substitute them. Repeat:

```python
replay.assess_determinism("run_2026_001", repetitions=3, policy={"keys": ["id"]})
```
runs several replays, validates them against each other and the original, and states its
scope (this environment only).
