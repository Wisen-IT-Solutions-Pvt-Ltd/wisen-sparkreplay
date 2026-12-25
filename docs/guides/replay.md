# Replay (full, selective, SQL and UDFs)

```python
result = replay.replay(run_id="run_2026_001", mode="strict", validate=True)
result.summary()
```

## Modes

| Mode | Accepts |
|---|---|
| strict | only captured inputs or pinned immutable versions, registered code with matching source, same Spark minor version, recorded environment |
| compatible | + verified-compatible deviations (changed code reported, unverifiable re-reads with approval) |
| best_effort | + every deviation possible (changed source files), each reported |
| snapshot_only | reconstruction from snapshots only |
| metadata_only | graph and schemas, no Spark |

## Selective replay

```python
result = replay.replay(run_id="run_2026_001", from_transformation="customer_join",
                       to_transformation="final_aggregation", reuse_snapshots=True)
```

Steps from `customer_join` to `final_aggregation` are recomputed. Their inputs come from the
nearest complete snapshots or are recomputed from captured sources. Use `targets=[...]` for
several outputs. `replay.plan_replay(...)` or `sparkreplay replay RUN --dry-run` shows the
plan: per-step strategy, blockers, deviations, approvals, original side effects and relative
cost indicators.

## Inputs and writes

- `inputs={"customers": df}` replaces a source (reported as a deviation).
- `allow_source_reread=True, approved=True` re-reads a mutable source outside strict mode.
- Writes of the original run are never repeated. `replay_writes="isolated"` captures the data
  that was written as `output__<action>` snapshots of the replay run.

## Execution

Replays run in `spark.newSession()` with recorded result-affecting SQL settings (time zone,
ANSI mode, parser policy...) re-applied, registered UDFs installed, a runtime budget
(`replay.max_runtime_seconds`, which cancels the job group) and an optional
`CancellationToken`. Each replay is a new run (kind replay) whose steps carry provenance
labels (recomputed, reused_snapshot, captured_input, override...). Targets that were *reused*
from history are recorded as `reused` snapshots and are never counted as reproduced.

## SQL and UDFs

```python
replay.register_udf(clean_name, name="clean_name", return_type="string", version="1.0.0")
customers.createOrReplaceTempView("customers")
names = run.sql("SELECT clean_name(name) AS name FROM customers", name="clean_names")
```

Read-only SQL over recorded views is replayable. DDL/DML is executed during the recording,
recorded as a catalog write and never replayed. Catalog tables that are not recorded views
make the step non-replayable. Functions and UDFs replay through the registry, so register them
in the replaying process, for example by importing your module (`sparkreplay replay --register
my_pipeline.functions`). Nothing is unpickled.

## Pipeline code on recorded inputs

```python
candidate = replay.replay(baseline, pipeline=lambda run, inputs: current_pipeline(run, inputs))
```

The current code runs on the baseline's captured inputs in a new run. Recorded parameters,
seeds and times are substituted. Validate it against the baseline (see [CI/CD](cicd.md)).
