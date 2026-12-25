# Recording and instrumentation

## Sessions

```python
with replay.record("customer_etl", run_id="run_001", level="selective",
                   params={"region": "IN"}, labels={"owner": "data-eng"}) as run:
    ...
```

`level` is metadata, lightweight, selective (default) or full. On exit the run becomes
completed, failed (exception, with a failure signature and redacted message) or interrupted
(Ctrl+C), or partially_recorded (a snapshot failed or a budget was hit). Its manifest is then
written once.

## Inputs

| Call | Re-readable at replay | Reproducibility |
|---|---|---|
| `run.track(df, name=...)` | no | mutable (files listed with size/mtime) or unknown |
| `run.track(df, name=..., snapshot=True)` | from the capture | immutable captured snapshot |
| `run.source(name, format="parquet", path=...)` | yes (needs approval, never strict) | mutable source |
| `run.source(name, format="delta", path=...)` | yes, pinned to the latest committed version | verified immutable version |
| `run.source(name, format="iceberg", table=..., version={"snapshot-id": ...})` | yes | verified immutable version |
| `run.source(name, format="kafka", options={"startingOffsets": "{...}", "endingOffsets": "{...}"})` | while retained | partially reproducible |

Credentials in `options` are used for the read and never stored; a re-read asks for them via
`source_options=`.

## Steps

Tracked frames record the allowlisted DataFrame methods (see
[operations](../reference/operations.md)), grouped aggregations (`groupBy/rollup/cube` +
optional `pivot` + `agg/count/sum/avg/min/max/applyInPandas`), `na.fill/drop/replace`,
`transform`, and temp views. Anything else passes through to PySpark and is recorded as
`untracked:<method>` (not replayable).

```python
joined = customers.join(orders, expr("id = customer_id"), "inner").named("customer_join")
enriched = run.apply("normalize_customer", joined, name="normalized")  # registered function
with run.stage("aggregation"):
    out = enriched.groupBy("country").agg({"total": "sum"}).named("final_aggregation")
```

Arguments are stored as structured JSON: strings, numbers, `expr("...")`, tuples, dicts,
types, dates, other tracked frames (`$input`), registered callables. Column objects are stored
as display text and make the step non-replayable from its descriptor (PySpark has no lossless
Column serialization; Spark 4 prints Columns in an internal prefix form).

## Actions

`count`, `collect`, `take`, `first`, `head`, `show`, `toPandas`, `foreach`, `foreachPartition`,
`checkpoint`, `localCheckpoint` and `df.write...` terminals run through the recorder: start
and end time, duration, Spark job ids (job groups, classic Spark only), stage/task counts read
from the status tracker, failure, side-effect class (driver collect, external write, catalog
write, executor user code) and destination. Results are not stored (only counts/sizes).

## Parameters, seeds and time

```python
as_of = run.now("as_of")     # recorded; a replay of this run gets the same value back
seed = run.seed()            # recorded random seed
region = run.param("region", "IN")
```

## Laziness and cost

Defining a step captures its schema (Catalyst analysis, no Spark job). Plans are captured with
`explain()` at actions and snapshots (`plan_capture: boundaries`) or for every step (`all`).
Only actions you run and snapshots you request start Spark jobs. Durations belong to actions;
Spark fuses transformations, so there is no per-transformation timing.

## Limitations

`isinstance(tracked, DataFrame)` is False: pass `tracked.df` to code that type-checks. Use
`tracked.hint("broadcast")` instead of `F.broadcast(tracked)`. Python code between Spark calls
is not recorded.
