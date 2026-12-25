# Quick start

The examples below are excerpts of `examples/01` to `examples/09`, which run as they are.

## 1. Record

```python
from wisen_sparkreplay import SparkReplay, expr

replay = SparkReplay(spark=spark, repository="./spark-replay")

with replay.record("customer_etl", run_id="run_001") as run:
    source = run.track(spark.read.parquet("customers.parquet"), name="customers", snapshot=True)
    filtered = source.filter("active = true").named("filtered_customers")
    run.snapshot(filtered, name="filtered_customers")
    result = filtered.groupBy("country").agg(expr("count(*) AS customers")).named("customer_summary")
    run.snapshot(result, name="customer_summary")

print(run.id)
```

- `run.track(..., snapshot=True)` captures the input rows: replays can start from them.
- `.named(...)` gives steps stable names for replay boundaries, debugging and comparison.
- `run.snapshot(...)` writes a full snapshot (a Spark job you asked for).
- Use `expr("...")` (or string arguments) instead of Column objects for steps you want to
  replay: PySpark has no lossless Column serialization.

## 2. Inspect, offline

```python
replay = SparkReplay(repository="./spark-replay")          # no Spark session
for run in replay.history(pipeline="customer_etl"):
    print(run.id, run.status)
replay.snapshot(run_id="run_001", name="customer_summary").preview(limit=10).show()
print(replay.graph("run_001").to_mermaid())
```

## 3. Replay and validate

```python
result = replay.replay(run_id="run_001", mode="strict", validate=True)
result.summary()
result.validation.assert_equivalent()
```

## 4. Selective replay

```python
result = replay.replay(run_id="run_001", from_transformation="filtered_customers", reuse_snapshots=True)
```

## 5. Compare

```python
comparison = replay.compare(baseline="run_001", candidate="run_002")
comparison.show_changes()
diff = replay.diff(left="run_001/customer_summary", right="run_002/customer_summary", keys=["country"])
diff.summary()
```

## 6. From the command line

```bash
sparkreplay history
sparkreplay replay run_001 --dry-run
sparkreplay --spark-master "local[4]" replay run_001 --approve
sparkreplay validate run_001 run_002
```
