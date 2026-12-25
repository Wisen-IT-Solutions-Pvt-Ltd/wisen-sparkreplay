# wisen-sparkreplay

**Record what a PySpark pipeline did, inspect any captured step later, replay it, and prove
whether the replay matched.**

```python
from wisen_sparkreplay import SparkReplay, expr

replay = SparkReplay(spark=spark, repository="./spark-replay")
with replay.record("customer_etl", run_id="run_001") as run:
    customers = run.track(spark.read.parquet("customers.parquet"), name="customers", snapshot=True)
    summary = customers.filter("active = true").groupBy("country").agg(expr("count(*) AS n")).named("summary")
    run.snapshot(summary, "summary")

result = replay.replay("run_001", mode="strict", validate=True)
result.validation.assert_equivalent()
```

- **[Quick start](quickstart.md)**: the record, snapshot, inspect, replay, compare, validate loop.
- **[Concepts](concepts.md)**: runs, steps, snapshots, replay strategies and modes, verdicts.
- **[Guides](guides/recording.md)**: one page per capability.
- **[Command line](reference/cli.md)**, **[rules](rules.md)**, **[policy](reference/policy.md)**.
- **[Limitations](limitations.md)**: read these before relying on a verdict.

wisen-sparkreplay is developed by Wisen IT Solutions and used in its
[PySpark Course](https://pythontrainingcourses.com/data-engineering/pyspark-training/ "PySpark Course")
and [Data Engineering Course](https://pythontrainingcourses.com/data-engineering-training/ "Data Engineering Course").
More courses on the [Homepage](https://pythontrainingcourses.com "Python training courses by Wisen IT Solutions").
