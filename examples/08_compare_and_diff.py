"""Compare two executions and diff their outputs (keyed, with tolerance)."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay, expr

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("08"))
for run_id, factor in (("run_001", "1.0"), ("run_002", "1.0000001")):
    with replay.record("customer_etl", run_id=run_id) as run:
        src = run.track(customers(spark), name="customers", snapshot=True)
        out = src.groupBy("country").agg(expr(f"sum(amount) * {factor} AS revenue")).named("customer_summary")
        run.snapshot(out, "customer_summary")

comparison = replay.compare(baseline="run_001", candidate="run_002")
comparison.show_changes()
diff = replay.diff(left="run_001/customer_summary", right="run_002/customer_summary", keys=["country"])
diff.summary()
diff.show_differences(limit=20)
tolerant = replay.diff("run_001/customer_summary", "run_002/customer_summary", keys=["country"], numeric_tolerance=1e-3)
print("equal within 1e-3:", tolerant.equal)
