"""Strict full replay from captured inputs, validated against the original."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay, expr

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("03"))
with replay.record("customer_etl", run_id="run_2026_001") as run:
    src = run.track(customers(spark), name="customers", snapshot=True)
    out = src.filter("active").groupBy("country").agg(expr("sum(amount) AS revenue")).named("summary")
    run.snapshot(out, "summary")

result = replay.replay(run_id="run_2026_001", mode="strict", validate=True)
result.summary()
result.validation.assert_equivalent()  # applies to the declared policy and the compared artifacts only
print(result.validation.classification)
