"""Experimental branch: try an alternative step on historical data, isolated outputs."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay, expr

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("07"))
with replay.record("customer_etl", run_id="run_2026_001") as run:
    src = run.track(customers(spark), name="customers", snapshot=True)
    agg = src.filter("active").groupBy("country").agg(expr("sum(amount) AS revenue")).named("aggregation")
    run.snapshot(agg, "aggregation")


def custom_aggregation(df):
    from pyspark.sql import functions as F

    return df.groupBy("country").agg(F.sum(F.coalesce("amount", F.lit(0.0))).alias("revenue"))


branch = replay.branch(name="experiment/new-aggregation", from_run="run_2026_001", from_transformation="aggregation")
result = branch.replay(overrides={"aggregation": custom_aggregation}, validate=True)
result.summary()
print("original untouched:", replay.snapshot("run_2026_001", "aggregation").verify().ok)
