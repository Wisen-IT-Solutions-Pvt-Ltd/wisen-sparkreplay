"""Recover a failed run from its last persisted checkpoint with a corrected function."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("11"))


@replay.register_function(name="enrich", version="1.0.0")
def enrich(df):
    from pyspark.sql import functions as F

    return df.withColumn("tier", F.when(F.col("amount") > 100, "gold").otherwise(F.raise_error("bad tier rule")))


try:
    with replay.record("customer_etl", run_id="failed_run_001") as run:
        src = run.track(customers(spark), name="customers", snapshot=True)
        active = src.filter("active").named("active")
        run.checkpoint(active, "active_checkpoint")
        run.snapshot(run.apply("enrich", active, name="enriched"), "enriched")
except Exception as exc:
    print("pipeline failed:", type(exc).__name__)

failed = replay.runs.get("failed_run_001")
plan = replay.create_recovery_plan(failed)
plan.preview()


def enrich_fixed(df):
    from pyspark.sql import functions as F

    return df.withColumn("tier", F.when(F.col("amount") > 100, "gold").otherwise("standard"))


recovered = replay.recover(plan, approved=True, corrected={"enriched": enrich_fixed})
recovered.summary()
