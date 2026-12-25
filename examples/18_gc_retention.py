"""Garbage collection: dry-run plan, protections, approved apply."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("18"))
for i in range(3):
    with replay.record("etl", run_id=f"run_{i}") as run:
        run.snapshot(run.track(customers(spark), name="c"), "c")
replay.tag(run_id="run_0", name="keep-me")
plan = replay.gc.plan(older_than_days=0, preserve_tags=True, preserve_commits=True)
plan.preview()
print(replay.gc.apply(plan, approved=True))
print(replay.storage_usage()["snapshot_bytes"], replay.storage_recommendations())
