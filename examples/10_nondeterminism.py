"""Find nondeterministic constructs and control them with recorded seeds and times."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay, expr

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("10"))
with replay.record("scoring", run_id="run_001") as run:
    seed = run.seed()  # recorded; a replay gets the same value back
    as_of = run.now("as_of")  # recorded processing time
    src = run.track(customers(spark), name="customers", snapshot=True)
    noisy = src.withColumn("r", expr("rand()")).named("noisy")
    stable = src.withColumn("r", expr(f"rand({seed})")).orderBy("id").limit(3).named("sampled")
    run.snapshot(noisy, "noisy")
    run.snapshot(stable, "sampled")

report = replay.analyze_determinism(run_id="run_001")
report.show_findings()
print(as_of.isoformat(), seed)
