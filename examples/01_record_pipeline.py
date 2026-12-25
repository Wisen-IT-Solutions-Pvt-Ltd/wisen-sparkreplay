"""Record a pipeline: track inputs, name steps, snapshot outputs."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay, expr

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("01"))

with replay.record("customer_etl", run_id="run_001") as run:
    source = run.track(customers(spark), name="customers", snapshot=True)  # capture the input rows
    filtered = source.filter("active = true").named("filtered_customers")
    run.snapshot(filtered, name="filtered_customers")
    result = (
        filtered.groupBy("country")
        .agg(expr("count(*) AS customers"), expr("sum(amount) AS revenue"))
        .named("customer_summary")
    )
    run.snapshot(result, name="customer_summary")
    result.show()

print(run.id, replay.runs.get("run_001").status)
for r in replay.history(pipeline="customer_etl"):
    print(r.id, r.status)
