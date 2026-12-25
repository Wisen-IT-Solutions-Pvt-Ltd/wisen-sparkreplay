"""Selective replay from a named step, reusing an upstream checkpoint."""

from _common import customers, fresh_repo, orders, spark_session

from wisen_sparkreplay import SparkReplay, expr

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("04"))
with replay.record("orders_etl", run_id="run_001") as run:
    c = run.track(customers(spark), name="customers", snapshot=True)
    o = run.track(orders(spark), name="orders", snapshot=True)
    joined = c.join(o, expr("id = customer_id"), "inner").named("customer_join")  # expr() keeps the join replayable
    run.checkpoint(joined, "customer_join_ckpt")
    final = joined.groupBy("country").agg(expr("sum(total) AS order_total")).named("final_aggregation")
    run.snapshot(final, "final_aggregation")

plan = replay.plan_replay("run_001", from_transformation="final_aggregation")
plan.preview()
result = replay.replay(
    run_id="run_001",
    from_transformation="customer_join",
    to_transformation="final_aggregation",
    reuse_snapshots=True,
    validate=True,
)
result.summary()
