"""Navigate recorded steps; captured vs schema-only vs recomputed states."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("05"))
with replay.record("customer_etl", run_id="run_001") as run:
    src = run.track(customers(spark), name="customers", snapshot=True)
    active = src.filter("active = true").named("filtered_customers")
    run.snapshot(active.select("id", "country", "amount").named("slim"), "slim")

debugger = replay.debug("run_001")
debugger.goto("filtered_customers")
debugger.where()  # state: schema_only (not captured)
debugger.schema()
debugger.recompute()  # rebuild rows by replay; state becomes "recomputed"
debugger.show(limit=10)
debugger.previous()
debugger.show(limit=3)  # captured input (masked/limited by policy)
debugger.goto("slim")
print(debugger.compare_previous()["schema_changes"])
