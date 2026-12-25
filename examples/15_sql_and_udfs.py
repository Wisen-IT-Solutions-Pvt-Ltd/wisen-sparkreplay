"""Record and replay Spark SQL over tracked views with a registered UDF."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("15"))
replay.register_udf(lambda s: (s or "").strip().title(), name="clean_name", return_type="string", version="1.0.0")
with replay.record("sql_etl", run_id="run_001") as run:
    run.track(customers(spark), name="customers", snapshot=True).createOrReplaceTempView("customers")
    names = run.sql("SELECT country, clean_name(name) AS name FROM customers WHERE active", name="clean_names")
    run.snapshot(names, "clean_names")
res = replay.replay("run_001", validate=True)
res.summary()
