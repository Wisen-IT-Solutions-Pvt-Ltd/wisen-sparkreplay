"""Dataset versions across runs. Run 08 first."""

from _common import OUT, spark_session

from wisen_sparkreplay import SparkReplay

spark = spark_session()
replay = SparkReplay(spark=spark, repository=OUT / "08", create=False)
dataset = replay.datasets.get("customer_summary")
for v in dataset.versions():
    print(v.version, v.data["run_id"], v.data["row_count"], v.data["content_hash"][:12])
print(dataset.schema_history())
historical_df = dataset.version("v1").load(spark)
historical_df.show()
