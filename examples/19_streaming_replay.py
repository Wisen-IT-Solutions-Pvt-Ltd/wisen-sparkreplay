"""Capture Structured Streaming micro-batches and replay one in isolation."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay

spark = spark_session()
repo = fresh_repo("19")
replay = SparkReplay(spark=spark, repository=repo)
source = repo.parent / "19_stream_input"
customers(spark).write.mode("overwrite").parquet(str(source))


@replay.register_function(name="active_only", version="1.0.0", deterministic=True)
def active_only(df):
    return df.filter("active")


recorder = replay.streaming.recorder("customers_stream", capture_inputs=True)
recorder.attach(spark)
query = (
    spark.readStream.schema(customers(spark).schema)
    .parquet(str(source))
    .writeStream.foreachBatch(recorder.wrap(lambda df, batch_id: None))
    .option("checkpointLocation", str(repo.parent / "19_checkpoint"))  # your checkpoint; never touched by replay
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination(120)
recorder.close()
batch = replay.streaming.batches("customers_stream")[0]
result = replay.streaming.replay_batch(
    query_id="customers_stream", batch_id=batch["batch_id"], function="active_only", output_mode="isolated"
)
print(result.as_dict())
