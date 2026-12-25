# Structured Streaming

```python
recorder = replay.streaming.recorder("orders_stream", capture_inputs=True, max_batches=100)
recorder.attach(spark)                         # StreamingQueryListener progress (offsets, watermarks, state)
query = (stream_df.writeStream
         .foreachBatch(recorder.wrap(process_batch))
         .option("checkpointLocation", "/checkpoints/orders")   # yours; never read or modified
         .start())
...
recorder.close()

result = replay.streaming.replay_batch(query_id="orders_stream", batch_id=25,
                                       function="enrich_orders", output_mode="isolated")
```

`wrap` captures each micro-batch input as a full snapshot (a Spark job per batch) before
calling your function. `replay_batch` loads a captured batch as a batch DataFrame, applies a
registered or supplied function in an isolated session, and captures the result in a new run.

| Scenario | Supported |
|---|---|
| input event replay of captured batches | yes |
| stateless transformation replay | yes |
| bounded Kafka offset reads for a recorded batch | `kafka_batch_options()` (while retained) |
| stateful reconstruction (aggregations, dedup, stream joins) | no: state stores are not restored, and results are labelled accordingly |
| exactly-once towards external sinks | not applicable: replays write only to the repository |
