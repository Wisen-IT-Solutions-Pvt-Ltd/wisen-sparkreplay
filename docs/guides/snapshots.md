# Snapshots, checkpoints, versions and storage

## Snapshots

```python
run.snapshot(df, "summary")                              # full: every row (Spark job)
run.snapshot(df, "summary_sample", kind="sample", sample_rows=500)
run.snapshot(df, "summary_stats", kind="statistics")     # one aggregation job
run.snapshot(df, "summary_fp", kind="fingerprint")       # probabilistic content fingerprint
run.snapshot(df, "summary_schema", kind="schema")        # no job
```

Publication: a pending row, Spark writes into `snapshots/<id>/data`, files are listed and
hashed and their Parquet footers read for exact row counts, the manifest is stored as one
object (and next to the data), and only then is the snapshot complete. A crash leaves a
pending or failed snapshot that is never used. No directory rename is needed, so the protocol
works on object stores.

Samples never copy raw values of `privacy.sensitive_columns` (they are hashed) unless
`privacy.capture_raw_records` is true; `mask_sensitive_in_snapshots` hashes them in full
snapshots too (capability `masked`).

## Checkpoints

```python
run.checkpoint(joined, "customer_join_ckpt")   # durable replay/recovery boundary
```

Different from Spark's `df.checkpoint()` (recorded, replayed as identity, not a durable
artifact). Policy-driven checkpoints: `snapshots.checkpoint.before_joins`,
`after_aggregations`, `every_named_stage`, `before: [...]`, `after: [...]`, and
per-step `transformations.<name>.checkpoint: true`.

## Dataset versions

Every complete full snapshot adds a version to the dataset of the same name (or `dataset=`):

```python
dataset = replay.datasets.get("customer_summary")
version = dataset.version("v12")
historical_df = version.load(spark)
dataset.schema_history(); dataset.stale_versions()
```

## Storage backends

`repository.backend: local` (default) or `fsspec` with `storage_uri` (where data lives, e.g.
`s3://bucket/replay`) and `spark_uri` (how Spark addresses it, e.g. `s3a://bucket/replay`).
Single-object writes must be atomic (true for local files and object stores); directory
renames are never assumed. Plugins can add backends.

## Deduplication and budgets

A full snapshot whose files are byte-identical to an existing snapshot reuses its files
(`data_ref`); logically equal data with different files is not deduplicated. Budgets:
`max_snapshot_count` per run, `max_total_size_gb`, `max_snapshot_size_gb`; size budgets are
checked after the write and roll the snapshot back.

## Integrity

```bash
sparkreplay snapshots verify run_001/customer_summary
```
Re-lists and re-hashes every file and compares it with the manifest.
