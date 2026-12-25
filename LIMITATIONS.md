# Known limitations

## Recording
- Only code that goes through tracked DataFrames, `run.apply`, `run.sql` and `run.source` is
  recorded. Python logic between Spark calls (loops over collected rows, side effects) is not.
- `isinstance(tracked, DataFrame)` is False; pass `tracked.df` to code that checks types.
- Column objects are recorded as display text: steps that use them are not replayable from
  their descriptor (PySpark has no lossless Column serialization). Use `expr()` strings,
  column names, structured arguments or registered functions.
- Durations are per action. Transformations have no duration of their own.
- Plan capture redirects `stdout` briefly while calling `explain()`; concurrent printing from
  other threads during that moment can be captured into the plan text.
- Job ids come from job groups on classic Spark; Spark Connect provides none.

## Snapshots and storage
- A full snapshot runs a Spark job and stores a copy of the data. Budgets are checked after
  the write (the size is unknown before) and roll the snapshot back.
- The metadata index is SQLite and must be on a local disk; repositories on object stores keep
  metadata locally. Concurrent writers on different hosts need separate repositories.
- Deduplication shares byte-identical files only; logically equal datasets with different
  files are not deduplicated.

## Replay
- Strict replay refuses mutable sources, unregistered or changed code, Spark minor-version
  changes and missing environment manifests.
- Replays apply recorded result-affecting SQL settings; static settings (cluster resources,
  some Hadoop options) cannot be changed on a running session and are reported.
- Partition-dependent results (`monotonically_increasing_id`, round-robin `repartition`,
  unordered `limit`, seeded `rand` with different partitioning) can differ legitimately: the
  determinism analysis flags them.
- A replay can still differ from the original because of external state the recording could
  not see (UDFs calling services, time zones of the JVM default, hardware floating point).

## Validation
- Verdicts cover only the compared artifacts and the declared policy. Fingerprint comparisons
  are probabilistic. Multiset comparison with a tolerance buckets values and can report
  values near a bucket edge as different.
- Nullability differences are reported but do not fail strict schema checks unless
  `strict_nullability` is set (Parquet read-back makes all columns nullable).

## Streaming
- Batch replay of captured micro-batches does not restore state stores; stateful queries are
  labelled as not reproducible. Exactly-once semantics towards sinks do not apply to replays.

## Security
- Redaction is pattern based; treat repositories as confidential.
- The audit hash chain detects accidental edits; it is not tamper-proof.
- Bundle verification proves integrity relative to `bundle.json`, not authenticity (no signatures).
- Plugins are trusted local code and are not sandboxed.
