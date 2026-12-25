# Roadmap

The first priority was a trustworthy end-to-end workflow (record -> snapshot -> inspect ->
replay -> compare -> validate). It is complete for the validated scope; see
IMPLEMENTATION_STATUS.md for what is tested.

## 0.2 (validation breadth)
- CI runs on Spark 3.4 / 3.5 / 4.0 / 4.1 with Java 17 and 21 (workflow defined).
- Spark Connect: recording through the remote API (no SparkContext, no job ids), replay in a new remote session.
- Delta Lake and Iceberg integration tests; version-pinned replay validated end to end.
- 90% coverage of core deterministic modules; positive/negative tests per rule.

## 0.3 (storage and scale)
- Object-store validation (S3, ADLS Gen2, GCS) and a documented consistency matrix.
- Optional client-side encryption of snapshot files.
- Incremental snapshots for append-only Delta sources (by version range).
- Streaming manifests for very large graphs (>100k steps).

## 0.4 (experience)
- Dashboard: graph zoom/pan, side-by-side step diff, keyboard navigation.
- `sparkreplay record` wrapper for spark-submit scripts.
- Optional JVM listener package for stage/task timing without event logs.

Out of scope by design: arbitrary branch merges, instruction-level reverse execution,
replaying external writes to their original destinations.
