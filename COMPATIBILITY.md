# Compatibility

| Component | Supported | Validated locally | In CI matrix (not yet run) |
|---|---|---|---|
| Python | 3.10 - 3.13 | 3.12 | 3.10, 3.11, 3.12, 3.13 |
| PySpark / Spark | 3.4+ (classic), 4.x | 4.0.5 | 3.4, 3.5, 4.0, 4.1 |
| Java | 17, 21 | 21 | 17, 21 |
| Scala | as shipped with PySpark | 2.13 (Spark 4) | - |
| OS | Linux, macOS, Windows | Windows 11 | Ubuntu, Windows, macOS |
| Spark Connect | partial by design (no SparkContext: no job ids, no native explain differences) | not validated | - |
| Managed platforms (Databricks, EMR, Dataproc, Synapse) | expected to work in classic mode | not validated | - |

| Capability | Classic Spark | Spark Connect |
|---|---|---|
| Recording, schemas, plans (`explain`) | yes | expected (public API) |
| Action job ids / stage task counts | yes (status tracker) | no |
| Snapshots, replay, validation | yes | expected |
| Streaming listener progress | yes (PySpark 3.4+) | depends on server support |
| Event-log import | yes | yes (from the server's logs) |

| Snapshot format | Status |
|---|---|
| Parquet | default, tested; offline inspection and DuckDB diffs |
| ORC | writes and loads via Spark (no offline inspection) |
| Delta | writes via Spark when delta-spark is installed; not tested |
| Iceberg/Hudi | referenced as external versions only |

| Storage backend | Status |
|---|---|
| Local / POSIX mounts | tested |
| fsspec (S3, GCS, ADLS, ...) | implemented; tested with fsspec's memory filesystem only |
| Plugins | `wisen_sparkreplay.storage` entry points |

Replayable operations: `sparkreplay doctor` prints the catalog size; the full list with
determinism classes is in `docs/reference/operations.md`.
