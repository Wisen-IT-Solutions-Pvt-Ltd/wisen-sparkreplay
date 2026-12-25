# wisen-sparkreplay

**Record what a PySpark pipeline did, inspect any captured step later, replay it, and prove whether the replay matched.**

wisen-sparkreplay records PySpark executions as a graph of named steps with their parameters,
schemas, plans, actions, inputs and environment. It captures dataset snapshots at the
boundaries you choose. Later you can browse that history without Spark, step backwards
through a run in a time-travel debugger, replay a whole run or one branch of it from captured
inputs, recover a failed run from its last checkpoint, try alternative code on a branch, and
validate the result against the original under a declared comparison policy.

It never claims more than its evidence supports. A replay that cannot be reproduced from what
was recorded is reported as *unsupported*, not attempted. A mutable source is never silently
re-read. A step reused from history never counts as reproduced. Every verdict lists exactly
what was compared.

[Documentation](https://wisen-it-solutions-pvt-ltd.github.io/wisen-sparkreplay/) ·
[Source code](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkreplay) ·
[Changelog](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkreplay/blob/main/CHANGELOG.md) ·
[Homepage](https://pythontrainingcourses.com "Python training courses by Wisen IT Solutions")

```bash
pip install "wisen-sparkreplay[spark]"     # recording and replay (PySpark >= 3.4)
pip install wisen-sparkreplay              # offline history, inspection, reports (no Java needed)
```

## Record, snapshot, inspect, replay, validate

```python
from wisen_sparkreplay import SparkReplay, expr

replay = SparkReplay(spark=spark, repository="./spark-replay")

with replay.record("customer_etl", run_id="run_001") as run:
    source = run.track(spark.read.parquet("customers.parquet"), name="customers", snapshot=True)
    filtered = source.filter("active = true").named("filtered_customers")
    summary = filtered.groupBy("country").agg(expr("count(*) AS customers")).named("customer_summary")
    run.snapshot(summary, name="customer_summary")

# later, in another process, with or without Spark
snapshot = replay.snapshot(run_id="run_001", name="customer_summary")
snapshot.preview(limit=10).show()          # offline: reads Parquet, masks sensitive columns

result = replay.replay(run_id="run_001", mode="strict", validate=True)
result.summary()
result.validation.assert_equivalent()     # applies to the declared policy and compared artifacts
```

What `examples/03_full_replay_validate.py` prints (Spark 4.0.5, local mode):

```text
Replay of run_2026_001 -> replay_20261225T...: completed (mode strict)
| step      | strategy            | result |
| customers | load_captured_input | ok     |
| filter_2  | recompute           | ok     |
| summary   | recompute           | ok     |
validation: passed (exact match under the declared comparison policy)
```

## What it does

| Area | What you get |
|---|---|
| Recording | `record()` sessions with metadata, lightweight, selective and full levels; tracked DataFrames (no monkey-patching); actions timed with Spark job ids; failures, parameters, recorded seeds and times; coverage report per run |
| Snapshots | full (exact), sample, statistics, schema, probabilistic fingerprint and external-version snapshots; manifest-last publication that also works on object stores; file hashes; byte-level deduplication; budgets |
| Inspection | history, search, graph (DOT/Mermaid), timeline with event origins, bounded masked previews, Parquet-footer profiles, DuckDB full-scan profiles: **all offline** |
| Replay | strict, compatible, best-effort, snapshot-only and metadata-only modes; full or selective (`from_transformation`, `to_transformation`, targets); nearest-snapshot boundaries; isolated Spark session with recorded SQL settings; runtime budget and cancellation; every deviation reported |
| Debugging | time-travel debugger over recorded steps (captured / sampled / schema-only / recomputed states), comparisons between steps and runs, bisection over captured states, logical breakpoints with registered predicates |
| Recovery and branches | recovery plans from persisted checkpoints with corrected functions; Git-inspired branches, immutable content-addressed commits, protected tags |
| Reproducibility | environment manifests with provenance, drift detection, requirements/Dockerfile candidates; source reproducibility classes (captured, pinned Delta/Iceberg version, mutable...); nondeterminism analysis; 152 diagnostic rules; explainable readiness and observed-fidelity scores |
| Comparison | distributed dataset diff on Spark or offline on DuckDB: duplicate-aware multisets, keyed with ambiguous-key handling, numeric and timestamp tolerance, null/NaN-safe, nested schemas, distribution changes |
| Validation | policy-driven verdicts (passed / failed / inconclusive / unsupported / not executed) with evidence and scope; JUnit XML; CI gate with exit codes |
| Operations | reference-aware garbage collection (dry run first), storage reports, portable bundles verified on import, audit log with a hash chain, read-only dashboard, reports in HTML/JSON/YAML/Markdown/CSV/text/JUnit, plugins, optional AI assistant (off by default) |

## Safety by default

- Replays run in an isolated Spark session and write only into the replay repository. Writes
  of the original run are never repeated; `replay_writes="isolated"` captures their data as
  snapshots instead.
- Mutable sources are re-read only with `allow_source_reread=True` **and** approval, outside
  strict mode, and the deviation is part of the result.
- Nothing from a manifest is ever executed or unpickled. Steps that need Python code replay
  through a trusted registry of functions you register again in the replaying process, and
  source fingerprints detect code changes.
- Credentials are never stored. Reader options, Spark configuration, environment variables
  (allowlist only), exception messages and AI payloads are redacted; sensitive columns are
  masked in previews, samples and diff output.
- Garbage collection is a dry-run plan first and re-checks every protection when applied.
- Bundles are treated as untrusted input: traversal, links, sizes and hashes are checked
  before anything is extracted.

## Measured overhead

[`benchmarks/bench_overhead.py`](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkreplay/blob/main/benchmarks/bench_overhead.py),
200,000 rows, Spark 4.0.5 local mode, median of 9 interleaved runs on one Windows laptop:

| Scenario | Median |
|---|---|
| plain PySpark pipeline (filter, withColumn, groupBy, count) | 150 ms |
| same, metadata recording | 266 ms |
| same, lightweight recording (plans) | 297 ms |
| same, selective recording with one full snapshot | 505 ms |
| replay from the captured input | 164 ms |
| offline 20-row preview / Parquet-footer profile | 2.3 ms / 1.9 ms |
| 152 diagnostic rules on a run | 3.7 ms |

Recording overhead is mostly per run (metadata writes, schema analysis, manifest), not per
row. Your numbers will differ; run the benchmark on your own workload.

## Limitations

- Column objects have no lossless serialization in PySpark (Spark 4 prints them in an
  internal prefix form). Steps built from Column objects are recorded for display and
  debugging but cannot be recomputed from their descriptor: use `expr("...")` strings, column
  names or registered functions, or snapshot the step.
- Arbitrary Python code outside tracked DataFrames is not recorded.
- Durations are measured per action; Spark fuses transformations, so there is no honest
  per-transformation timing.
- Stateful Structured Streaming state is not restored: captured micro-batches replay as
  isolated batch inputs.
- There is no JVM listener; job, stage and task evidence comes from the status tracker and
  from importing Spark event logs.
- Validated locally on Spark 4.0.5; the CI matrix covers 3.4, 3.5 and 4.x but managed
  platforms (Databricks, EMR, Dataproc) and Spark Connect are not yet validated.

See [LIMITATIONS.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkreplay/blob/main/LIMITATIONS.md)
and [IMPLEMENTATION_STATUS.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkreplay/blob/main/IMPLEMENTATION_STATUS.md).

## Command line

```bash
sparkreplay init ./spark-replay
sparkreplay history
sparkreplay runs inspect run_001
sparkreplay graph run_001 --format mermaid
sparkreplay snapshots inspect run_001/customer_summary --profile
sparkreplay replay run_001 --dry-run                               # the plan, offline
sparkreplay --spark-master "local[4]" replay run_001 --from customer_join --approve
sparkreplay diff run_001/customer_summary run_002/customer_summary --key country
sparkreplay validate run_001 run_002 --junit replay-junit.xml
sparkreplay ci check --baseline production-v1 --candidate latest:customer_etl
sparkreplay gc plan --older-than 30d
sparkreplay dashboard                                               # read-only, 127.0.0.1
```

## Development

```bash
git clone https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkreplay
cd wisen-sparkreplay
pip install -e ".[dev,spark]"
ruff check . && ruff format --check . && mypy
pytest                       # unit, security, property and (with PySpark + Java) Spark tests
pytest -m performance        # overhead budgets
mkdocs serve                 # documentation
```

Contributions are welcome; see
[CONTRIBUTING.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkreplay/blob/main/CONTRIBUTING.md).
Report security issues privately as described in
[SECURITY.md](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkreplay/blob/main/SECURITY.md).

## Who uses it

Wisen IT Solutions uses this package in its
[PySpark Course](https://pythontrainingcourses.com/data-engineering/pyspark-training/ "PySpark Course")
and
[Data Engineering Course](https://pythontrainingcourses.com/data-engineering-training/ "Data Engineering Course").
Participants break a pipeline on purpose, then use the recorded history to find the step
that changed the numbers, recover from the last good checkpoint, and prove the fix with a
validated replay instead of a rerun-and-hope.

## Support

For bug reports or feature requests, open an issue on
[GitHub](https://github.com/Wisen-IT-Solutions-Pvt-Ltd/wisen-sparkreplay/issues).
For other questions, email [info@wisenitsolutions.com](mailto:info@wisenitsolutions.com). Please
include your `wisen-sparkreplay`, Spark and Python versions and, where possible, the output of
`sparkreplay doctor` and `sparkreplay replay RUN --dry-run`.

## Authors and license

Kannan Wisen (Kannan Subash) and Gym Prathap,
[Wisen IT Solutions](https://pythontrainingcourses.com "Python training courses by Wisen IT Solutions"), Chennai, India.

Released under the Apache License 2.0. See the `LICENSE` and `NOTICE` files.
