# Performance and evaluation

## Recording overhead (measured)

`python benchmarks/bench_overhead.py --repeat 9`: 200,000 rows, Spark 4.0.5 local[2],
Windows 11 laptop, median of 9 interleaved runs (results in `benchmarks/results/overhead.json`):

| Scenario | Median |
|---|---|
| plain PySpark (filter, withColumn, groupBy, count) | 150 ms |
| metadata recording | 266 ms |
| lightweight recording (plans) | 297 ms |
| selective recording + one full snapshot | 505 ms |
| replay from the captured input | 164 ms |
| offline 20-row preview | 2.3 ms |
| offline Parquet-footer profile | 1.9 ms |
| 152 diagnostic rules on one run | 3.7 ms |

The metadata overhead is a per-run fixed cost (SQLite writes, schema analysis per step, the
manifest, the search index), not a per-row cost. A snapshot costs a Spark write of the data.
These are measurements of one machine; they are not guarantees.

## Replay correctness evaluation (current scope)

The automated suite replays and validates these workloads on Spark 4.0.5: filter /
withColumn via registered function / grouped aggregation (strict replay: exact match),
selective replay through a checkpoint (exact), SQL with a registered UDF (exact), pipeline
code on recorded inputs (exact under keys), branch overrides (failure detected as intended),
mutable-source re-reads (inconclusive by design), Column-object steps (strict unsupported,
compatible reuse reported as not evidence), recovery with a corrected function, and
fingerprint-policy validation. A larger evaluation over generated workloads is listed in
IMPLEMENTATION_STATUS.md as remaining work.
