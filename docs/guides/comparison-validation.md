# Comparison, dataset diff, validation and fidelity

## Execution comparison

```python
comparison = replay.compare(baseline="production-baseline-v1", candidate="experiment-run-02")
comparison.show_changes()           # structural, behavioral, environment, performance
comparison.show_data_differences(keys={"customer_summary": ["country"]})
```

Steps are matched by name; ids, timestamps and expression ids are ignored. Byte-identical
outputs are recognised without a scan.

## Dataset diff

```python
diff = replay.diff(left="run_001/customer_summary", right="run_002/customer_summary",
                   keys=["customer_id"], numeric_tolerance=1e-6)
diff.summary(); diff.show_differences(limit=20)
```

Runs on Spark (distributed) or DuckDB (`engine="duckdb"`, offline, local snapshot files).
Only aggregates and a bounded sample reach the driver.

- Without keys: duplicate-aware multiset comparison (missing, extra and changed duplicate counts).
- With keys: missing, extra, modified rows and per-column change counts. Keys that occur more than
  once are *ambiguous*: they are reported and excluded from the correspondence, and equality
  is decided by the multiset comparison.
- Nulls and NaN compare safely; numeric and timestamp (`timestamp_tolerance_us`) tolerances;
  nested schema differences; distribution changes (nulls, min, max, mean).
- `mode="fingerprint"` compares probabilistic fingerprints; `mode="count"` compares footer
  row counts. Neither claims row equality.

## Validation

```python
validation = replay.validate(original="run_001", replayed="run_002",
                             policy={"schema": "strict", "rows": "unordered_exact", "numeric_tolerance": 1e-8})
validation.summary(); validation.assert_equivalent()
```

Checks: transformation graph, input references, per-snapshot schema and rows (`unordered_exact`,
`keyed`, `count`, `statistical`, `fingerprint`, `none`), exception behavior, side-effect
policy, environment (informational). A snapshot missing on one side or reused from history is
*not executed*. With `require_all_snapshots` (default) the verdict is then inconclusive, never
passed. For replays, only the replay's targets are compared, and the rest are listed in the
scope.

## Fidelity scores

```python
replay.readiness("run_001").show()
```

Readiness (predicted) combines input data, transformation coverage, code, environment,
dependencies, configuration, snapshot completeness and determinism with published weights.
Observed fidelity comes from the latest validation of a replay. Missing essential evidence
caps readiness at 60, and no score reaches 100 without complete evidence. Scores are
heuristics, not probabilities.
