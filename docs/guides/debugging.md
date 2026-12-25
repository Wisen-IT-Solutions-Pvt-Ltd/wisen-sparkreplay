# Time-travel debugging, breakpoints and inspection

## Debugger

```python
debugger = replay.debug("run_2026_001")
debugger.goto("customer_join")
debugger.schema()
debugger.show(limit=20)
debugger.previous()
debugger.compare_next()
```

Each step is shown with its state: **captured** (full snapshot), **sampled**, **statistics**,
**schema_only**, **recomputed** (after `recompute()`, which replays recorded descriptors) or
**unavailable**. Navigation: `next/previous` (topological order), `back/forward` (inputs and
consumers), `goto_checkpoint`. `bisect(target, check)` walks captured ancestors of a step and
returns the first one where your check fails, without running Spark. Granularity is the
recorded step; this is not instruction-level reverse execution.

The CLI has the same debugger: `sparkreplay debug RUN` (commands `steps`, `goto`, `next`,
`prev`, `back`, `forward`, `schema`, `show N`, `stats`, `compare-next`, `events`, `errors`).

## Breakpoints

```python
@replay.register_predicate("has_nulls")
def has_nulls(df):
    return df.filter("amount IS NULL").count() > 0      # starts a Spark job when evaluated

with replay.debug_session("customer_etl") as debug:
    debug.breakpoint(transformation="customer_join", position="after", snapshot=True)
    debug.breakpoint(transformation="customer_join", position="before", condition="has_nulls")
    pipeline.run()
print(debug.hits)
```

Targets: transformation, action, function, checkpoint, `on_schema_change` (optionally against
a `baseline_run`) and conditions (`fire_when=False` fires when a check fails). Handlers run in
the driver thread; Spark jobs already submitted keep running and executor threads are never
blocked.

## Inspecting datasets

```python
snap = replay.snapshot("run_001", "customer_summary")
snap.preview(limit=20)            # bounded by privacy.preview_max_rows / preview_max_bytes
snap.profile()                    # Parquet footers only: rows, nulls, min/max
snap.profile(scan=True)           # DuckDB full scan: distinct, duplicates, quantiles, correlations
```

Sensitive columns are masked; `allowed_preview_columns` restricts columns; `reveal=True`
requires `privacy.capture_raw_records: true`.
