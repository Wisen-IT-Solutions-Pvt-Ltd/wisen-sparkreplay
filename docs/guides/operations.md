# Retention, storage, bundles, search and audit

## Garbage collection

```python
plan = replay.gc.plan(older_than_days=30, preserve_tags=True, preserve_commits=True)
plan.preview()
replay.gc.apply(plan, approved=True)
```

Plans are dry runs saved with an id (`sparkreplay gc apply PLAN_ID --approve`). Protections:
tags, commits, branch bases and heads, active runs, the last N runs per pipeline, and data
shared with surviving snapshots. They are re-checked under a lock at apply time. Snapshot
data is deleted and run metadata is kept (archived runs, expired snapshots) unless
`purge_metadata=True`. Orphan snapshot directories and failed leftovers are cleaned up.
Nothing outside the repository is touched.

## Storage reporting

```python
replay.storage_usage(); replay.storage_recommendations()
```

## Bundles

```python
replay.export_bundle(run_id="run_001", path="customer-etl.sparkreplay", include_snapshots=False, redact_sensitive=True)
replay.verify_bundle("customer-etl.sparkreplay"); replay.import_bundle("customer-etl.sparkreplay")
```

`replayable` in the bundle is true only if every input and every non-replayable step is
captured in the bundle. Export refuses snapshots with sensitive columns unless they were masked
or `allow_sensitive_data=True`. Imports are verified first (names, links, sizes, ratios,
hashes, schemas) and never overwrite an existing run.

## Search

```python
replay.runs.search("customer_join", status="failed")
replay.runs.similar("run_001")
```

FTS5 full-text search over run metadata, step, snapshot, source and tag names and failure
messages (never dataset contents), combined with filters. `similar` ranks runs by shared step
structure.

## Knowledge base and audit

The SQLite index (schema v2, versioned migrations) holds runs, steps, events, snapshots,
sources, commits, refs, validations, dataset versions, GC plans, annotations and artifacts.
`repo.db.backup(path)` makes an online backup. `replay.repo.audit` is an append-only log with
a hash chain; `audit.verify()` detects edited, removed or reordered records. It is not
tamper-proof against someone who can rewrite the database.
