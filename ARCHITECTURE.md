# Architecture

```
SparkReplay (replay_api.py)                     public facade
 ├─ RecordingSession  (recording/session.py)    tracked frames, actions, snapshots, sources, SQL, functions, breakpoints
 │   ├─ params.py      structured argument encoding (expr(), $input, $tuple ...)
 │   ├─ plans.py       explain() capture + normalized fingerprints
 │   └─ tracked.py     TrackedDataFrame / TrackedGroupedData / TrackedWriter (wrappers, no patching)
 ├─ SnapshotEngine    (snapshots/engine.py)     write -> list/hash -> manifest object -> complete; dedup; verify; load
 ├─ DatasetInspector  (snapshots/inspect.py)    pyarrow previews, footer profiles, DuckDB scans
 ├─ plan_replay       (replay/planner.py)       per-step strategies, blockers, deviations, approvals, cost
 ├─ ReplayExecutor    (replay/executor.py)      isolated session, recorded SQL conf, replays through the tracked API
 ├─ recovery.py                                 recovery plans from persisted checkpoints
 ├─ validation.py / diff/                       verdicts with evidence; SQL-generated diffs on Spark or DuckDB
 ├─ determinism.py / rules/ / scoring.py        analysis, 152 rules, explainable scores
 ├─ refs.py / gc.py / bundles.py / search.py    commits, tags, branches, retention, bundles, search
 ├─ environment.py / sources.py / sql.py        evidence capture and classification
 └─ Repository (repository.py)
     ├─ metadata.db   SQLite (persistence/db.py, store.py) - WAL, migrations
     ├─ objects/      content-addressed write-once objects (storage/objects.py)
     ├─ snapshots/    data files + _MANIFEST.json per snapshot (storage backends)
     └─ audit         hash-chained append-only log (audit.py)
```

## Data model

- **Run** (lifecycle-checked status), **Node** (one recorded step: op, structured params,
  parents, schema, plan fingerprint, replayability, determinism, provenance labels),
  **ActionRecord**, **Event** (with origin), **SnapshotInfo** (kind, status, capability,
  data_ref for shared files), **SourceInfo** (reproducibility class), **EnvironmentManifest**
  (value + provenance), **CommitInfo**, **RefInfo** (tags, branches, heads).
- A run's **manifest** is one immutable object written when the run finishes.

## Architectural decision records

See `docs/adr/`:

1. ADR-001 Structured operation descriptors, never plan text or pickles.
2. ADR-002 Column objects are not serialized; `expr()` and registered functions instead.
3. ADR-003 Manifest-last snapshot publication instead of directory renames.
4. ADR-004 SQLite metadata index on local disk; data on pluggable backends.
5. ADR-005 One SQL generator for Spark and DuckDB diffs.
6. ADR-006 Verdicts never pass on missing evidence; reused data is not reproduction.
7. ADR-007 Replays run in an isolated session and never write outside the repository.
