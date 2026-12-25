# Changelog

All notable changes are documented here. The project follows Semantic Versioning.

## 0.1.0 - 2026-12-25

First release.

- Recording sessions with metadata, lightweight, selective and full levels; tracked DataFrames,
  grouped data and writers; actions with job ids; SQL over tracked views; registered functions
  and UDFs; stages; recorded seeds, times and parameters; coverage reports.
- Snapshots (full, sample, statistics, schema, fingerprint, metadata, external version) with
  manifest-last publication, file hashing, deduplication, budgets and integrity verification.
- Offline inspection: history, search, graph, timeline, masked previews, Parquet-footer and
  DuckDB profiles.
- Replay planner and executor (strict, compatible, best-effort, snapshot-only, metadata-only),
  selective replay, recovery plans, branches with overrides, pipeline-code replays for CI.
- Time-travel debugger and logical breakpoints.
- Dataset diff on Spark or DuckDB; validation with evidence, scope and JUnit output.
- Environment capture and drift, source reproducibility, nondeterminism analysis, 152
  diagnostic rules, readiness and observed-fidelity scores.
- Commits, tags, garbage collection, bundles, audit log, reports in 7 formats, read-only
  dashboard, CLI, plugins, optional AI assistant, Wisen interchange format.
