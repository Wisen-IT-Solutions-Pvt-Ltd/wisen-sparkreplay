# Implementation status (0.1.0)

Legend: **tested** = implemented and covered by automated tests that pass on the validated
environment; **implemented** = implemented but only partly or not automatically validated;
**experimental** = works for the tested cases, API may change; **planned** = not implemented;
**unsupported** = deliberately not provided (with the reason).

Validated environment: Windows 11, Python 3.12.13, PySpark/Spark 4.0.5 local mode, Java 21,
DuckDB 1.x, pyarrow. Results on 2026-12-25:

- `pytest`: 127 passed, 1 skipped (symbolic links not permitted on the host); 2 more
  performance tests pass with `pytest -m performance`.
- Line coverage of the whole package: 75% (`pytest --cov`). Below 90% for the CLI, debugger,
  comparison, reporting, Spark snapshot aggregations, sources and parts of the rule catalog,
  so the 90% target for core deterministic modules is **not met yet**.
- ruff (lint + format), mypy `--strict` (75 files), bandit (no medium/high severity findings;
  20 SQL-construction warnings are justified inline), `mkdocs build --strict`, `twine check
  --strict` on the sdist and wheel, and an offline install of the wheel without PySpark: all pass.
- All 24 Python examples run (example 25 is a shell script for the CLI gate).
- The GitHub Actions workflows (CI matrix over Python 3.10-3.13 and Spark 3.4-4.1, docs,
  release) are written but have **not run yet** (no repository has been pushed).

| # | Subsystem | Status | Notes |
|---|---|---|---|
| 1 | Replay orchestration (repositories, sessions, lifecycle, manifests) | tested | lifecycle transitions enforced and persisted; stale sessions recovered by owner PID on the same host |
| 2 | Execution recording (4 levels, coverage) | tested | no hidden Spark job in metadata mode is asserted with a job-group probe |
| 3 | Pipeline instrumentation | tested | context manager, tracked frames, `run.apply`, `transform`, stages, `debug_session`; no monkey-patching |
| 4 | Transformation tracking | tested | 47 allowlisted DataFrame methods + grouped aggregations; Column objects recorded as display text only |
| 5 | Action tracking | tested | counts, collects, writes (side-effect classes), job ids through job groups (classic Spark only) |
| 6 | Execution graph | tested | ancestors/descendants, closures, replay subgraphs, fingerprints, DOT/Mermaid, comparison by step name |
| 7 | Dataset snapshots | tested | full, sample, statistics, schema, fingerprint, metadata; external_version is implemented, not Spark-tested |
| 8 | Snapshot storage | tested (local), implemented (fsspec) | fsspec backend tested with the in-memory filesystem only; S3/GCS/ADLS not validated |
| 9 | Checkpoint management | tested | `run.checkpoint`, policy checkpoints (before joins, after aggregations, named stages, before/after lists) |
| 10 | Dataset versioning | tested | versions, parents, schema history, stale detection; Delta/Iceberg version loading implemented, not tested |
| 11 | Timeline | tested | origins, filters, search, failure navigation, comparison, Spark event-log import (uncompressed, zstd) |
| 12 | Pipeline reconstruction | tested | operation catalog + structured parameters; never from plan text |
| 13 | Full replay | tested | strict/compatible/best-effort/snapshot-only/metadata-only; runtime budget + cancellation implemented, cancellation not tested against a long job |
| 14 | Selective replay | tested | from/to steps, targets, nearest-snapshot boundaries, reuse vs recompute distinguished |
| 15 | Failure recovery | tested | plans from persisted checkpoints, corrected functions, `continue_with` |
| 16 | Time-travel debugging | tested | navigation, states, preview, recompute, compare, bisect |
| 17 | Breakpoints | tested | before/after steps, actions, functions, checkpoints, predicates, schema change |
| 18 | Dataset inspector | tested | bounded masked previews, footer profiles, DuckDB scan profiles (quantiles, duplicates, correlations) |
| 19 | Branching | tested | isolation and overrides; merge is deliberately not provided |
| 20 | Commits | tested | content-addressed, parents, deep verification |
| 21 | Tags | tested | protected, history, kinds |
| 22 | Environment capture | tested | provenance per value, redaction, allowlisted env vars |
| 23 | Dependency reproducibility | tested | drift, requirements.txt, Dockerfile/conda candidates (never built or run) |
| 24 | External source tracking | tested (files), implemented (Delta pinning, Kafka offsets, Iceberg ids, JDBC classification) | Delta pinning reads `_delta_log`; not run against a Delta table in CI |
| 25 | Nondeterminism detection | tested | 30 finding types with affected outputs |
| 26 | Deterministic validation | tested | seeds/time substitution, repeated replays (`assess_determinism`) implemented; assessment tested indirectly |
| 27 | UDF replay | tested | trusted registry, fingerprints, re-registration in replay session |
| 28 | SQL replay | tested | read-only over recorded views; DDL/DML recorded, never replayed |
| 29 | Structured Streaming | tested (foreachBatch capture, isolated batch replay), implemented (listener progress, Kafka bounded options) | stateful restoration unsupported by design |
| 30 | Execution comparison | tested | structural / behavioral / environment / performance |
| 31 | Dataset diff | tested | Spark and DuckDB; property-tested against a Python reference |
| 32 | Replay validation | tested | outcomes with evidence and scope; JUnit |
| 33 | Fidelity scoring | tested | readiness vs observed, caps for missing evidence |
| 34 | Diagnostic rules | tested | 152 rules across 12 categories (target 150 reached); per-rule positive tests exist for a subset only |
| 35 | Deduplication | tested | byte-identical files; logical equality is reported, never deduplicated |
| 36 | Storage optimization | implemented | usage accounting and recommendations |
| 37 | Retention and GC | tested | dry-run plans, protections re-checked under a lock, shared data kept |
| 38 | Artifact management / bundles | tested | export/inspect/verify/import, traversal/link/size/hash checks |
| 39 | Search and indexing | tested | FTS5 with LIKE fallback, filters, similarity |
| 40 | Policy engine | tested | extends, profiles, pipelines, transformations, overrides, privacy precedence |
| 41 | Knowledge base | implemented | SQLite schema v2 with migrations, annotations, artifacts, backup API; export/import via bundles |
| 42 | Audit and provenance | tested | hash chain detects edits; not tamper-proof |
| 43 | Reports | tested | 24 sections, 7 formats; PDF not bundled (print the HTML) |
| 44 | Dashboard | tested (API), implemented (UI) | read-only; UI exercised manually only |
| 45 | CI/CD | tested | gate with exit codes, JUnit, templates for 5 CI systems (templates not run on those systems) |
| 46 | Plugins | tested | entry points with API check and failure isolation (storage, rules, exporters...) |
| 47 | CLI | tested (main commands) | coverage ~50%; interactive debugger tested through stdin |
| 48 | AI assistant | tested (offline echo provider) | Anthropic/OpenAI providers implemented, not called in tests |
| 49 | Wisen ecosystem integration | tested | interchange export, document import, optimization and migration checks |
| — | JVM listener extension | planned | not required: event-log import provides Spark's own job/stage/task evidence |
| — | Arbitrary dataset merge across branches | unsupported | no defensible data semantics; compare branches instead |
| — | Instruction-level reverse execution | unsupported | debugging works at recorded-step granularity |

## Remaining work (exact)

1. Raise automated coverage of `cli`, `debugging`, `compare`, `reporting`, `snapshots/spark_ops`, `sources` and `rules/catalog` to the 90% target, with one positive and one negative test per rule.
2. Validate on Spark 3.4 and 3.5 locally (the CI matrix is defined but has not run yet), on Spark Connect, and on one managed platform.
3. Validate the fsspec backend against real S3/ADLS/GCS buckets; document consistency results per store.
4. Run a Delta Lake integration test (version pinning, `delta_version_available`, VACUUM detection).
5. Test replay cancellation and the runtime budget against long-running jobs.
6. Dashboard UI tests (browser-level) and an accessibility pass.
7. A replay correctness evaluation report over a larger synthetic workload suite (see `docs/performance.md` for the current, small one).
