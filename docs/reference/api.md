# Python API

```python
from wisen_sparkreplay import SparkReplay, expr, load_policy
```

| Call | Returns | Needs Spark |
|---|---|---|
| `SparkReplay(spark=None, repository=..., config=..., profile=..., overrides=...)` | facade | no |
| `replay.record(name, run_id=, level=, params=, labels=, environment=)` | `RecordingSession` | yes |
| `run.track(df, name, snapshot=)`, `run.source(name, format=, path=/table=, options=, version=)` | `TrackedDataFrame` | yes |
| `tracked.named(name)`, `run.stage(name)`, `run.apply(fn, *frames, name=)`, `run.sql(query, views=, name=)` | tracked frames | yes |
| `run.snapshot(df, name, kind=)`, `run.checkpoint(df, name)` | `SnapshotInfo` / frame | yes |
| `run.param()`, `run.now()`, `run.seed()`, `run.event()`, `run.annotate()` | values | no |
| `replay.register_function(name, version, deterministic=)`, `register_udf(...)`, `register_predicate(name)` | decorators / UDF | UDFs: yes |
| `replay.history()`, `replay.runs.get/list/search/similar` | runs | no |
| `replay.graph(run)`, `replay.timeline(run)`, `replay.import_event_log(run, path)` | graph, timeline | no |
| `replay.snapshot(run_id, name)` -> `.preview() .profile() .schema() .verify() .load(spark)` | `SnapshotHandle` | `load` only |
| `replay.datasets.get(name).version("v1").load(spark)` | DataFrame | yes |
| `replay.debug(run)` | `TimeTravelDebugger` | `recompute` only |
| `replay.debug_session(pipeline)`, `replay.breakpoint(...)` | breakpoints | yes |
| `replay.plan_replay(run, ...)` | `ReplayPlan` | no |
| `replay.replay(run, mode=, from_transformation=, to_transformation=, targets=, reuse_snapshots=, overrides=, inputs=, validate=, approved=, pipeline=, dry_run=)` | `ReplayResult` | yes (not for dry runs) |
| `replay.create_recovery_plan(run)`, `replay.recover(plan, approved=True, corrected=)` | plan, result | recover: yes |
| `replay.branch(name, from_run=, from_transformation=)` -> `.replay(overrides=)` | `Branch` | replay: yes |
| `replay.commit(run_id, message)`, `replay.commits.verify/log`, `replay.tag(run_id=, name=)` | refs | no |
| `replay.compare(baseline, candidate)` | `ExecutionComparison` | no |
| `replay.diff(left, right, keys=, numeric_tolerance=, engine=)` | `DiffResult` | DuckDB or Spark |
| `replay.validate(original, replayed, policy=)` -> `.assert_equivalent()` | `ValidationResult` | DuckDB or Spark |
| `replay.analyze_determinism(run)`, `replay.assess_determinism(run)` | reports | assess: yes |
| `replay.diagnose(run, baseline=)`, `replay.readiness(run)` | `RuleReport`, `FidelityReport` | no |
| `replay.environment(run)` -> `.compare_current() .export() .requirements() .dockerfile()` | `EnvironmentView` | no |
| `replay.gc.plan(...)`, `replay.gc.apply(plan, approved=True)` | plan, result | no |
| `replay.export_bundle / import_bundle / verify_bundle / inspect_bundle` | bundle info | no |
| `replay.report(run, format=, path=)` | text | no |
| `replay.streaming.recorder(name)` / `.replay_batch(...)` | streaming | yes |
| `replay.assistant(authorize=True)` | `AIReplayAssistant` | no |
