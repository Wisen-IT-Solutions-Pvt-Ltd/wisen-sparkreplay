# Case studies

Synthetic data; each maps to runnable examples.

## Debugging an incorrect aggregation
Revenue per country is too low. `replay.debug(run)` -> `goto("customer_summary")` -> `previous()`
shows the captured join output; `bisect("customer_summary", lambda s: s["rows"] >= expected)`
finds the first captured step where rows disappear (an inner join on a nullable key). Fix the
join on a branch (`branch.replay(overrides=...)`) and validate the branch run against a
corrected expectation. (Examples 05, 07.)

## Replaying a failed ETL pipeline
A UDF raised on bad data. `create_recovery_plan` shows the last checkpoint; `recover(...,
corrected=...)` recomputes only the failed step from the checkpoint. (Example 11.)

## Comparing historical datasets
`replay.diff("run_001/summary", "run_002/summary", keys=["country"])` lists modified rows and
per-column change counts; duplicate keys are reported as ambiguous instead of being guessed.
(Examples 08, 09.)

## Reconstructing a pipeline from captured inputs
A strict replay from captured inputs recomputes every step and validates as an exact match.
(Example 03.)

## Testing alternative join strategies
Two branches from the same run with different overrides; `branch.compare(other)` shows
outputs and timings side by side. (Example 07.)

## Investigating nondeterministic results
`analyze_determinism` flags `rand()` and an unordered `limit` and lists the affected outputs;
`assess_determinism` replays twice to confirm. (Example 10.)

## Validating a Spark version migration
Record on the old Spark version, record again on the new one, then run
`integrations.migration_check(source_run, target_run)`: outputs under the declared policy,
plus version and configuration changes. (Guide: ecosystem.)

## Recovering from a valid persisted checkpoint
`run.checkpoint(df, name)` boundaries become recovery points that survive the application.
(Example 11.)

## Comparing execution environments
`replay.environment(run).compare(other_run)` reports Spark, Java, package and SQL-setting drift
with severities. (Example 13.)

## Replaying captured streaming input in isolation
Capture micro-batches with `recorder.wrap`, then `replay_batch` applies a registered function
to one batch in isolation; stateful operators are flagged as not reproducible. (Example 19.)
