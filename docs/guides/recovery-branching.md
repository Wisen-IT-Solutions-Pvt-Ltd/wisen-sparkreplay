# Recovery, branches, commits and tags

## Failure recovery

```python
failed = replay.runs.get("failed_run_001")
plan = replay.create_recovery_plan(failed)
plan.preview()                      # failure, persisted recovery points, targets, pending writes
recovered = replay.recover(plan, approved=True, corrected={"enriched": enrich_fixed})
```

Recovery continues from *persisted* checkpoints and snapshots, not from the failed task
(that state ended with the application). It knows the steps recorded before the failure; pass
`continue_with=fn(run, frames)` to run the rest of your pipeline. External writes of the
failed run are listed and never repeated.

## Branches

```python
branch = replay.branch(name="experiment/new-join", from_run="run_2026_001", from_transformation="customer_join")
result = branch.replay(overrides={"customer_join": improved_join}, validate=True)
branch.compare("control")
```

A branch replays the base run with overrides; results are new runs on the branch and the
base run's artifacts are never modified. `replay.checkout(name)` records new runs on a branch.
Branch deletion keeps all runs and refuses while children or tagged/committed runs exist
(unless `force=True`). Merging branches is deliberately not provided: there is no general,
correct data semantics for it.

## Commits

```python
commit = replay.commit(run_id="run_2026_001", message="Validated customer ETL baseline")
replay.commits.verify(commit.id, deep=True)
replay.commits.log(commit.id)
```

A commit's id is the SHA-256 of its content: run manifest hash, environment hash, graph
fingerprint, snapshot manifest hashes, validation result hashes, parents, author, message.
It records the evidence, which does not make mutable external sources reproducible.

## Tags

```python
replay.tag(run_id="run_2026_001", name="production-baseline-v1", kind="baseline")
```

Tags are protected (moving one needs `force=True`; history is kept). Branches and pipeline
heads are mutable references; commits are immutable.
