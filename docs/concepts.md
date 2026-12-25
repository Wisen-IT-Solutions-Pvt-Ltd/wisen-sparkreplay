# Concepts

## Repository

A directory with `metadata.db` (SQLite index), `objects/` (content-addressed, write-once
manifests and plans), `snapshots/` (data files plus `_MANIFEST.json`), `locks/` and an
optional `policy.yaml`. With `repository.backend: fsspec` the data directories live on an
object store while metadata stays local.

## Runs and their lifecycle

created -> recording -> completed | failed | interrupted | partially_recorded; replays:
created -> replaying -> replay_completed | replay_failed; any finished run -> archived.
Every transition is persisted with time and reason. A run's manifest is written once, when it
finishes.

## Steps (nodes)

One node per recorded step: operation, structured parameters, parents, schema, plan
fingerprint, determinism class and replayability (with reasons). Kinds: source,
transformation, function, sql. The graph is the *source-level* graph of your program. It is
not Spark's optimized plan or its job/stage DAG; those are linked only through evidence
(plan fingerprints, job ids).

## Recording levels (operating modes)

| Mode | What it adds | Spark jobs it can start | Data it stores |
|---|---|---|---|
| metadata | steps, parameters, names, schemas, actions, environment | none of its own | none |
| lightweight | + execution plans (explain) | none | none |
| selective (default) | + snapshots you request | one per requested snapshot | snapshot data |
| full | + policy-driven automatic snapshots within budgets | one per automatic snapshot | snapshot data |
| inspection | reading history and snapshots | none (offline) | none |
| replay | recomputing steps | the replayed steps | replay snapshots |
| experimental branch | replay with overrides | same as replay | branch snapshots |
| recovery | replay from persisted checkpoints | same as replay | recovery snapshots |

The least intrusive setting is the default: selective recording, explicit snapshots, strict
replay, no source re-reads, no external writes.

## Snapshots

| Kind | Rows stored | Can stand in for the dataset |
|---|---|---|
| full | all | yes (capability `exact`; `masked` if sensitive columns were hashed) |
| sample | a bounded subset | no |
| statistics | none (column statistics) | no |
| fingerprint | none (probabilistic content fingerprint) | no |
| schema / metadata | none | no |
| external_version | none (reference to an immutable table version) | depends on external retention |

## Replay strategies

Each required step gets one: reuse_snapshot, load_captured_input, load_external_version,
reread_source, replacement_input, recompute, override or blocked. A plan with a blocked step
is *unsupported* and is not executed.

## Verdicts

Validation outcomes are passed, failed, inconclusive, unsupported and not_executed, each with
evidence. Classifications: exact match under the declared comparison policy, equivalent
within tolerance, statistically consistent, partially reproduced, not reproduced,
inconclusive, not evaluated. Verdicts apply only to the compared artifacts and the declared
policy, which the result lists under `scope`.
