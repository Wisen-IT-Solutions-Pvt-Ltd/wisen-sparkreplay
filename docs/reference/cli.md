# Command line

Generated from the CLI by `tools/gen_docs.py`. Exit codes: 0 success/passed, 1 failed, 2 inconclusive, 3 usage or configuration error, 4 unsupported replay, 5 approval required.

## Global options

| Option | Description |
|---|---|
| `--repo, -r` | Replay repository directory (default ./spark-replay). |
| `--config, -c` | Policy YAML file. |
| `--profile` | Policy profile. |
| `--set` | Policy override section.key=value (repeatable). |
| `--output, -o` | human, json or yaml. |
| `--quiet, -q` |  |
| `--verbose, -v` |  |
| `--spark-master` | Start a Spark session with this master (e.g. local[4]) for commands that need Spark. |
| `--install-completion` | Install completion for the current shell. |
| `--show-completion` | Show completion for the current shell, to copy it or customize the installation. |

## `sparkreplay branch create`



| Parameter | Description |
|---|---|
| `NAME` | argument |
| `--from` |  |
| `--step` |  |
| `--parent` |  |
| `--description` |  |

## `sparkreplay branch delete`



| Parameter | Description |
|---|---|
| `NAME` | argument |
| `--force` |  |

## `sparkreplay branch list`



## `sparkreplay bundle export`



| Parameter | Description |
|---|---|
| `RUN` | argument |
| `--out` |  |
| `--include-snapshots` |  |
| `--no-redact` |  |

## `sparkreplay bundle import`



| Parameter | Description |
|---|---|
| `PATH` | argument |
| `--run-id` |  |

## `sparkreplay bundle inspect`



| Parameter | Description |
|---|---|
| `PATH` | argument |

## `sparkreplay bundle verify`



| Parameter | Description |
|---|---|
| `PATH` | argument |

## `sparkreplay ci check`

Regression gate: exit 0 passed, 1 failed, 2 inconclusive.

| Parameter | Description |
|---|---|
| `--baseline` |  |
| `--candidate` |  |
| `--rows` |  |
| `--key` |  |
| `--tolerance` |  |
| `--fail-on` |  |
| `--max-env-severity` |  |
| `--require-same-graph` |  |
| `--allow-inconclusive` |  |
| `--junit` |  |
| `--json` |  |

## `sparkreplay ci template`



| Parameter | Description |
|---|---|
| `SYSTEM` | argument |

## `sparkreplay commit`

Create an immutable, content-addressed commit of a run.

| Parameter | Description |
|---|---|
| `RUN` | argument |
| `--message, -m` |  |
| `--author` |  |

## `sparkreplay commits log`



| Parameter | Description |
|---|---|
| `REF` | argument |

## `sparkreplay commits verify`



| Parameter | Description |
|---|---|
| `REF` | argument |
| `--deep` |  |

## `sparkreplay compare`

Compare two runs (structure, outputs, environment, performance).

| Parameter | Description |
|---|---|
| `BASELINE` | argument |
| `CANDIDATE` | argument |
| `--data` | Also compare captured outputs row by row. |
| `--key` |  |

## `sparkreplay dashboard`

Start the read-only time-travel dashboard (binds 127.0.0.1 by default).

| Parameter | Description |
|---|---|
| `--host` |  |
| `--port` |  |
| `--token-env` | Environment variable holding the access token (required off localhost). |

## `sparkreplay debug`

Interactive time-travel debugger (commands: steps, goto NAME, next, prev, back, forward, where, schema, show [N], stats, compare-next, compare-prev, events, errors, quit).

| Parameter | Description |
|---|---|
| `RUN` | argument |

## `sparkreplay determinism analyze`



| Parameter | Description |
|---|---|
| `RUN` | argument |

## `sparkreplay diff`

Compare two snapshots (snapshot ids or RUN/NAME); offline with DuckDB unless --spark-master is set.

| Parameter | Description |
|---|---|
| `LEFT` | argument |
| `RIGHT` | argument |
| `--key, -k` |  |
| `--tolerance` |  |
| `--engine` |  |
| `--limit` |  |
| `--mode` | rows, count or fingerprint |

## `sparkreplay doctor`

Check the installation, optional dependencies and the repository.

## `sparkreplay environment compare`



| Parameter | Description |
|---|---|
| `RUN_A` | argument |
| `RUN_B` | argument |

## `sparkreplay environment export`

Export the environment manifest and reproduction candidates (nothing is installed).

| Parameter | Description |
|---|---|
| `RUN` | argument |
| `--out` |  |
| `--requirements` |  |
| `--dockerfile` |  |

## `sparkreplay environment inspect`



| Parameter | Description |
|---|---|
| `RUN` | argument |

## `sparkreplay gc apply`

Apply a saved plan (requires --approve; protections are re-checked).

| Parameter | Description |
|---|---|
| `PLAN_ID` | argument |
| `--approve` |  |
| `--purge-metadata` |  |

## `sparkreplay gc plan`

Plan a garbage collection (dry run: nothing is deleted).

| Parameter | Description |
|---|---|
| `--older-than` | e.g. 30d |
| `--pipeline` |  |
| `--keep-last` |  |
| `--no-orphans` |  |

## `sparkreplay graph`

The recorded transformation graph.

| Parameter | Description |
|---|---|
| `RUN` | argument |
| `--format, -f` | table, json, dot or mermaid |

## `sparkreplay history`

Execution history (newest first).

| Parameter | Description |
|---|---|
| `--pipeline, -p` |  |
| `--limit, -n` |  |
| `--status` |  |

## `sparkreplay init`

Create a replay repository (with a commented default policy.yaml).

| Parameter | Description |
|---|---|
| `PATH` | argument |

## `sparkreplay plugins list`



## `sparkreplay readiness`

Explainable replay readiness and observed fidelity scores.

| Parameter | Description |
|---|---|
| `RUN` | argument |

## `sparkreplay recover`

Recovery plan from persisted boundaries (execution needs --execute --approve).

| Parameter | Description |
|---|---|
| `RUN` | argument |
| `--dry-run` |  |
| `--approve` |  |
| `--register` |  |

## `sparkreplay replay`

Plan (default) or execute (--approve) a replay.

| Parameter | Description |
|---|---|
| `RUN` | argument |
| `--mode` | strict, compatible, best_effort, snapshot_only, metadata_only |
| `--from` | Replay from this step. |
| `--to` | Replay up to this step. |
| `--target` |  |
| `--no-reuse` | Recompute instead of reusing snapshots. |
| `--allow-source-reread` |  |
| `--validate` |  |
| `--dry-run` |  |
| `--approve` | Execute the replay (without it only the plan is shown). |
| `--register` | Import a module that registers functions/UDFs (trusted local code). |

## `sparkreplay report generate`



| Parameter | Description |
|---|---|
| `RUN` | argument |
| `--format, -f` |  |
| `--out` |  |
| `--baseline` |  |
| `--verify` |  |

## `sparkreplay rules list`



| Parameter | Description |
|---|---|
| `--category` |  |

## `sparkreplay rules run`

Run the diagnostics on a run.

| Parameter | Description |
|---|---|
| `RUN` | argument |
| `--baseline` |  |
| `--verify` |  |
| `--current-environment` |  |

## `sparkreplay runs inspect`

Steps, snapshots, sources and actions of a run.

| Parameter | Description |
|---|---|
| `RUN` | argument |

## `sparkreplay runs list`

List runs with filters and pagination.

| Parameter | Description |
|---|---|
| `--pipeline, -p` |  |
| `--status` |  |
| `--branch` |  |
| `--kind` |  |
| `-n` |  |
| `--offset` |  |

## `sparkreplay runs search`

Full-text search over run metadata (step names, sources, tags, failures).

| Parameter | Description |
|---|---|
| `QUERY` | argument |
| `--pipeline` |  |
| `--status` |  |
| `-n` |  |

## `sparkreplay runs show`

Run metadata, lifecycle transitions and coverage.

| Parameter | Description |
|---|---|
| `RUN` | argument |

## `sparkreplay snapshots inspect`

Schema, bounded preview (sensitive columns masked) and optional profile, offline.

| Parameter | Description |
|---|---|
| `SNAPSHOT` | argument |
| `--rows, -n` |  |
| `--profile` | Column profile from Parquet footers. |
| `--scan` | Full-scan profile with DuckDB. |

## `sparkreplay snapshots list`



| Parameter | Description |
|---|---|
| `RUN` | argument |

## `sparkreplay snapshots verify`

Re-hash the snapshot's files and compare them with its manifest.

| Parameter | Description |
|---|---|
| `SNAPSHOT` | argument |

## `sparkreplay storage usage`



## `sparkreplay tag`

Tag a run (tags are protected; moving one needs --force).

| Parameter | Description |
|---|---|
| `RUN` | argument |
| `NAME` | argument |
| `--kind` |  |
| `--force` |  |

## `sparkreplay tags history`



| Parameter | Description |
|---|---|
| `NAME` | argument |

## `sparkreplay tags list`



| Parameter | Description |
|---|---|
| `--kind` |  |

## `sparkreplay timeline`

Chronological events (driver order) with their origins.

| Parameter | Description |
|---|---|
| `RUN` | argument |
| `--kind` |  |
| `--category` | transformation, failure, snapshot, action, breakpoint |
| `--step` |  |
| `--search` |  |
| `--import-event-log` | Import a Spark event log first. |

## `sparkreplay validate`

Validate a replay (or second run) against an original under the configured policy.

| Parameter | Description |
|---|---|
| `ORIGINAL` | argument |
| `REPLAYED` | argument |
| `--rows` |  |
| `--key` |  |
| `--tolerance` |  |
| `--junit` |  |
| `--engine` |  |

## `sparkreplay version`

Show the package version.

