# Troubleshooting

**`replay` says unsupported.** Read `plan.blocked` (or `sparkreplay replay RUN --dry-run`). Usual
causes: an input that was not captured (use `snapshot=True` or `run.source`), a step built from
Column objects (use `expr()`), an unregistered or changed function (register it, or use
compatible mode), a different Spark minor version (compatible mode).

**`requires_approval`.** The plan reads outside the repository (re-read source, external table
version). Review it and pass `approved=True` / `--approve`.

**Validation inconclusive.** A snapshot exists on one side only, a target was reused from
history, inputs were replaced or re-read, or the comparison engine was unavailable. The checks
list the reason.

**Snapshot failed: "no files were found".** Spark wrote to a different place than the
repository expected, usually a storage URI mapping problem (`repository.spark_uri`).

**DuckDB engine: "reads local snapshot files only".** Use `engine="spark"` for object-store repositories.

**Windows: Spark cannot write files.** Hadoop on Windows needs `winutils.exe` or an equivalent
native-IO setup; this is a Spark requirement, not specific to this package.

**SQLite "database is locked".** Keep the repository's metadata on a local disk; synced folders
and network shares are unsafe for SQLite.
