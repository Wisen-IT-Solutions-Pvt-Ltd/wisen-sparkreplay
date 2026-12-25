"""SQLite metadata index with versioned schema migrations.

SQLite runs in WAL mode with a busy timeout, which supports several processes recording into
one repository on one host. The database file must live on a local disk: SQLite locking is
unreliable on network file systems (NFS, SMB, OneDrive-style sync folders under heavy load).
"""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from ..exceptions import RepositoryError

SCHEMA_VERSION = 2

MIGRATIONS: list[tuple[int, str]] = [
    (
        1,
        """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    pipeline TEXT NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    level TEXT NOT NULL,
    parent_run TEXT,
    branch TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    ended_at TEXT,
    manifest_hash TEXT,
    environment_hash TEXT,
    graph_fingerprint TEXT,
    spark_version TEXT,
    policy_hash TEXT,
    failure_signature TEXT,
    failure_message TEXT,
    description TEXT,
    params_json TEXT NOT NULL DEFAULT '{}',
    labels_json TEXT NOT NULL DEFAULT '{}',
    coverage_json TEXT NOT NULL DEFAULT '{}',
    fidelity REAL,
    validation_status TEXT,
    owner_pid INTEGER,
    owner_host TEXT,
    heartbeat_at TEXT
);
CREATE INDEX IF NOT EXISTS ix_runs_pipeline ON runs(pipeline, created_at);
CREATE INDEX IF NOT EXISTS ix_runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS ix_runs_created ON runs(created_at);
CREATE INDEX IF NOT EXISTS ix_runs_parent ON runs(parent_run);
CREATE INDEX IF NOT EXISTS ix_runs_branch ON runs(branch);
CREATE INDEX IF NOT EXISTS ix_runs_failure ON runs(failure_signature);

CREATE TABLE IF NOT EXISTS run_transitions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    from_status TEXT,
    to_status TEXT NOT NULL,
    at TEXT NOT NULL,
    reason TEXT
);
CREATE INDEX IF NOT EXISTS ix_transitions_run ON run_transitions(run_id);

CREATE TABLE IF NOT EXISTS nodes (
    run_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    name TEXT NOT NULL,
    data_json TEXT NOT NULL,
    structural_key TEXT NOT NULL,
    schema_fp TEXT,
    PRIMARY KEY (run_id, node_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS ix_nodes_name ON nodes(run_id, name);
CREATE INDEX IF NOT EXISTS ix_nodes_key ON nodes(structural_key);
CREATE INDEX IF NOT EXISTS ix_nodes_schema ON nodes(schema_fp);

CREATE TABLE IF NOT EXISTS events (
    run_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    ts TEXT NOT NULL,
    kind TEXT NOT NULL,
    node_id TEXT,
    action_id TEXT,
    origin TEXT NOT NULL,
    data_json TEXT NOT NULL,
    mono_ns INTEGER,
    PRIMARY KEY (run_id, seq)
);
CREATE INDEX IF NOT EXISTS ix_events_kind ON events(run_id, kind);

CREATE TABLE IF NOT EXISTS actions (
    run_id TEXT NOT NULL,
    action_id TEXT NOT NULL,
    data_json TEXT NOT NULL,
    status TEXT NOT NULL,
    side_effect TEXT NOT NULL,
    PRIMARY KEY (run_id, action_id)
);

CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    capability TEXT NOT NULL,
    data_ref TEXT,
    content_hash TEXT,
    bytes INTEGER,
    created_at TEXT NOT NULL,
    data_json TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ix_snapshots_name ON snapshots(run_id, name);
CREATE INDEX IF NOT EXISTS ix_snapshots_node ON snapshots(run_id, node_id);
CREATE INDEX IF NOT EXISTS ix_snapshots_content ON snapshots(content_hash);
CREATE INDEX IF NOT EXISTS ix_snapshots_dataref ON snapshots(data_ref);

CREATE TABLE IF NOT EXISTS sources (
    run_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    data_json TEXT NOT NULL,
    PRIMARY KEY (run_id, node_id)
);

CREATE TABLE IF NOT EXISTS commits (
    commit_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    pipeline TEXT NOT NULL,
    created_at TEXT NOT NULL,
    data_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_commits_run ON commits(run_id);
CREATE INDEX IF NOT EXISTS ix_commits_pipeline ON commits(pipeline, created_at);

CREATE TABLE IF NOT EXISTS refs (
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    protected INTEGER NOT NULL DEFAULT 1,
    meta_json TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (kind, name)
);
CREATE INDEX IF NOT EXISTS ix_refs_target ON refs(target_id);

CREATE TABLE IF NOT EXISTS ref_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    old_target TEXT,
    new_target TEXT,
    at TEXT NOT NULL,
    reason TEXT
);

CREATE TABLE IF NOT EXISTS validations (
    validation_id TEXT PRIMARY KEY,
    original_run TEXT NOT NULL,
    replayed_run TEXT NOT NULL,
    outcome TEXT NOT NULL,
    classification TEXT NOT NULL,
    created_at TEXT NOT NULL,
    result_hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_validations_runs ON validations(original_run, replayed_run);

CREATE TABLE IF NOT EXISTS dataset_versions (
    dataset TEXT NOT NULL,
    version TEXT NOT NULL,
    seq INTEGER NOT NULL,
    snapshot_id TEXT,
    parent_version TEXT,
    created_at TEXT NOT NULL,
    data_json TEXT NOT NULL,
    PRIMARY KEY (dataset, version)
);
CREATE INDEX IF NOT EXISTS ix_dataset_versions_snapshot ON dataset_versions(snapshot_id);

CREATE TABLE IF NOT EXISTS gc_plans (
    plan_id TEXT PRIMARY KEY,
    created_at TEXT NOT NULL,
    status TEXT NOT NULL,
    data_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    at TEXT NOT NULL,
    actor TEXT,
    action TEXT NOT NULL,
    target_kind TEXT,
    target_id TEXT,
    details_json TEXT NOT NULL,
    prev_hash TEXT NOT NULL,
    hash TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS annotations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    author TEXT,
    text TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_annotations_target ON annotations(target_kind, target_id);

CREATE TABLE IF NOT EXISTS artifacts (
    run_id TEXT NOT NULL,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    object_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    meta_json TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (run_id, name)
);
CREATE INDEX IF NOT EXISTS ix_artifacts_object ON artifacts(object_id);
""",
    ),
    (
        2,
        """
CREATE TABLE IF NOT EXISTS stream_batches (
    run_id TEXT NOT NULL,
    query_name TEXT NOT NULL,
    batch_id INTEGER NOT NULL,
    query_id TEXT,
    query_run_id TEXT,
    snapshot_id TEXT,
    num_rows INTEGER,
    at TEXT NOT NULL,
    data_json TEXT NOT NULL,
    PRIMARY KEY (run_id, query_name, batch_id)
);
CREATE INDEX IF NOT EXISTS ix_stream_batches_query ON stream_batches(query_id, batch_id);

CREATE TABLE IF NOT EXISTS search_text (
    run_id TEXT PRIMARY KEY,
    body TEXT NOT NULL
);
""",
    ),
]


class Database:
    """Thread-safe SQLite connection wrapper with explicit transactions."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        try:
            self._conn = sqlite3.connect(str(self.path), timeout=30.0, isolation_level=None, check_same_thread=False)
        except sqlite3.Error as exc:  # pragma: no cover - environment specific
            raise RepositoryError(f"cannot open metadata database {self.path}: {exc}") from exc
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout = 30000")
        self._conn.execute("PRAGMA foreign_keys = ON")
        try:
            self._conn.execute("PRAGMA journal_mode = WAL")
        except sqlite3.DatabaseError:  # pragma: no cover - read-only media
            pass
        self._depth = 0
        self.fts = self._probe_fts()
        self.migrate()

    def _probe_fts(self) -> bool:
        try:
            self._conn.execute("CREATE VIRTUAL TABLE IF NOT EXISTS temp._fts_probe USING fts5(x)")
            self._conn.execute("DROP TABLE IF EXISTS temp._fts_probe")
            return True
        except sqlite3.OperationalError:
            return False

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        """A (re-entrant) write transaction. BEGIN IMMEDIATE takes the write lock up front."""
        with self._lock:
            outer = self._depth == 0
            if outer:
                self._conn.execute("BEGIN IMMEDIATE")
            self._depth += 1
            try:
                yield self._conn
            except BaseException:
                self._depth -= 1
                if outer:
                    self._conn.execute("ROLLBACK")
                raise
            else:
                self._depth -= 1
                if outer:
                    self._conn.execute("COMMIT")

    def execute(self, sql: str, params: tuple[Any, ...] | dict[str, Any] = ()) -> sqlite3.Cursor:
        with self._lock:
            return self._conn.execute(sql, params)

    def query(self, sql: str, params: tuple[Any, ...] | dict[str, Any] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return list(self._conn.execute(sql, params).fetchall())

    def one(self, sql: str, params: tuple[Any, ...] | dict[str, Any] = ()) -> sqlite3.Row | None:
        with self._lock:
            row: sqlite3.Row | None = self._conn.execute(sql, params).fetchone()
            return row

    def schema_version(self) -> int:
        try:
            row = self._conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
        except sqlite3.OperationalError:
            return 0
        return int(row[0]) if row else 0

    def migrate(self) -> None:
        with self._lock:
            current = self.schema_version()
            if current > SCHEMA_VERSION:
                raise RepositoryError(
                    f"repository metadata schema v{current} is newer than this release supports (v{SCHEMA_VERSION}); "
                    "upgrade wisen-sparkreplay"
                )
            for version, script in MIGRATIONS:
                if version <= current:
                    continue
                with self.tx() as c:
                    for statement in [s.strip() for s in script.split(";") if s.strip()]:
                        c.execute(statement)
                    c.execute(
                        "INSERT INTO meta(key, value) VALUES('schema_version', ?) "
                        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (str(version),),
                    )
            if self.fts:
                self._conn.execute(
                    "CREATE VIRTUAL TABLE IF NOT EXISTS search_fts USING fts5(run_id UNINDEXED, body, tokenize='unicode61')"
                )

    def backup(self, target: str | Path) -> None:
        dest = sqlite3.connect(str(target))
        try:
            with self._lock:
                self._conn.backup(dest)
        finally:
            dest.close()
