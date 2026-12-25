"""Typed data models shared by every subsystem.

Models are Pydantic v2 classes. Anything persisted carries a ``schema_version`` so that
manifests written by an older release can be read (or refused explicitly) by a newer one.
"""

from __future__ import annotations

import warnings
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

MANIFEST_SCHEMA = "wisen.sparkreplay.run-manifest/v1"
ENVIRONMENT_SCHEMA = "wisen.sparkreplay.environment/v1"
SNAPSHOT_SCHEMA = "wisen.sparkreplay.snapshot-manifest/v1"
COMMIT_SCHEMA = "wisen.sparkreplay.commit/v1"
BUNDLE_SCHEMA = "wisen.sparkreplay.bundle/v1"


# ``schema_json`` is a field name here; BaseModel's deprecated method of the same name is unused.
warnings.filterwarnings("ignore", message='Field name "schema_json"', category=UserWarning)


class _Model(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True, use_enum_values=False)


# --------------------------------------------------------------------------- lifecycle


class RunStatus(str, Enum):
    CREATED = "created"
    RECORDING = "recording"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    INTERRUPTED = "interrupted"
    PARTIALLY_RECORDED = "partially_recorded"
    REPLAYING = "replaying"
    VALIDATING = "validating"
    REPLAY_COMPLETED = "replay_completed"
    REPLAY_FAILED = "replay_failed"
    ARCHIVED = "archived"

    @property
    def active(self) -> bool:
        return self in (
            RunStatus.CREATED,
            RunStatus.RECORDING,
            RunStatus.RUNNING,
            RunStatus.REPLAYING,
            RunStatus.VALIDATING,
        )

    @property
    def finished(self) -> bool:
        return not self.active


# Allowed lifecycle transitions. Anything else is refused by the repository.
TRANSITIONS: dict[RunStatus, set[RunStatus]] = {
    RunStatus.CREATED: {RunStatus.RECORDING, RunStatus.REPLAYING, RunStatus.FAILED, RunStatus.INTERRUPTED},
    RunStatus.RECORDING: {
        RunStatus.RUNNING,
        RunStatus.COMPLETED,
        RunStatus.FAILED,
        RunStatus.INTERRUPTED,
        RunStatus.PARTIALLY_RECORDED,
    },
    RunStatus.RUNNING: {RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.INTERRUPTED, RunStatus.PARTIALLY_RECORDED},
    RunStatus.REPLAYING: {
        RunStatus.VALIDATING,
        RunStatus.REPLAY_COMPLETED,
        RunStatus.REPLAY_FAILED,
        RunStatus.INTERRUPTED,
    },
    RunStatus.VALIDATING: {RunStatus.REPLAY_COMPLETED, RunStatus.REPLAY_FAILED},
    RunStatus.COMPLETED: {RunStatus.ARCHIVED},
    RunStatus.FAILED: {RunStatus.ARCHIVED},
    RunStatus.INTERRUPTED: {RunStatus.ARCHIVED},
    RunStatus.PARTIALLY_RECORDED: {RunStatus.ARCHIVED},
    RunStatus.REPLAY_COMPLETED: {RunStatus.ARCHIVED},
    RunStatus.REPLAY_FAILED: {RunStatus.ARCHIVED},
    RunStatus.ARCHIVED: set(),
}


class RunKind(str, Enum):
    RECORDING = "recording"
    REPLAY = "replay"
    RECOVERY = "recovery"
    BRANCH = "branch"
    STREAMING = "streaming"
    IMPORTED = "imported"


class RecordingLevel(str, Enum):
    """How much a recording captures. Higher levels include everything of the lower ones."""

    METADATA = "metadata"  # operations, parameters, names, schemas; no plans, no data
    LIGHTWEIGHT = "lightweight"  # + execution plans and plan fingerprints
    SELECTIVE = "selective"  # + explicitly requested snapshots and checkpoints
    FULL = "full"  # + policy-driven automatic snapshots within the declared budget

    @property
    def rank(self) -> int:
        return ["metadata", "lightweight", "selective", "full"].index(self.value)


class RunInfo(_Model):
    run_id: str
    pipeline: str
    kind: RunKind = RunKind.RECORDING
    status: RunStatus
    level: RecordingLevel = RecordingLevel.SELECTIVE
    parent_run: str | None = None
    branch: str | None = None
    created_at: str
    started_at: str | None = None
    ended_at: str | None = None
    manifest_hash: str | None = None
    environment_hash: str | None = None
    graph_fingerprint: str | None = None
    spark_version: str | None = None
    policy_hash: str | None = None
    failure_signature: str | None = None
    failure_message: str | None = None
    description: str | None = None
    params: dict[str, Any] = Field(default_factory=dict)
    labels: dict[str, str] = Field(default_factory=dict)
    coverage: dict[str, Any] = Field(default_factory=dict)
    fidelity: float | None = None
    validation_status: str | None = None

    @property
    def id(self) -> str:
        return self.run_id


class Transition(_Model):
    run_id: str
    from_status: RunStatus | None
    to_status: RunStatus
    at: str
    reason: str | None = None


# --------------------------------------------------------------------------- graph


class NodeKind(str, Enum):
    SOURCE = "source"
    TRANSFORMATION = "transformation"
    FUNCTION = "function"
    SQL = "sql"
    STREAM_BATCH = "stream_batch"


class SideEffect(str, Enum):
    NONE = "none"  # read-only
    DRIVER_COLLECT = "driver_collect"  # brings data to the driver (collect, toPandas)
    EXTERNAL_WRITE = "external_write"  # writes outside the replay repository
    CATALOG_WRITE = "catalog_write"  # creates or modifies tables/views in a catalog
    USER_CODE = "user_code"  # runs arbitrary user code on executors (foreach)
    UNKNOWN = "unknown"


class Determinism(str, Enum):
    DETERMINISTIC = "deterministic"
    NONDETERMINISTIC = "nondeterministic"
    ORDER_DEPENDENT = "order_dependent"
    DEPENDS = "depends"
    UNKNOWN = "unknown"


class Replayability(_Model):
    """Whether a node can be recomputed from its structured descriptor, and why not."""

    replayable: bool
    reasons: list[str] = Field(default_factory=list)
    # "strict": structured parameters only; "registered": needs a registered callable
    level: str = "strict"


class Node(_Model):
    run_id: str
    node_id: str
    name: str
    kind: NodeKind
    op: str
    op_version: str = "1"
    stage: str | None = None
    parents: list[str] = Field(default_factory=list)
    params: dict[str, Any] = Field(default_factory=dict)
    display: str | None = None
    schema_json: str | None = None  # type: ignore[assignment]
    schema_fingerprint: str | None = None
    plan_fingerprint: str | None = None
    structural_key: str
    source_location: str | None = None
    created_at: str
    replay: Replayability = Field(default_factory=lambda: Replayability(replayable=False))
    determinism: Determinism = Determinism.UNKNOWN
    explicit_name: bool = False
    labels: dict[str, Any] = Field(default_factory=dict)


class ActionRecord(_Model):
    run_id: str
    action_id: str
    node_id: str
    op: str
    side_effect: SideEffect
    status: str  # running | succeeded | failed | skipped
    started_at: str
    ended_at: str | None = None
    duration_ms: float | None = None
    job_ids: list[int] = Field(default_factory=list)
    stage_summary: dict[str, Any] = Field(default_factory=dict)
    destination: str | None = None
    destination_format: str | None = None
    write_mode: str | None = None
    error: str | None = None
    result_meta: dict[str, Any] = Field(default_factory=dict)


# --------------------------------------------------------------------------- timeline


class EventOrigin(str, Enum):
    DRIVER = "driver"  # observed by this package in the driver process
    SPARK_STATUS = "spark_status"  # read from Spark's status tracker after the fact
    SPARK_EVENT_LOG = "spark_event_log"  # imported from a Spark event log (Spark's own timestamps)
    STREAMING_LISTENER = "streaming_listener"
    USER = "user"
    INFERRED = "inferred"  # derived ordering, not observed


class Event(_Model):
    run_id: str
    seq: int
    ts: str
    mono_ns: int | None = None
    kind: str
    node_id: str | None = None
    action_id: str | None = None
    origin: EventOrigin = EventOrigin.DRIVER
    data: dict[str, Any] = Field(default_factory=dict)


# --------------------------------------------------------------------------- snapshots


class SnapshotKind(str, Enum):
    FULL = "full"  # every row, stored as files: supports exact replay
    SAMPLE = "sample"  # bounded subset: inspection only
    STATISTICS = "statistics"  # column statistics only
    SCHEMA = "schema"  # schema only
    FINGERPRINT = "fingerprint"  # probabilistic content fingerprint only
    METADATA = "metadata"  # schema, plan and counts already known; nothing materialized
    EXTERNAL_VERSION = "external_version"  # reference to an immutable external table version


class SnapshotStatus(str, Enum):
    PENDING = "pending"
    COMPLETE = "complete"
    FAILED = "failed"
    EXPIRED = "expired"
    SKIPPED = "skipped"


class ReplayCapability(str, Enum):
    EXACT = "exact"  # complete row data; can stand in for the original dataset
    MASKED = "masked"  # complete rows but sensitive columns were masked at capture
    REFERENCE = "reference"  # external immutable version; depends on external retention
    NONE = "none"  # cannot stand in for the dataset (sample, statistics, schema...)


class SnapshotRole(str, Enum):
    SNAPSHOT = "snapshot"
    CHECKPOINT = "checkpoint"
    SOURCE = "source"
    BREAKPOINT = "breakpoint"
    STREAM_BATCH = "stream_batch"
    AUTO = "auto"
    REUSED = "reused"  # a replay target satisfied by historical data, not recomputed
    OUTPUT = "output"  # isolated capture of a replayed side-effecting output


class SnapshotFile(_Model):
    path: str  # relative to the snapshot data directory
    size: int
    sha256: str | None = None
    rows: int | None = None


class SnapshotInfo(_Model):
    snapshot_id: str
    run_id: str
    node_id: str
    name: str
    kind: SnapshotKind
    role: SnapshotRole = SnapshotRole.SNAPSHOT
    status: SnapshotStatus
    capability: ReplayCapability = ReplayCapability.NONE
    format: str | None = None
    location: str | None = None  # repository-relative data directory
    data_ref: str | None = None  # snapshot that owns the data files (deduplication)
    row_count: int | None = None
    row_count_source: str | None = None  # parquet_footer | spark_count | sample_limit
    bytes: int | None = None
    file_count: int | None = None
    schema_json: str | None = None  # type: ignore[assignment]
    schema_fingerprint: str | None = None
    content_hash: str | None = None
    fingerprint: dict[str, Any] | None = None
    statistics: dict[str, Any] | None = None
    masked_columns: list[str] = Field(default_factory=list)
    created_at: str
    completed_at: str | None = None
    retention_until: str | None = None
    manifest_hash: str | None = None
    external_ref: dict[str, Any] | None = None
    error: str | None = None
    notes: list[str] = Field(default_factory=list)

    @property
    def id(self) -> str:
        return self.snapshot_id

    @property
    def is_exact(self) -> bool:
        return self.status == SnapshotStatus.COMPLETE and self.capability == ReplayCapability.EXACT

    @property
    def has_rows(self) -> bool:
        return self.status == SnapshotStatus.COMPLETE and self.kind in (SnapshotKind.FULL, SnapshotKind.SAMPLE)


class SnapshotManifest(_Model):
    schema_version: str = SNAPSHOT_SCHEMA
    snapshot_id: str
    run_id: str
    node_id: str
    name: str
    kind: SnapshotKind
    format: str | None
    schema_json: str | None  # type: ignore[assignment]
    files: list[SnapshotFile] = Field(default_factory=list)
    row_count: int | None = None
    content_hash: str | None = None
    created_at: str
    writer: dict[str, Any] = Field(default_factory=dict)
    masked_columns: list[str] = Field(default_factory=list)


# --------------------------------------------------------------------------- sources


class SourceReproducibility(str, Enum):
    CAPTURED = "immutable_captured_snapshot"
    VERIFIED_VERSION = "verified_immutable_version"
    MUTABLE = "mutable_source"
    PARTIAL = "partially_reproducible_source"
    UNAVAILABLE = "unavailable_source"
    UNKNOWN = "unknown_source_state"


class SourceInfo(_Model):
    run_id: str
    node_id: str
    name: str
    format: str | None = None
    location: str | None = None
    reproducibility: SourceReproducibility = SourceReproducibility.UNKNOWN
    rereadable: bool = False
    reader: dict[str, Any] | None = None  # structured re-read descriptor (format, path, options...)
    redacted_options: list[str] = Field(default_factory=list)
    files: list[dict[str, Any]] = Field(default_factory=list)
    files_truncated: bool = False
    version: dict[str, Any] | None = None  # table version / snapshot id / offsets
    notes: list[str] = Field(default_factory=list)


# --------------------------------------------------------------------------- environment


class Provenance(str, Enum):
    OBSERVED = "observed"
    USER = "user_supplied"
    INFERRED = "inferred"
    MISSING = "missing"


class EnvValue(_Model):
    value: Any = None
    provenance: Provenance = Provenance.MISSING
    detail: str | None = None


class EnvironmentManifest(_Model):
    schema_version: str = ENVIRONMENT_SCHEMA
    captured_at: str
    values: dict[str, EnvValue] = Field(default_factory=dict)
    packages: dict[str, str] = Field(default_factory=dict)
    spark_conf: dict[str, str] = Field(default_factory=dict)
    sql_conf: dict[str, str] = Field(default_factory=dict)
    env_vars: dict[str, str] = Field(default_factory=dict)
    jvm_dependencies: list[str] = Field(default_factory=list)
    redacted_keys: list[str] = Field(default_factory=list)
    user_supplied: dict[str, Any] = Field(default_factory=dict)

    def get(self, key: str) -> Any:
        v = self.values.get(key)
        return v.value if v else None


# --------------------------------------------------------------------------- refs


class CommitInfo(_Model):
    commit_id: str
    run_id: str
    pipeline: str
    parents: list[str] = Field(default_factory=list)
    message: str
    author: str | None = None
    created_at: str
    manifest_hash: str
    environment_hash: str | None = None
    graph_fingerprint: str | None = None
    snapshots: list[dict[str, Any]] = Field(default_factory=list)
    validations: list[dict[str, Any]] = Field(default_factory=list)
    source_refs: dict[str, Any] = Field(default_factory=dict)
    schema_version: str = COMMIT_SCHEMA

    @property
    def id(self) -> str:
        return self.commit_id


class RefInfo(_Model):
    name: str
    kind: str  # tag | branch
    target_kind: str  # run | commit
    target_id: str
    created_at: str
    updated_at: str
    protected: bool = True
    meta: dict[str, Any] = Field(default_factory=dict)


# --------------------------------------------------------------------------- findings


class Severity(str, Enum):
    INFO = "info"
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"

    @property
    def rank(self) -> int:
        return ["info", "low", "medium", "high", "critical"].index(self.value)


class Finding(_Model):
    rule_id: str
    title: str
    category: str
    severity: Severity
    confidence: str = "high"  # high | medium | low
    message: str
    node: str | None = None
    evidence: list[str] = Field(default_factory=list)
    replay_impact: str = ""
    remediation: str = ""
    validation: str = ""


class Outcome(str, Enum):
    PASSED = "passed"
    FAILED = "failed"
    INCONCLUSIVE = "inconclusive"
    UNSUPPORTED = "unsupported"
    NOT_EXECUTED = "not_executed"
