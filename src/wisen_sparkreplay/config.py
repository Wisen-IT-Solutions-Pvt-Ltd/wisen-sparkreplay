"""Replay policy: recording, snapshot, replay, validation, privacy, retention and AI settings.

Policies load from YAML or dicts, support ``extends`` (inheritance from another file),
named ``profiles`` (dev, ci, prod...), per-pipeline and per-transformation sections, and
dotted CLI overrides (``replay.mode=compatible``). Unknown keys are rejected, so a typo never
silently falls back to a default.

Precedence: defaults < extended file < this file < profile < pipeline section < overrides.
Privacy rules are applied last and win over convenience settings (see :func:`enforce_privacy`).
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from .exceptions import ConfigurationError
from .models import RecordingLevel
from .utils.hashing import sha256_text
from .utils.jsonutil import canonical_dumps

MAX_POLICY_BYTES = 2 * 1024 * 1024
MAX_EXTENDS_DEPTH = 5


class _Section(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class RepositorySettings(_Section):
    location: str = "./spark-replay"
    backend: Literal["local", "fsspec"] = "local"
    # For backend=fsspec: where snapshot data lives (e.g. s3://bucket/replay) and the URI Spark
    # should use for the same place (e.g. s3a://bucket/replay). Metadata stays in ``location``.
    storage_uri: str | None = None
    spark_uri: str | None = None
    storage_options: dict[str, Any] = Field(default_factory=dict)


class CheckpointPolicy(_Section):
    every_named_stage: bool = False
    before_joins: bool = False
    after_aggregations: bool = False
    before: list[str] = Field(default_factory=list)
    after: list[str] = Field(default_factory=list)


class RecordingSettings(_Section):
    mode: RecordingLevel = RecordingLevel.SELECTIVE
    capture_environment: bool = True
    capture_packages: bool = True
    capture_execution_plans: bool = True
    # boundaries: plans at actions and snapshots; all: every transformation; none
    plan_capture: Literal["boundaries", "all", "none"] = "boundaries"
    capture_schemas: bool = True
    capture_runtime_metrics: bool = True
    capture_source_files: bool = True
    capture_source_locations: bool = True
    max_source_files: int = Field(default=10_000, ge=0)
    max_nodes: int = Field(default=20_000, ge=10)
    max_events: int = Field(default=200_000, ge=100)
    max_plan_chars: int = Field(default=200_000, ge=1_000)


class SnapshotSettings(_Section):
    format: Literal["parquet", "orc", "delta"] = "parquet"
    # explicit: only run.snapshot(); named: + every explicitly named step (full mode);
    # all: + every recorded transformation (full mode)
    strategy: Literal["explicit", "named", "all"] = "explicit"
    compression: str = "zstd"
    max_total_size_gb: float = Field(default=20.0, gt=0)
    max_snapshot_count: int = Field(default=50, ge=0)
    max_snapshot_size_gb: float | None = Field(default=None, gt=0)
    hash_files: bool = True
    fingerprint: bool = False
    statistics: bool = False
    sample_rows: int = Field(default=1000, ge=1, le=1_000_000)
    deduplicate: bool = True
    retention_days: int | None = Field(default=None, ge=1)
    checkpoint: CheckpointPolicy = Field(default_factory=CheckpointPolicy)


class ReplaySettings(_Section):
    mode: Literal["strict", "compatible", "best_effort", "snapshot_only", "metadata_only"] = "strict"
    allow_source_reread: bool = False
    allow_external_writes: bool = False
    require_approval: bool = True
    max_runtime_seconds: float = Field(default=3600, gt=0)
    apply_recorded_sql_conf: bool = True
    isolated_session: bool = True


class ValidationSettings(_Section):
    compare_schema: bool = True
    compare_rows: bool = True
    schema_mode: Literal["strict", "compatible", "ignore"] = "strict"
    rows: Literal["unordered_exact", "keyed", "count", "statistical", "fingerprint", "none"] = "unordered_exact"
    numeric_tolerance: float = Field(default=0.0, ge=0)
    timestamp_tolerance_us: int = Field(default=0, ge=0)
    keys: dict[str, list[str]] = Field(default_factory=dict)
    engine: Literal["auto", "spark", "duckdb"] = "auto"
    max_difference_samples: int = Field(default=20, ge=0, le=1000)


class PrivacySettings(_Section):
    redact_credentials: bool = True
    capture_raw_records: bool = False
    sensitive_columns: list[str] = Field(default_factory=list)
    mask_sensitive_in_snapshots: bool = False
    env_allowlist: list[str] = Field(default_factory=list)
    redact_sql_literals: bool = True  # in reports, search index and AI payloads (not in replay manifests)
    store_sql_text: bool = True
    preview_max_rows: int = Field(default=20, ge=0, le=10_000)
    preview_max_bytes: int = Field(default=256 * 1024, ge=1024)
    allowed_preview_columns: list[str] | None = None

    @field_validator("redact_credentials")
    @classmethod
    def _keep_redaction(cls, v: bool) -> bool:
        if not v:
            raise ValueError(
                "redact_credentials cannot be disabled: credentials are never persisted by design "
                "(supply them again at replay time instead)"
            )
        return v


class RetentionSettings(_Section):
    days: int | None = Field(default=None, ge=1)
    preserve_tagged_runs: bool = True
    preserve_committed_runs: bool = True
    preserve_branches: bool = True
    keep_last: int = Field(default=0, ge=0)


class AISettings(_Section):
    enabled: bool = False
    provider: Literal["anthropic", "openai", "openai-compatible"] | None = None
    model: str | None = None
    base_url: str | None = None
    api_key_env: str | None = None
    max_requests: int = Field(default=5, ge=1, le=1000)
    max_input_chars: int = Field(default=60_000, ge=1_000)
    max_output_tokens: int = Field(default=4_000, ge=256)
    timeout_s: float = Field(default=120.0, gt=0)
    max_retries: int = Field(default=2, ge=0, le=10)
    redact_paths: bool = True
    include_sample_rows: bool = False


class DashboardSettings(_Section):
    host: str = "127.0.0.1"
    port: int = Field(default=8765, ge=1, le=65535)
    auth_token_env: str | None = None


class TransformationPolicy(_Section):
    snapshot: Literal["full", "sample", "statistics", "schema", "fingerprint"] | None = None
    checkpoint: bool = False


class ReplayPolicy(_Section):
    repository: RepositorySettings = Field(default_factory=RepositorySettings)
    recording: RecordingSettings = Field(default_factory=RecordingSettings)
    snapshots: SnapshotSettings = Field(default_factory=SnapshotSettings)
    replay: ReplaySettings = Field(default_factory=ReplaySettings)
    validation: ValidationSettings = Field(default_factory=ValidationSettings)
    privacy: PrivacySettings = Field(default_factory=PrivacySettings)
    retention: RetentionSettings = Field(default_factory=RetentionSettings)
    ai: AISettings = Field(default_factory=AISettings)
    dashboard: DashboardSettings = Field(default_factory=DashboardSettings)
    transformations: dict[str, TransformationPolicy] = Field(default_factory=dict)
    # Raw sections kept for later resolution; validated when applied.
    profiles: dict[str, dict[str, Any]] = Field(default_factory=dict)
    pipelines: dict[str, dict[str, Any]] = Field(default_factory=dict)
    extends: str | None = None
    # Where the policy came from (informational, set by the loader).
    sources: list[str] = Field(default_factory=list)

    def fingerprint(self) -> str:
        data = self.model_dump(mode="json", exclude={"sources", "profiles", "pipelines", "extends"})
        return sha256_text(canonical_dumps(data))

    def for_pipeline(self, pipeline: str) -> ReplayPolicy:
        """This policy with the ``pipelines.<name>`` section applied."""
        section = self.pipelines.get(pipeline)
        if not section:
            return self
        base = self.model_dump(mode="json")
        merged = deep_merge(base, section)
        merged["sources"] = [*self.sources, f"pipelines.{pipeline}"]
        return _validate(merged)

    def transformation(self, name: str) -> TransformationPolicy | None:
        return self.transformations.get(name)

    @property
    def sensitive_columns(self) -> set[str]:
        return {c.lower() for c in self.privacy.sensitive_columns}


def deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def _coerce_scalar(text: str) -> Any:
    low = text.strip().lower()
    if low in ("true", "yes", "on"):
        return True
    if low in ("false", "no", "off"):
        return False
    if low in ("null", "none", "~"):
        return None
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        pass
    if text.startswith("[") or text.startswith("{"):
        return yaml.safe_load(text)
    return text


def parse_overrides(items: list[str] | dict[str, Any] | None) -> dict[str, Any]:
    """``["replay.mode=compatible", "snapshots.max_snapshot_count=10"]`` -> nested dict."""
    if not items:
        return {}
    pairs: list[tuple[str, Any]]
    if isinstance(items, dict):
        pairs = list(items.items())
    else:
        pairs = []
        for item in items:
            if "=" not in item:
                raise ConfigurationError(f"override {item!r} must look like section.key=value")
            key, _, value = item.partition("=")
            pairs.append((key.strip(), _coerce_scalar(value.strip())))
    out: dict[str, Any] = {}
    for key, value in pairs:
        parts = key.split(".")
        cursor = out
        for p in parts[:-1]:
            cursor = cursor.setdefault(p, {})
        cursor[parts[-1]] = value
    return out


def _read_yaml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise ConfigurationError(f"policy file not found: {path}")
    if path.stat().st_size > MAX_POLICY_BYTES:
        raise ConfigurationError(f"policy file {path} is larger than {MAX_POLICY_BYTES} bytes")
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except yaml.YAMLError as exc:
        raise ConfigurationError(f"invalid YAML in {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigurationError(f"policy file {path} must contain a mapping at the top level")
    return data


def _load_file_chain(path: Path, seen: tuple[Path, ...] = ()) -> tuple[dict[str, Any], list[str]]:
    resolved = path.resolve()
    if resolved in seen:
        raise ConfigurationError(f"policy 'extends' cycle: {' -> '.join(str(p) for p in (*seen, resolved))}")
    if len(seen) >= MAX_EXTENDS_DEPTH:
        raise ConfigurationError(f"policy 'extends' chain deeper than {MAX_EXTENDS_DEPTH} files")
    data = _read_yaml(resolved)
    parent = data.get("extends")
    sources = [str(resolved)]
    if parent:
        parent_path = (resolved.parent / str(parent)).resolve()
        base, base_sources = _load_file_chain(parent_path, (*seen, resolved))
        data = deep_merge(base, {k: v for k, v in data.items() if k != "extends"})
        sources = base_sources + sources
    return data, sources


def _validate(data: dict[str, Any]) -> ReplayPolicy:
    try:
        policy = ReplayPolicy.model_validate(data)
    except ValidationError as exc:
        lines = [f"  {'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors()]
        raise ConfigurationError("invalid replay policy:\n" + "\n".join(lines)) from exc
    return enforce_privacy(policy)


def enforce_privacy(policy: ReplayPolicy) -> ReplayPolicy:
    """Privacy settings override conflicting convenience settings."""
    if not policy.privacy.capture_raw_records and policy.ai.include_sample_rows:
        policy.ai.include_sample_rows = False
    return policy


def load_policy(
    source: str | Path | dict[str, Any] | ReplayPolicy | None = None,
    *,
    profile: str | None = None,
    overrides: list[str] | dict[str, Any] | None = None,
) -> ReplayPolicy:
    """Load and validate a policy from a YAML file, a dict, an existing policy or defaults."""
    if isinstance(source, ReplayPolicy):
        data = source.model_dump(mode="json")
        sources = list(source.sources)
    elif isinstance(source, dict):
        data, sources = copy.deepcopy(source), ["<dict>"]
    elif source is None:
        data, sources = {}, ["<defaults>"]
    else:
        data, sources = _load_file_chain(Path(source))
    data.pop("extends", None)
    if profile:
        profiles = data.get("profiles") or {}
        if profile not in profiles:
            raise ConfigurationError(
                f"profile {profile!r} not found (available: {', '.join(sorted(profiles)) or 'none'})"
            )
        data = deep_merge(data, profiles[profile] or {})
        sources.append(f"profile:{profile}")
    extra = parse_overrides(overrides)
    if extra:
        data = deep_merge(data, extra)
        sources.append("overrides")
    data["sources"] = sources
    return _validate(data)


def default_policy_yaml() -> str:
    """The commented default policy written by ``sparkreplay init``."""
    return """# wisen-sparkreplay policy. Unknown keys are rejected.
repository:
  location: "./spark-replay"
  backend: local

recording:
  mode: selective            # metadata | lightweight | selective | full
  capture_environment: true
  capture_execution_plans: true
  plan_capture: boundaries   # boundaries | all | none
  capture_runtime_metrics: true

snapshots:
  format: parquet
  strategy: explicit         # explicit | named | all (named/all apply in full mode)
  compression: zstd
  max_total_size_gb: 20
  max_snapshot_count: 50
  hash_files: true
  fingerprint: false         # extra Spark job per full snapshot
  deduplicate: true

replay:
  mode: strict               # strict | compatible | best_effort | snapshot_only | metadata_only
  allow_source_reread: false
  allow_external_writes: false
  require_approval: true
  max_runtime_seconds: 3600

validation:
  compare_schema: true
  compare_rows: true
  rows: unordered_exact      # unordered_exact | keyed | count | statistical | fingerprint | none
  numeric_tolerance: 0.0

privacy:
  redact_credentials: true
  capture_raw_records: false
  sensitive_columns: []
  preview_max_rows: 20

retention:
  days: 30
  preserve_tagged_runs: true
  preserve_committed_runs: true

ai:
  enabled: false

profiles:
  ci:
    replay:
      mode: strict
      allow_source_reread: false
      allow_external_writes: false
"""
