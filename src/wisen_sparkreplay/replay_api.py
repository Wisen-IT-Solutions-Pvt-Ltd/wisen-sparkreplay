"""``SparkReplay``: the public entry point.

Offline use (no Spark, no Java) covers history, graphs, timelines, snapshot inspection and
comparison (DuckDB), diagnostics, scoring, commits, tags, bundles and garbage collection.
Recording and replay need a Spark session passed explicitly; the package never creates an
uncontrolled Spark application on its own.
"""

from __future__ import annotations

import builtins
import contextlib
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

from .bundles import BundleInfo, export_bundle, import_bundle, inspect_bundle, verify_bundle
from .compare import ExecutionComparison, compare_runs
from .config import ReplayPolicy, load_policy
from .datasets import DatasetRegistry
from .debugging import TimeTravelDebugger
from .determinism import DeterminismReport, analyze_run
from .diff import DiffResult, diff_dataframes, diff_snapshots
from .environment import (
    EnvironmentComparison,
    capture_environment,
    compare_environments,
    conda_environment_candidate,
    dockerfile_candidate,
    requirements_txt,
)
from .exceptions import NotFoundError, ReplayError, SparkUnavailableError
from .functions import FunctionRegistry
from .gc import GarbageCollector, storage_recommendations, storage_usage
from .graph import ExecutionGraph
from .ids import new_id, validate_user_id
from .manifest import load_manifest
from .models import EnvironmentManifest, Outcome, RecordingLevel, RunInfo, RunKind, SnapshotInfo
from .recording.breakpoints import Breakpoint, BreakpointManager
from .recording.session import RecordingSession
from .recording.tracked import TrackedDataFrame
from .refs import Branch, BranchManager, CommitManager, TagManager
from .replay.executor import CancellationToken, ReplayExecutor, ReplayResult
from .replay.planner import ReplayPlan, plan_replay
from .replay.recovery import RecoveryPlan, create_recovery_plan
from .repository import Repository
from .rules import RuleContext, RuleReport, default_registry
from .scoring import FidelityReport, score_run
from .search import SearchHit, search, similar_runs
from .snapshots.engine import SnapshotEngine
from .snapshots.inspect import DatasetInspector, Preview
from .streaming import StreamingReplay
from .timeline import Timeline, import_event_log
from .utils.jsonutil import dumps
from .validation import ValidationResult, build_policy, validate_runs


class SnapshotHandle:
    """A recorded snapshot: metadata, offline preview and Spark loading."""

    def __init__(self, replay: SparkReplay, info: SnapshotInfo) -> None:
        self._replay = replay
        self.info = info

    @property
    def id(self) -> str:
        return self.info.snapshot_id

    @property
    def name(self) -> str:
        return self.info.name

    def load(self, spark: Any = None, *, verify: bool = False) -> Any:
        s = spark or self._replay.spark
        if s is None:
            raise SparkUnavailableError("loading a snapshot as a DataFrame needs a Spark session")
        return self._replay.snapshots.load(self.info, s, verify=verify)

    def preview(self, limit: int = 10, **kw: Any) -> Preview:
        return self._replay.inspector.preview(self.info, limit=limit, **kw)

    def schema(self) -> builtins.list[dict[str, Any]]:
        return self._replay.inspector.schema(self.info)

    def profile(self, *, scan: bool = False) -> dict[str, Any]:
        return (
            self._replay.inspector.profile_scan(self.info)
            if scan
            else self._replay.inspector.profile_metadata(self.info)
        )

    def verify(self) -> Any:
        return self._replay.snapshots.verify(self.info)

    def __repr__(self) -> str:
        return f"SnapshotHandle({self.info.run_id}/{self.info.name}, {self.info.kind.value}, {self.info.status.value})"


class RunHandle:
    def __init__(self, replay: SparkReplay, info: RunInfo) -> None:
        self._replay = replay
        self.info = info

    def __getattr__(self, item: str) -> Any:
        return getattr(self.info, item)

    @property
    def id(self) -> str:
        return self.info.run_id

    @property
    def status(self) -> str:
        return self.info.status.value

    def snapshots(self) -> builtins.list[SnapshotInfo]:
        return self._replay.repo.store.list_snapshots(self.info.run_id)

    def graph(self) -> ExecutionGraph:
        return self._replay.graph(self.info.run_id)

    def timeline(self) -> Timeline:
        return self._replay.timeline(self.info.run_id)

    def manifest(self) -> dict[str, Any]:
        return load_manifest(self._replay.repo, self.info)

    def __repr__(self) -> str:
        return f"RunHandle({self.info.run_id}, {self.info.pipeline}, {self.info.status.value})"


class RunsAccessor:
    def __init__(self, replay: SparkReplay) -> None:
        self._replay = replay

    def get(self, ref: str) -> RunHandle:
        return RunHandle(self._replay, self._replay.repo.run(ref))

    def list(self, **filters: Any) -> builtins.list[RunHandle]:
        return [RunHandle(self._replay, r) for r in self._replay.repo.store.list_runs(**filters)]

    def search(self, query: str, **filters: Any) -> builtins.list[SearchHit]:
        return search(self._replay.repo, query, **filters)

    def similar(self, ref: str, limit: int = 10) -> builtins.list[tuple[str, float]]:
        return similar_runs(self._replay.repo, self._replay.resolve(ref), limit=limit)


class EnvironmentView:
    def __init__(self, replay: SparkReplay, run_id: str) -> None:
        self._replay = replay
        self.run_id = run_id
        run = replay.repo.store.get_run(run_id)
        self.manifest: EnvironmentManifest | None = None
        if run.environment_hash:
            self.manifest = EnvironmentManifest.model_validate(replay.repo.objects.get_json(run.environment_hash))

    def _require(self) -> EnvironmentManifest:
        if self.manifest is None:
            raise NotFoundError(f"run {self.run_id} has no environment manifest")
        return self.manifest

    def compare_current(self) -> EnvironmentComparison:
        return compare_environments(self._require(), self._replay.current_environment())

    def compare(self, other_run: str) -> EnvironmentComparison:
        return compare_environments(
            self._require(), EnvironmentView(self._replay, self._replay.resolve(other_run))._require()
        )

    def export(self, path: str | Path) -> Path:
        p = Path(path)
        p.write_text(dumps(self._require().model_dump(mode="json")), encoding="utf-8")
        return p

    def requirements(self) -> str:
        return requirements_txt(self._require())

    def dockerfile(self) -> str:
        return dockerfile_candidate(self._require())

    def conda(self) -> str:
        return conda_environment_candidate(self._require())


class SparkReplay:
    """Execution recording, time-travel debugging and replay for PySpark.

    >>> replay = SparkReplay(spark=spark, repository="./spark-replay")   # doctest: +SKIP
    """

    def __init__(
        self,
        spark: Any = None,
        repository: str | Path | None = None,
        *,
        config: str | Path | dict[str, Any] | ReplayPolicy | None = None,
        profile: str | None = None,
        overrides: builtins.list[str] | dict[str, Any] | None = None,
        create: bool = True,
        registry: FunctionRegistry | None = None,
    ) -> None:
        if config is None and repository is not None and (Path(repository) / "policy.yaml").exists():
            config = Path(repository) / "policy.yaml"
        self.policy = load_policy(config, profile=profile, overrides=overrides)
        location = repository or self.policy.repository.location
        self.repo = Repository(location, self.policy, create=create)
        self.spark = spark
        self.registry = registry or FunctionRegistry()
        self.breakpoints = BreakpointManager()
        self.snapshots = SnapshotEngine(self.repo, self.policy)
        self.inspector = DatasetInspector(self.repo, self.snapshots, self.policy)
        self.datasets = DatasetRegistry(self.repo, self.snapshots)
        self.commits = CommitManager(self.repo, self.snapshots)
        self.tags = TagManager(self.repo)
        self.branches = BranchManager(self.repo, self)
        self.gc = GarbageCollector(self.repo, self.policy)
        self.runs = RunsAccessor(self)
        self.streaming = StreamingReplay(self)
        self.rules = default_registry()
        self.current_branch: str | None = None
        self.repo.recover_stale()
        self.repo.audit.append(
            "policy.loaded",
            target_kind="repository",
            target_id=self.repo.id,
            details={"policy_hash": self.policy.fingerprint(), "sources": self.policy.sources, "profile": profile},
        )

    # ------------------------------------------------------------------ registration
    def register_function(
        self, name: str | None = None, version: str = "1.0.0", **kw: Any
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator: add a function to the trusted callable registry (needed for replay)."""
        return self.registry.decorator(name=name, version=version, **kw)

    def register_udf(
        self,
        func: Callable[..., Any],
        *,
        name: str,
        return_type: Any = "string",
        version: str = "1.0.0",
        kind: str = "python",
        deterministic: bool = True,
        install: bool = True,
    ) -> Any:
        udf = self.registry.register_udf(
            func, name=name, return_type=return_type, version=version, kind=kind, deterministic=deterministic
        )
        if install and self.spark is not None:
            self.spark.udf.register(name, udf)
        return udf

    def register_predicate(
        self, name: str, version: str = "1.0.0"
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator for breakpoint predicates (``fn(df) -> bool``; may start Spark jobs)."""
        return self.registry.decorator(name=name, version=version, kind="predicate")

    # ------------------------------------------------------------------ recording
    def record(
        self,
        name: str,
        *,
        run_id: str | None = None,
        level: RecordingLevel | str | None = None,
        capture_environment: bool | None = None,
        params: dict[str, Any] | None = None,
        labels: dict[str, str] | None = None,
        description: str | None = None,
        branch: str | None = None,
        environment: dict[str, Any] | None = None,
    ) -> RecordingSession:
        """Start a recording session (use it with ``with``)."""
        pol = self.policy.for_pipeline(name)
        rid = validate_user_id(run_id, "run id") if run_id else new_id("run")
        lvl = RecordingLevel(level) if level else pol.recording.mode
        return RecordingSession(
            repo=self.repo,
            policy=pol,
            registry=self.registry,
            breakpoints=self.breakpoints,
            spark=self.spark,
            pipeline=name,
            run_id=rid,
            level=lvl,
            params=params,
            labels=labels,
            description=description,
            branch=branch or self.current_branch,
            capture_env=pol.recording.capture_environment if capture_environment is None else capture_environment,
            environment_user=environment,
        )

    def breakpoint(self, **kw: Any) -> Breakpoint:
        return self.breakpoints.add(**kw)

    @contextlib.contextmanager
    def debug_session(self, pipeline: str | None = None) -> Iterator[_DebugSession]:
        """Breakpoints active for recordings started inside the block (optionally one pipeline)."""
        ds = _DebugSession(self, pipeline)
        try:
            yield ds
        finally:
            for bp in ds.created:
                self.breakpoints.remove(bp.id)

    # ------------------------------------------------------------------ history & inspection
    def resolve(self, ref: str | RunInfo | RunHandle | ReplayResult) -> str:
        if isinstance(ref, ReplayResult):
            if not ref.run_id:
                raise ReplayError("the replay produced no run")
            return ref.run_id
        if isinstance(ref, (RunInfo, RunHandle)):
            return ref.run_id
        return self.repo.resolve_run(ref)

    def history(self, pipeline: str | None = None, **filters: Any) -> builtins.list[RunHandle]:
        return self.runs.list(pipeline=pipeline, **filters)

    def graph(self, run: str) -> ExecutionGraph:
        return ExecutionGraph.from_repo(self.repo, self.resolve(run))

    def timeline(self, run: str) -> Timeline:
        return Timeline(self.repo, self.resolve(run))

    def import_event_log(self, run: str, path: str | Path, **kw: Any) -> dict[str, int]:
        return import_event_log(self.repo, self.resolve(run), path, **kw)

    def snapshot(
        self, run_id: str | None = None, name: str | None = None, *, snapshot_id: str | None = None
    ) -> SnapshotHandle:
        if snapshot_id:
            return SnapshotHandle(self, self.repo.store.get_snapshot(snapshot_id))
        if run_id and name is None and "/" in run_id:
            run_id, name = run_id.split("/", 1)
        if not run_id or not name:
            raise ValueError("pass run_id= and name= (or 'run/name', or snapshot_id=)")
        info = self.repo.store.find_snapshot(self.resolve(run_id), name)
        if info is None:
            raise NotFoundError(f"run {run_id} has no snapshot {name!r}")
        return SnapshotHandle(self, info)

    def _snapshot_ref(self, ref: str | SnapshotHandle | SnapshotInfo) -> SnapshotInfo:
        if isinstance(ref, SnapshotHandle):
            return ref.info
        if isinstance(ref, SnapshotInfo):
            return ref
        if "/" in ref:
            run, _, name = ref.partition("/")
            try:
                return self.snapshot(run, name).info
            except NotFoundError:
                pass
        return self.repo.store.get_snapshot(ref)

    def debug(self, run_id: str) -> TimeTravelDebugger:
        return TimeTravelDebugger(self, self.resolve(run_id))

    def environment(self, run_id: str) -> EnvironmentView:
        return EnvironmentView(self, self.resolve(run_id))

    def current_environment(self) -> EnvironmentManifest:
        return capture_environment(
            self.spark, packages=self.policy.recording.capture_packages, env_allowlist=self.policy.privacy.env_allowlist
        )

    # ------------------------------------------------------------------ analysis
    def analyze_determinism(self, run_id: str) -> DeterminismReport:
        return analyze_run(self.repo, self.resolve(run_id))

    def diagnose(
        self,
        run_id: str,
        *,
        baseline: str | None = None,
        compare_current: bool = False,
        verify_integrity: bool = False,
        categories: set[str] | None = None,
    ) -> RuleReport:
        ctx = RuleContext(
            self.repo,
            self.resolve(run_id),
            policy=self.policy,
            registry=self.registry,
            current_environment=self.current_environment() if compare_current else None,
            baseline_run=self.resolve(baseline) if baseline else None,
            verify_integrity=verify_integrity,
        )
        return self.rules.evaluate(ctx, categories=categories)

    def readiness(self, run_id: str, *, compare_current: bool = False) -> FidelityReport:
        return score_run(
            self.repo,
            self.resolve(run_id),
            registry=self.registry,
            current_environment=self.current_environment() if (compare_current or self.spark is not None) else None,
        )

    def compare(self, baseline: str, candidate: str) -> ExecutionComparison:
        return compare_runs(
            self.repo,
            self.snapshots,
            self.resolve(baseline),
            self.resolve(candidate),
            spark=self.spark,
            sensitive=self.policy.sensitive_columns,
        )

    def diff(
        self,
        left: Any,
        right: Any,
        *,
        keys: builtins.list[str] | None = None,
        numeric_tolerance: float = 0.0,
        timestamp_tolerance_us: int = 0,
        engine: str = "auto",
        sample_limit: int = 20,
        columns: builtins.list[str] | None = None,
        mode: str = "rows",
        reveal: bool = False,
    ) -> DiffResult:
        """Compare two datasets: snapshot refs (``run/name`` or snapshot ids) or DataFrames."""
        from .recording.params import is_spark_dataframe

        kw = {
            "keys": keys,
            "numeric_tolerance": numeric_tolerance,
            "timestamp_tolerance_us": timestamp_tolerance_us,
            "sample_limit": sample_limit,
            "columns": columns,
            "sensitive_columns": self.policy.sensitive_columns,
            "reveal": reveal,
        }
        if isinstance(left, TrackedDataFrame):
            left = left.df
        if isinstance(right, TrackedDataFrame):
            right = right.df
        if is_spark_dataframe(left) or is_spark_dataframe(right):
            if self.spark is None:
                raise SparkUnavailableError("comparing DataFrames needs SparkReplay(spark=...)")
            l_df = left if is_spark_dataframe(left) else self.snapshots.load(self._snapshot_ref(left), self.spark)
            r_df = right if is_spark_dataframe(right) else self.snapshots.load(self._snapshot_ref(right), self.spark)
            return diff_dataframes(
                self.spark,
                l_df,
                r_df,
                left_label=str(getattr(left, "name", "left")) if not is_spark_dataframe(left) else "left",
                right_label="right",
                **kw,
            )
        a, b = self._snapshot_ref(left), self._snapshot_ref(right)
        return diff_snapshots(self.repo, self.snapshots, a, b, engine=engine, spark=self.spark, mode=mode, **kw)

    def validate(
        self, original: Any, replayed: Any, *, policy: dict[str, Any] | None = None, persist: bool = True
    ) -> ValidationResult:
        pol = build_policy(self.policy.validation, policy)
        return validate_runs(
            self.repo,
            self.snapshots,
            self.resolve(original),
            self.resolve(replayed),
            policy=pol,
            spark=self.spark,
            sensitive_columns=self.policy.sensitive_columns,
            persist=persist,
        )

    # ------------------------------------------------------------------ replay
    def plan_replay(
        self,
        run_id: Any,
        *,
        mode: str | None = None,
        from_transformation: str | None = None,
        to_transformation: str | None = None,
        targets: builtins.list[str] | None = None,
        reuse_snapshots: bool = True,
        overrides: dict[str, Any] | None = None,
        inputs: dict[str, Any] | None = None,
        allow_source_reread: bool | None = None,
        replay_writes: str = "skip",
    ) -> ReplayPlan:
        rid = self.resolve(run_id)
        return plan_replay(
            self.repo,
            self.registry,
            rid,
            mode=mode or self.policy.replay.mode,
            from_transformation=from_transformation,
            to_transformation=to_transformation,
            targets=targets,
            reuse_snapshots=reuse_snapshots,
            overrides=overrides,
            inputs=inputs,
            allow_source_reread=self.policy.replay.allow_source_reread
            if allow_source_reread is None
            else allow_source_reread,
            replay_writes=replay_writes,
            current_environment=self.current_environment() if self.spark is not None else None,
        )

    def replay(
        self,
        run_id: Any = None,
        *,
        mode: str | None = None,
        from_transformation: str | None = None,
        to_transformation: str | None = None,
        targets: builtins.list[str] | None = None,
        reuse_snapshots: bool = True,
        overrides: dict[str, Callable[..., Any]] | None = None,
        inputs: dict[str, Any] | None = None,
        source_options: dict[str, dict[str, Any]] | None = None,
        allow_source_reread: bool | None = None,
        replay_writes: str = "skip",
        validate: bool = False,
        validation_policy: dict[str, Any] | None = None,
        approved: bool = False,
        dry_run: bool = False,
        pipeline: Callable[[RecordingSession, dict[str, TrackedDataFrame]], Any] | None = None,
        cancel: CancellationToken | None = None,
        progress: Callable[..., None] | None = None,
        max_runtime_seconds: float | None = None,
        raise_on_unsupported: bool = False,
        _kind: RunKind = RunKind.REPLAY,
        _branch: str | None = None,
    ) -> ReplayResult:
        """Replay a recorded run (full, selective, or through ``pipeline=`` code on recorded inputs)."""
        if run_id is None:
            raise ValueError("pass the run (id, tag, branch or commit) to replay")
        rid = self.resolve(run_id)
        if pipeline is not None:
            return self._replay_pipeline(
                rid,
                pipeline,
                mode=mode or self.policy.replay.mode,
                inputs=inputs,
                allow_source_reread=allow_source_reread,
                approved=approved,
                validate=validate,
                validation_policy=validation_policy,
                dry_run=dry_run,
            )
        plan = self.plan_replay(
            rid,
            mode=mode,
            from_transformation=from_transformation,
            to_transformation=to_transformation,
            targets=targets,
            reuse_snapshots=reuse_snapshots,
            overrides=overrides,
            inputs=inputs,
            allow_source_reread=allow_source_reread,
            replay_writes=replay_writes,
        )
        plan.kind = _kind.value
        if dry_run:
            res = ReplayResult(status="planned", original_run=rid, plan=plan, mode=plan.mode.value)
            res.deviations = plan.deviations
            if plan.status == "unsupported":
                res.status = "unsupported"
            return res
        executor = ReplayExecutor(self.repo, self.policy, self.registry, self.spark)
        result = executor.execute(
            plan,
            approved=approved,
            overrides=overrides,
            inputs=inputs,
            source_options=source_options,
            replay_writes=replay_writes,
            branch=_branch,
            kind=_kind,
            cancel=cancel,
            progress=progress,
            max_runtime_seconds=max_runtime_seconds,
            raise_on_unsupported=raise_on_unsupported,
        )
        if validate and result.run_id and result.status in ("completed", "partial"):
            result.validation = self.validate(rid, result.run_id, policy=validation_policy)
            score_run(self.repo, rid, registry=self.registry)
        return result

    def _replay_pipeline(
        self,
        rid: str,
        pipeline: Callable[..., Any],
        *,
        mode: str,
        inputs: dict[str, Any] | None,
        allow_source_reread: bool | None,
        approved: bool,
        validate: bool,
        validation_policy: dict[str, Any] | None,
        dry_run: bool,
    ) -> ReplayResult:
        """Run current pipeline code on the inputs recorded for ``rid`` (regression testing)."""
        graph = self.graph(rid)
        source_names = [graph.nodes[n].name for n in graph.sources() if not graph.nodes[n].labels.get("untracked")]
        plan = plan_replay(
            self.repo,
            self.registry,
            rid,
            mode=mode,
            targets=source_names or None,
            inputs=inputs,
            allow_source_reread=self.policy.replay.allow_source_reread
            if allow_source_reread is None
            else allow_source_reread,
            current_environment=self.current_environment() if self.spark is not None else None,
        )
        plan.targets = source_names
        plan.kind = "pipeline"  # outputs come from the caller's code: validate every produced snapshot
        if dry_run or plan.status == "unsupported":
            return ReplayResult(
                status="unsupported" if plan.status == "unsupported" else "planned",
                original_run=rid,
                plan=plan,
                mode=plan.mode.value,
            )
        executor = ReplayExecutor(self.repo, self.policy, self.registry, self.spark)
        holder: dict[str, Any] = {}

        def run_pipeline(rec: RecordingSession, frames: dict[str, TrackedDataFrame]) -> None:
            holder["value"] = pipeline(rec, {k: v for k, v in frames.items() if k in source_names})

        # The pipeline creates its own snapshots; source frames are tracked inside the replay run.
        plan_inputs_only = plan
        for step in plan_inputs_only.steps:
            step.target = False
        result = executor.execute(plan_inputs_only, approved=approved, inputs=inputs, continue_with=run_pipeline)
        if validate and result.run_id and result.status == "completed":
            result.validation = self.validate(rid, result.run_id, policy=validation_policy)
        return result

    def create_recovery_plan(self, run_id: Any, **kw: Any) -> RecoveryPlan:
        rid = self.resolve(run_id.id if isinstance(run_id, RunHandle) else run_id)
        return create_recovery_plan(
            self.repo,
            self.registry,
            rid,
            current_environment=self.current_environment() if self.spark is not None else None,
            **kw,
        )

    def recover(
        self,
        plan: RecoveryPlan,
        *,
        approved: bool = False,
        corrected: dict[str, Callable[..., Any]] | None = None,
        inputs: dict[str, Any] | None = None,
        continue_with: Callable[..., None] | None = None,
        validate: bool = False,
    ) -> ReplayResult:
        if not approved:
            from .exceptions import ApprovalRequiredError

            raise ApprovalRequiredError(
                "recovery runs recorded steps again: review plan.preview() and pass approved=True"
            )
        for name in corrected or {}:
            step = plan.replay_plan.step(name)
            if step.strategy != "override":
                step.strategy = "override"
                step.reasons = []
                step.deviations.append("corrected function supplied at recovery time replaces the recorded operation")
        executor = ReplayExecutor(self.repo, self.policy, self.registry, self.spark)
        result = executor.execute(
            plan.replay_plan,
            approved=True,
            overrides=corrected,
            inputs=inputs,
            kind=RunKind.RECOVERY,
            continue_with=continue_with,
        )
        result.skipped_side_effects.extend(plan.pending_side_effects)
        return result

    def assess_determinism(
        self, run_id: str, *, repetitions: int = 2, policy: dict[str, Any] | None = None, mode: str = "compatible"
    ) -> dict[str, Any]:
        """Replay a run several times and validate the replays against each other and the original."""
        rid = self.resolve(run_id)
        replays = []
        for _ in range(max(2, repetitions)):
            r = self.replay(rid, mode=mode, reuse_snapshots=False)
            if r.status != "completed" or not r.run_id:
                return {
                    "run_id": rid,
                    "classification": "inconclusive",
                    "reason": f"replay {r.status}: {r.errors or r.plan.blocked}",
                }
            replays.append(r.run_id)
        pair = [self.validate(replays[0], other, policy=policy) for other in replays[1:]]
        vs_original = self.validate(rid, replays[0], policy=policy)
        outcomes = {v.outcome for v in pair}
        if outcomes == {Outcome.PASSED}:
            cls = pair[0].classification
        elif Outcome.FAILED in outcomes:
            cls = "not reproduced"
        else:
            cls = "inconclusive"
        return {
            "run_id": rid,
            "replays": replays,
            "between_replays": [v.as_dict() for v in pair],
            "against_original": vs_original.as_dict(),
            "classification": cls,
            "findings": self.analyze_determinism(rid).as_dict(),
            "scope": "repeated replays in this environment only; other hardware, partitioning or Spark versions are not covered",
        }

    # ------------------------------------------------------------------ branches, commits, tags
    def branch(
        self,
        name: str,
        *,
        from_run: str,
        from_transformation: str | None = None,
        parent: str | None = None,
        description: str | None = None,
    ) -> Branch:
        return self.branches.create(
            name, from_run=from_run, from_transformation=from_transformation, parent=parent, description=description
        )

    def checkout(self, name: str | None) -> None:
        """Make ``name`` the branch for new recordings (None returns to no branch)."""
        if name is not None:
            self.branches.get(name)
        self.current_branch = name

    def _branch_replay(
        self, branch: Branch, *, overrides: dict[str, Any] | None, mode: str, validate: bool, **kw: Any
    ) -> ReplayResult:
        result = self.replay(
            branch.base_run,
            mode=mode,
            from_transformation=branch.base_step or kw.pop("from_transformation", None),
            overrides=overrides,
            validate=validate,
            _kind=RunKind.BRANCH,
            _branch=branch.name,
            **kw,
        )
        if result.run_id and result.status in ("completed", "partial"):
            self.branches.set_head(branch.name, result.run_id)
        return result

    def commit(
        self, run_id: str, message: str, *, author: str | None = None, parents: builtins.list[str] | None = None
    ) -> Any:
        return self.commits.create(self.resolve(run_id), message, author=author, parents=parents)

    def tag(
        self,
        run_id: str | None = None,
        name: str | None = None,
        *,
        commit: str | None = None,
        kind: str = "named",
        force: bool = False,
    ) -> Any:
        if name is None:
            raise ValueError("a tag needs a name")
        return self.tags.create(
            name, run_id=self.resolve(run_id) if run_id else None, commit=commit, kind=kind, force=force
        )

    def annotate(self, target: str, text: str, *, author: str | None = None, kind: str = "run") -> int:
        tid = self.resolve(target) if kind == "run" else target
        return self.repo.store.add_annotation(kind, tid, text, author)

    # ------------------------------------------------------------------ artifacts
    def export_bundle(
        self,
        run_id: str,
        path: str | Path,
        *,
        include_snapshots: bool = False,
        redact_sensitive: bool = True,
        **kw: Any,
    ) -> BundleInfo:
        return export_bundle(
            self.repo,
            self.snapshots,
            self.resolve(run_id),
            path,
            include_snapshots=include_snapshots,
            redact_sensitive=redact_sensitive,
            sensitive_columns=self.policy.sensitive_columns,
            **kw,
        )

    def import_bundle(self, path: str | Path, *, run_id: str | None = None) -> str:
        return import_bundle(self.repo, path, run_id=run_id)

    inspect_bundle = staticmethod(inspect_bundle)
    verify_bundle = staticmethod(verify_bundle)

    def storage_usage(self) -> dict[str, Any]:
        return storage_usage(self.repo)

    def storage_recommendations(self) -> builtins.list[str]:
        return storage_recommendations(self.repo)

    def report(
        self,
        run_id: str,
        *,
        format: str = "html",
        path: str | Path | None = None,
        baseline: str | None = None,
        verify_integrity: bool = False,
    ) -> str:
        from .reporting import build_report, render

        text = render(build_report(self, run_id, baseline=baseline, verify_integrity=verify_integrity), format)
        if path:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).write_text(text, encoding="utf-8")
        return text

    def assistant(self, *, authorize: bool = False, provider: Any = None) -> Any:
        from .providers.assistant import AIReplayAssistant

        return AIReplayAssistant(self, authorize=authorize, provider=provider)

    def close(self) -> None:
        self.repo.close()

    def __enter__(self) -> SparkReplay:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class _DebugSession:
    def __init__(self, replay: SparkReplay, pipeline: str | None) -> None:
        self.replay = replay
        self.pipeline = pipeline
        self.created: builtins.list[Breakpoint] = []

    def breakpoint(self, **kw: Any) -> Breakpoint:
        kw.setdefault("pipeline", self.pipeline)
        bp = self.replay.breakpoints.add(**kw)
        self.created.append(bp)
        return bp

    @property
    def hits(self) -> builtins.list[Any]:
        ids = {b.id for b in self.created}
        return [h for h in self.replay.breakpoints.history if h.breakpoint_id in ids]

    def remove(self, bp: Breakpoint | str) -> None:
        bid = bp.id if isinstance(bp, Breakpoint) else bp
        self.replay.breakpoints.remove(bid)
        self.created = [b for b in self.created if b.id != bid]
