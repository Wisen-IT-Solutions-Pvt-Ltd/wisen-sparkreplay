"""Built-in replay and reproducibility diagnostic rules.

Rule ids: REC (recording), SNP (snapshots), SRC (sources), TRF (transformations), SFX (side
effects), DET (determinism), ENV (environment), CFG (configuration), SCH (schema), STR
(streaming), STO (storage), INT (integrity). Families such as CFG and DET are generated from
tables, but each entry is a separate, independently verifiable check with its own impact and
remediation.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import timedelta
from typing import Any

from ..environment import KEY_PACKAGES, SQL_CONF_CATALOG, compare_environments
from ..models import (
    NodeKind,
    ReplayCapability,
    RunStatus,
    Severity,
    SideEffect,
    SnapshotKind,
    SnapshotRole,
    SnapshotStatus,
    SourceReproducibility,
)
from ..sources import delta_version_available, verify_files_unchanged
from ..utils.timeutil import parse_iso, utcnow
from .base import Rule, RuleContext, RuleHit, RuleRegistry

R = RuleRegistry()
rule = R.rule
S = Severity

# ============================================================================ recording


@rule(
    "REC001",
    "Recording interrupted",
    "recording",
    S.HIGH,
    "The recording ended without finishing (process exit, Ctrl+C, crash).",
    "Snapshots written after the interruption are missing; pending snapshots are never used.",
    "Re-run the pipeline; use recovery from the last complete checkpoint.",
)
def _rec001(ctx: RuleContext) -> Iterator[RuleHit]:
    if ctx.run.status == RunStatus.INTERRUPTED:
        yield RuleHit(
            f"run {ctx.run_id} was interrupted", evidence=[ctx.run.failure_message or "no exception recorded"]
        )


@rule(
    "REC002",
    "Pipeline failed",
    "recording",
    S.HIGH,
    "The recorded pipeline raised an exception.",
    "Outputs after the failure point were never produced and are unknown to the recording.",
    "Inspect the failure in the timeline; create a recovery plan.",
)
def _rec002(ctx: RuleContext) -> Iterator[RuleHit]:
    if ctx.run.status in (RunStatus.FAILED, RunStatus.REPLAY_FAILED):
        yield RuleHit(
            ctx.run.failure_message or "the run failed", evidence=[f"failure signature {ctx.run.failure_signature}"]
        )


@rule(
    "REC003",
    "Partially recorded",
    "recording",
    S.MEDIUM,
    "Some requested snapshots failed or a recording budget was exhausted.",
    "Replay boundaries planned around the missing artifacts are unavailable.",
    "Check snapshot errors and raise budgets (snapshots.max_*, recording.max_*).",
)
def _rec003(ctx: RuleContext) -> Iterator[RuleHit]:
    cov = ctx.run.coverage or {}
    problems = list(cov.get("snapshot_problems", [])) + list(cov.get("budget_notes", []))
    if ctx.run.status == RunStatus.PARTIALLY_RECORDED or problems:
        yield RuleHit("recording is incomplete", evidence=problems[:10])


@rule(
    "REC004",
    "No data snapshots",
    "recording",
    S.MEDIUM,
    "The run captured no complete full snapshot.",
    "No step can be inspected row by row or used as a replay boundary; full replay needs captured or pinned sources.",
    "Snapshot the inputs (run.track(df, snapshot=True)) and key outputs (run.snapshot).",
)
def _rec004(ctx: RuleContext) -> Iterator[RuleHit]:
    if not any(s.is_exact for s in ctx.snapshots):
        yield RuleHit("no complete full snapshot was recorded")


@rule(
    "REC005",
    "Metadata-level recording",
    "recording",
    S.INFO,
    "The run was recorded at the metadata or lightweight level.",
    "Snapshots were downgraded to schemas; data replay depends entirely on re-readable sources.",
    "Record at the selective level for runs you may need to replay.",
)
def _rec005(ctx: RuleContext) -> Iterator[RuleHit]:
    if ctx.run.level.value in ("metadata", "lightweight"):
        yield RuleHit(f"recording level {ctx.run.level.value}")


@rule(
    "REC006",
    "Untracked operations",
    "recording",
    S.MEDIUM,
    "Steps were produced by DataFrame methods outside the replayable catalog.",
    "These steps cannot be recomputed; replay must reuse a snapshot at or after them.",
    "Use catalog methods, expr() strings or a registered function, or snapshot right after the step.",
)
def _rec006(ctx: RuleContext) -> Iterator[RuleHit]:
    for n in ctx.nodes:
        if n.op.startswith("untracked:"):
            yield RuleHit(f"{n.name}: {n.op}", node=n.name, evidence=[n.display or ""])


@rule(
    "REC007",
    "Untracked input DataFrame",
    "recording",
    S.HIGH,
    "A DataFrame entered a tracked step without run.track() or run.source().",
    "Its data is not captured and cannot be re-read: every step depending on it is unreplayable without a snapshot.",
    "Wrap it with run.track(df, name=..., snapshot=True).",
)
def _rec007(ctx: RuleContext) -> Iterator[RuleHit]:
    for n in ctx.nodes:
        if n.kind == NodeKind.SOURCE and n.labels.get("untracked"):
            yield RuleHit(f"untracked input {n.name}", node=n.name)


@rule(
    "REC008",
    "Node budget exhausted",
    "recording",
    S.HIGH,
    "recording.max_nodes was reached; later steps were not recorded.",
    "The graph is truncated: steps after the budget are invisible to replay and debugging.",
    "Raise recording.max_nodes or record a narrower scope.",
)
def _rec008(ctx: RuleContext) -> Iterator[RuleHit]:
    for note in (ctx.run.coverage or {}).get("budget_notes", []):
        if "node budget" in note:
            yield RuleHit(note)


@rule(
    "REC009",
    "Event budget exhausted",
    "recording",
    S.LOW,
    "recording.max_events was reached; later timeline events were dropped.",
    "Timeline gaps after the budget; replay is unaffected.",
    "Raise recording.max_events.",
)
def _rec009(ctx: RuleContext) -> Iterator[RuleHit]:
    for note in (ctx.run.coverage or {}).get("budget_notes", []):
        if "event budget" in note:
            yield RuleHit(note)


@rule(
    "REC010",
    "No execution plans captured",
    "recording",
    S.LOW,
    "No step has a captured execution plan.",
    "Plan changes between runs cannot be detected.",
    "Keep recording.capture_execution_plans on (boundaries is cheap).",
)
def _rec010(ctx: RuleContext) -> Iterator[RuleHit]:
    if ctx.run.level.value != "metadata" and ctx.nodes and not any(n.plan_fingerprint for n in ctx.nodes):
        yield RuleHit("no plan fingerprints recorded")


@rule(
    "REC011",
    "Steps without schemas",
    "recording",
    S.LOW,
    "Some steps have no recorded schema.",
    "Schema-change detection and offline schema inspection are incomplete.",
    "Keep recording.capture_schemas on.",
)
def _rec011(ctx: RuleContext) -> Iterator[RuleHit]:
    missing = [n.name for n in ctx.nodes if not n.schema_json]
    if missing:
        yield RuleHit(f"{len(missing)} step(s) without schema", evidence=missing[:10])


@rule(
    "REC012",
    "Unnamed output steps",
    "recording",
    S.INFO,
    "Final steps carry automatic names only.",
    "Automatic names depend on call order; comparisons across code changes are less reliable.",
    "Name important steps with .named('...').",
)
def _rec012(ctx: RuleContext) -> Iterator[RuleHit]:
    for nid in ctx.graph.sinks():
        n = ctx.graph.nodes[nid]
        if not n.explicit_name and n.kind != NodeKind.SOURCE:
            yield RuleHit(f"{n.name} has an automatic name", node=n.name)


@rule(
    "REC013",
    "Environment not captured",
    "recording",
    S.MEDIUM,
    "The run has no environment manifest.",
    "Strict replay refuses the run; environment drift cannot be detected.",
    "Keep recording.capture_environment on.",
)
def _rec013(ctx: RuleContext) -> Iterator[RuleHit]:
    if not ctx.run.environment_hash:
        yield RuleHit("no environment manifest")


@rule(
    "REC014",
    "Manifest missing",
    "recording",
    S.HIGH,
    "The run has no finalized manifest.",
    "The run cannot be committed, bundled or compared reliably.",
    "Finish the recording session (use it as a context manager).",
    requires=("graph",),
)
def _rec014(ctx: RuleContext) -> Iterator[RuleHit]:
    if ctx.run.status.finished and not ctx.run.manifest_hash:
        yield RuleHit("finished run without a manifest")


@rule(
    "REC015",
    "Failed actions",
    "recording",
    S.HIGH,
    "One or more recorded actions failed.",
    "The failing action's step and everything downstream have no output in this run.",
    "Inspect the action error; recover from the nearest checkpoint.",
)
def _rec015(ctx: RuleContext) -> Iterator[RuleHit]:
    for a in ctx.actions:
        if a.status == "failed":
            yield RuleHit(f"{a.op} failed: {(a.error or '')[:200]}", node=ctx.node_name(a.node_id))


@rule(
    "REC016",
    "No outputs recorded",
    "recording",
    S.LOW,
    "The run has steps but neither actions nor snapshots.",
    "Nothing was materialized: there is no evidence of what the pipeline produced.",
    "Snapshot or write the outputs inside the recording session.",
)
def _rec016(ctx: RuleContext) -> Iterator[RuleHit]:
    if ctx.nodes and not ctx.actions and not ctx.snapshots:
        yield RuleHit("no actions and no snapshots")


@rule(
    "REC017",
    "Driver collection actions",
    "recording",
    S.INFO,
    "Actions brought data to the driver (collect, toPandas, show).",
    "Results returned to Python are not captured; downstream Python logic is outside the recording.",
    "Keep driver-side logic minimal or snapshot the DataFrame before collecting.",
)
def _rec017(ctx: RuleContext) -> Iterator[RuleHit]:
    ops = sorted({a.op for a in ctx.actions if a.side_effect == SideEffect.DRIVER_COLLECT})
    if ops:
        yield RuleHit("driver collection: " + ", ".join(ops))


@rule(
    "REC018",
    "Runtime metrics unavailable",
    "recording",
    S.INFO,
    "Spark job ids were not observed for actions.",
    "Timeline and comparisons lack job/stage evidence (typical on Spark Connect).",
    "Import a Spark event log (sparkreplay timeline --import-event-log) when available.",
)
def _rec018(ctx: RuleContext) -> Iterator[RuleHit]:
    if ctx.actions and not any(a.stage_summary.get("available") for a in ctx.actions):
        yield RuleHit("no action has job evidence")


# ============================================================================ snapshots


@rule(
    "SNP001",
    "Failed snapshot",
    "snapshots",
    S.HIGH,
    "A snapshot failed while being written.",
    "The step is not a usable replay boundary in this run.",
    "Check the error, storage permissions and budgets; re-record.",
    requires=("snapshots",),
)
def _snp001(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.snapshots:
        if s.status == SnapshotStatus.FAILED:
            yield RuleHit(f"{s.name}: {s.error}", node=ctx.node_name(s.node_id))


@rule(
    "SNP002",
    "Pending snapshot",
    "snapshots",
    S.MEDIUM,
    "A snapshot was never published.",
    "Its files may be partial and are never used; garbage collection removes them.",
    "Re-record; run `sparkreplay gc plan` to clean up.",
    requires=("snapshots",),
)
def _snp002(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.snapshots:
        if s.status == SnapshotStatus.PENDING and ctx.run.status.finished:
            yield RuleHit(f"{s.name} is still pending", node=ctx.node_name(s.node_id))


@rule(
    "SNP003",
    "Snapshot skipped by budget",
    "snapshots",
    S.MEDIUM,
    "A snapshot was skipped because a budget was reached.",
    "The step is not captured.",
    "Raise snapshots.max_snapshot_count / max_total_size_gb or snapshot fewer steps.",
    requires=("snapshots",),
)
def _snp003(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.snapshots:
        if s.status == SnapshotStatus.SKIPPED:
            yield RuleHit(f"{s.name}: {s.error}", node=ctx.node_name(s.node_id))


@rule(
    "SNP004",
    "Sample used at an output",
    "snapshots",
    S.MEDIUM,
    "An output step has only a sample snapshot.",
    "A sample is not the dataset: it cannot be replayed from or validated row by row.",
    "Use a full snapshot for outputs you need to compare.",
    requires=("snapshots",),
)
def _snp004(ctx: RuleContext) -> Iterator[RuleHit]:
    sinks = set(ctx.graph.sinks())
    for s in ctx.snapshots:
        if s.kind == SnapshotKind.SAMPLE and s.node_id in sinks and not ctx.graph.exact_snapshot(s.node_id):
            yield RuleHit(f"{s.name} is a sample", node=ctx.node_name(s.node_id))


@rule(
    "SNP005",
    "Masked snapshot",
    "snapshots",
    S.LOW,
    "Sensitive columns were masked when the snapshot was written.",
    "The snapshot cannot stand in for the original data in exact replay.",
    "Accept masked comparisons or store sensitive columns in an access-controlled repository.",
    requires=("snapshots",),
)
def _snp005(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.snapshots:
        if s.capability == ReplayCapability.MASKED:
            yield RuleHit(f"{s.name}: masked {', '.join(s.masked_columns)}", node=ctx.node_name(s.node_id))


@rule(
    "SNP006",
    "Snapshot expired",
    "snapshots",
    S.MEDIUM,
    "A snapshot's data was removed by retention.",
    "Dataset versions and replay boundaries that referenced it are stale.",
    "Tag or commit runs you need to keep.",
    requires=("snapshots",),
)
def _snp006(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.snapshots:
        if s.status == SnapshotStatus.EXPIRED:
            yield RuleHit(f"{s.name} expired", node=ctx.node_name(s.node_id))


@rule(
    "SNP007",
    "Snapshot near retention",
    "snapshots",
    S.LOW,
    "A snapshot's retention date is within 7 days.",
    "It will become unavailable for replay.",
    "Tag, commit or extend retention.",
    requires=("snapshots",),
)
def _snp007(ctx: RuleContext) -> Iterator[RuleHit]:
    soon = utcnow() + timedelta(days=7)
    for s in ctx.snapshots:
        if s.retention_until and s.status == SnapshotStatus.COMPLETE and parse_iso(s.retention_until) < soon:
            yield RuleHit(f"{s.name} expires at {s.retention_until}", node=ctx.node_name(s.node_id))


@rule(
    "SNP008",
    "Large snapshot",
    "snapshots",
    S.INFO,
    "A snapshot is larger than 5 GiB.",
    "Snapshot cost and storage use are significant.",
    "Snapshot later (after filters/aggregations) or use external versions.",
    requires=("snapshots",),
)
def _snp008(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.snapshots:
        if (s.bytes or 0) > 5 * 1024**3 and (s.data_ref in (None, s.snapshot_id)):
            yield RuleHit(f"{s.name}: {s.bytes} bytes", node=ctx.node_name(s.node_id))


@rule(
    "SNP009",
    "Empty snapshot",
    "snapshots",
    S.INFO,
    "A full snapshot has zero rows.",
    "Often a filter or join removed everything; replays of empty data prove little.",
    "Check upstream filters and join keys.",
    requires=("snapshots",),
)
def _snp009(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.snapshots:
        if s.kind == SnapshotKind.FULL and s.status == SnapshotStatus.COMPLETE and s.row_count == 0:
            yield RuleHit(f"{s.name} is empty", node=ctx.node_name(s.node_id))


@rule(
    "SNP010",
    "Unhashed snapshot files",
    "snapshots",
    S.LOW,
    "Snapshot files were not hashed (snapshots.hash_files=false).",
    "Integrity can be checked by size only; deduplication is disabled.",
    "Enable snapshots.hash_files.",
    requires=("snapshots",),
)
def _snp010(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.snapshots:
        if s.kind == SnapshotKind.FULL and s.status == SnapshotStatus.COMPLETE and not s.content_hash:
            yield RuleHit(f"{s.name} has no content hash", node=ctx.node_name(s.node_id))


@rule(
    "SNP011",
    "Inputs not captured",
    "snapshots",
    S.MEDIUM,
    "Sources have no full snapshot and no pinned version.",
    "Full replay must re-read mutable sources (never in strict mode).",
    "Capture inputs with run.track(df, snapshot=True) or read Delta/Iceberg through run.source.",
    requires=("snapshots", "sources"),
)
def _snp011(ctx: RuleContext) -> Iterator[RuleHit]:
    for src in ctx.sources:
        if src.reproducibility not in (SourceReproducibility.CAPTURED, SourceReproducibility.VERIFIED_VERSION):
            yield RuleHit(f"{src.name}: {src.reproducibility.value}", node=src.name)


@rule(
    "SNP012",
    "Breakpoint snapshots only",
    "snapshots",
    S.INFO,
    "Some steps were captured only by breakpoints.",
    "Breakpoint snapshots are debugging aids and are excluded from validation.",
    "Use run.snapshot for artifacts you want to validate.",
    requires=("snapshots",),
)
def _snp012(ctx: RuleContext) -> Iterator[RuleHit]:
    bp = [s for s in ctx.snapshots if s.role == SnapshotRole.BREAKPOINT]
    if bp:
        yield RuleHit(f"{len(bp)} breakpoint snapshot(s)", evidence=[s.name for s in bp[:10]])


@rule(
    "SNP013",
    "Deduplicated snapshots",
    "snapshots",
    S.INFO,
    "Snapshots share byte-identical files with earlier snapshots.",
    "Storage is shared; garbage collection keeps shared files while any reference lives.",
    "None needed.",
    requires=("snapshots",),
)
def _snp013(ctx: RuleContext) -> Iterator[RuleHit]:
    shared = [
        s.name for s in ctx.snapshots if s.data_ref and s.data_ref != s.snapshot_id and s.role != SnapshotRole.REUSED
    ]
    if shared:
        yield RuleHit(f"{len(shared)} deduplicated snapshot(s)", evidence=shared[:10])


@rule(
    "SNP014",
    "No fingerprint for comparison",
    "snapshots",
    S.INFO,
    "Output snapshots have no content fingerprint.",
    "Cheap probabilistic comparisons across runs are unavailable (exact diff still works).",
    "Set snapshots.fingerprint=true for outputs.",
    requires=("snapshots",),
)
def _snp014(ctx: RuleContext) -> Iterator[RuleHit]:
    sinks = set(ctx.graph.sinks())
    for s in ctx.snapshots:
        if s.node_id in sinks and s.is_exact and not s.fingerprint:
            yield RuleHit(f"{s.name} has no fingerprint", node=ctx.node_name(s.node_id))


# ============================================================================ sources


@rule(
    "SRC001",
    "Mutable file source",
    "sources",
    S.MEDIUM,
    "A source reads files that can change.",
    "Re-reading returns current data; historical replay needs a capture.",
    "Capture the source or read an immutable table version.",
    requires=("sources",),
)
def _src001(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if s.reproducibility == SourceReproducibility.MUTABLE and s.files:
            yield RuleHit(f"{s.name}: {len(s.files)} file(s) at {s.location}", node=s.name)


@rule(
    "SRC002",
    "Source files changed since recording",
    "sources",
    S.HIGH,
    "Recorded file sizes or modification times differ from the files now.",
    "A re-read would not return the recorded data.",
    "Replay from a captured snapshot instead.",
    requires=("sources",),
    validation="sparkreplay replay RUN --dry-run shows the source as blocked",
)
def _src002(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if s.reproducibility == SourceReproducibility.CAPTURED or not s.files:
            continue
        status, details = verify_files_unchanged(s)
        if status in ("changed", "missing"):
            yield RuleHit(f"{s.name}: files {status}", node=s.name, evidence=details[:5])


@rule(
    "SRC003",
    "Source state unknown",
    "sources",
    S.MEDIUM,
    "The source has no file evidence, version or capture (in-memory or unknown relation).",
    "It cannot be reproduced unless captured.",
    "Capture it with snapshot=True.",
    requires=("sources",),
)
def _src003(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if s.reproducibility == SourceReproducibility.UNKNOWN:
            yield RuleHit(f"{s.name}: unknown source state", node=s.name)


@rule(
    "SRC004",
    "Source file listing truncated",
    "sources",
    S.LOW,
    "More input files than recording.max_source_files.",
    "Change detection covers only the listed files.",
    "Raise recording.max_source_files.",
    requires=("sources",),
)
def _src004(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if s.files_truncated:
            yield RuleHit(f"{s.name}: listing truncated at {len(s.files)} files", node=s.name)


@rule(
    "SRC005",
    "Credentials not stored",
    "sources",
    S.INFO,
    "Reader options looked like credentials and were not stored.",
    "A re-read needs them supplied again (source_options=).",
    "Supply credentials at replay time; never in manifests.",
    requires=("sources",),
)
def _src005(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if s.redacted_options:
            yield RuleHit(f"{s.name}: {', '.join(s.redacted_options)}", node=s.name)


@rule(
    "SRC006",
    "JDBC source",
    "sources",
    S.HIGH,
    "A JDBC table or query is read.",
    "Databases change; a re-read is not historical. Results may also depend on query timing.",
    "Capture the extract into a snapshot.",
    requires=("sources",),
)
def _src006(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if (s.format or "").lower() == "jdbc" and s.reproducibility != SourceReproducibility.CAPTURED:
            yield RuleHit(f"{s.name}: JDBC", node=s.name)


@rule(
    "SRC007",
    "Kafka offsets not pinned",
    "sources",
    S.HIGH,
    "A Kafka batch read without explicit starting and ending offsets.",
    "The records read cannot be identified again.",
    "Read with JSON startingOffsets/endingOffsets or capture the batch.",
    requires=("sources",),
)
def _src007(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if (
            (s.format or "").lower() == "kafka"
            and not s.version
            and s.reproducibility != SourceReproducibility.CAPTURED
        ):
            yield RuleHit(f"{s.name}: offsets not pinned", node=s.name)


@rule(
    "SRC008",
    "Kafka retention",
    "sources",
    S.MEDIUM,
    "Kafka offsets are pinned but topic retention can delete them.",
    "Replay works only while the records are retained.",
    "Capture the batch if it must stay replayable.",
    requires=("sources",),
)
def _src008(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if (s.format or "").lower() == "kafka" and s.version and s.reproducibility == SourceReproducibility.PARTIAL:
            yield RuleHit(f"{s.name}: depends on topic retention", node=s.name)


@rule(
    "SRC009",
    "Delta table without a pinned version",
    "sources",
    S.MEDIUM,
    "A Delta source was read without a recorded version.",
    "Re-reading returns the latest version.",
    "Read it through run.source(format='delta', path=...) to pin the version.",
    requires=("sources",),
)
def _src009(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if (
            (s.format or "").lower() == "delta"
            and not s.version
            and s.reproducibility != SourceReproducibility.CAPTURED
        ):
            yield RuleHit(f"{s.name}: Delta version not pinned", node=s.name)


@rule(
    "SRC010",
    "Pinned Delta version no longer available",
    "sources",
    S.HIGH,
    "The pinned Delta version is missing from the transaction log.",
    "VACUUM or log retention removed it: version replay is impossible.",
    "Keep log retention long enough or capture the data.",
    requires=("sources",),
)
def _src010(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        v = (s.version or {}).get("versionAsOf")
        path = (s.reader or {}).get("path")
        if (
            (s.format or "").lower() == "delta"
            and v is not None
            and path
            and delta_version_available(str(path), int(v)) is False
        ):
            yield RuleHit(f"{s.name}: version {v} missing", node=s.name)


@rule(
    "SRC011",
    "Iceberg snapshot not pinned",
    "sources",
    S.MEDIUM,
    "An Iceberg source was read without a snapshot id.",
    "Re-reading returns the current snapshot.",
    "Pass version={'snapshot-id': ...} to run.source.",
    requires=("sources",),
)
def _src011(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if (
            (s.format or "").lower() == "iceberg"
            and not s.version
            and s.reproducibility != SourceReproducibility.CAPTURED
        ):
            yield RuleHit(f"{s.name}: Iceberg snapshot not pinned", node=s.name)


@rule(
    "SRC012",
    "Catalog tables read by SQL",
    "sources",
    S.HIGH,
    "SQL reads catalog tables that were not recorded as views.",
    "Those tables are external, mutable inputs; the SQL step is not replayable.",
    "Register the tables as tracked views (views= or tracked.createOrReplaceTempView).",
    requires=("graph",),
)
def _src012(ctx: RuleContext) -> Iterator[RuleHit]:
    for n in ctx.nodes:
        if n.op == "sql" and n.params.get("external_tables"):
            yield RuleHit(f"{n.name}: {', '.join(n.params['external_tables'])}", node=n.name)


@rule(
    "SRC013",
    "Glob or directory input",
    "sources",
    S.LOW,
    "A source path uses wildcards or a directory.",
    "New files matching the pattern change the input silently.",
    "Capture the input or list explicit files.",
    requires=("sources",),
)
def _src013(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        path = str((s.reader or {}).get("path") or "")
        if any(ch in path for ch in "*?[{") and s.reproducibility != SourceReproducibility.CAPTURED:
            yield RuleHit(f"{s.name}: {path}", node=s.name)


@rule(
    "SRC014",
    "Hive/catalog table source",
    "sources",
    S.MEDIUM,
    "A source is read by table name without a version.",
    "Catalog tables can be overwritten; re-reads are current data.",
    "Use a versioned table format or capture the input.",
    requires=("sources",),
)
def _src014(ctx: RuleContext) -> Iterator[RuleHit]:
    for s in ctx.sources:
        if (s.reader or {}).get("table") and not s.version and s.reproducibility != SourceReproducibility.CAPTURED:
            yield RuleHit(f"{s.name}: table {(s.reader or {}).get('table')}", node=s.name)


# ============================================================================ transformations


@rule(
    "TRF001",
    "Column objects in recorded steps",
    "transformations",
    S.MEDIUM,
    "A step's arguments include pyspark Column objects.",
    "Columns have no lossless serialization: the step cannot be recomputed from its descriptor.",
    "Use expr('...') strings, string column names or a registered function.",
)
def _trf001(ctx: RuleContext) -> Iterator[RuleHit]:
    for n in ctx.nodes:
        if any("Column object" in r for r in n.replay.reasons):
            yield RuleHit(f"{n.name}: {n.display}", node=n.name)


@rule(
    "TRF002",
    "Unregistered function",
    "transformations",
    S.HIGH,
    "A function step uses a callable that is not registered.",
    "Replay cannot call it; the step and its descendants are unreplayable.",
    "Register it with @replay.register_function(name, version).",
)
def _trf002(ctx: RuleContext) -> Iterator[RuleHit]:
    for n in ctx.nodes:
        if n.op == "function" and not (n.params.get("function") or {}).get("registered"):
            yield RuleHit(f"{n.name}: {(n.params.get('function') or {}).get('qualname')}", node=n.name)


@rule(
    "TRF003",
    "Registered function missing now",
    "transformations",
    S.HIGH,
    "A recorded function is not registered in the current process.",
    "Replay of the step is blocked.",
    "Import the module that registers it before replaying.",
    requires=("graph", "registry"),
)
def _trf003(ctx: RuleContext) -> Iterator[RuleHit]:
    assert ctx.registry is not None
    for n in ctx.nodes:
        f = n.params.get("function") or {}
        if n.op == "function" and f.get("registered"):
            status, _ = ctx.registry.check(str(f["name"]), str(f["version"]), f.get("fingerprint"))
            if status in ("missing", "version_missing"):
                yield RuleHit(f"{n.name}: {f['name']} {f['version']} {status}", node=n.name)


@rule(
    "TRF004",
    "Function source changed",
    "transformations",
    S.HIGH,
    "A registered function's source differs from the recorded fingerprint.",
    "Strict replay refuses; compatible replay runs the new code and reports it.",
    "Bump the function version when code changes; replay the old version for history.",
    requires=("graph", "registry"),
)
def _trf004(ctx: RuleContext) -> Iterator[RuleHit]:
    assert ctx.registry is not None
    for n in ctx.nodes:
        f = n.params.get("function") or {}
        if n.op == "function" and f.get("registered"):
            status, _ = ctx.registry.check(str(f["name"]), str(f["version"]), f.get("fingerprint"))
            if status == "fingerprint_changed":
                yield RuleHit(f"{n.name}: {f['name']} {f['version']} changed", node=n.name)


@rule(
    "TRF005",
    "Function source not fingerprinted",
    "transformations",
    S.LOW,
    "The function's source code was unavailable at recording time (REPL, compiled code).",
    "Code changes cannot be detected; strict replay refuses.",
    "Define registered functions in importable modules.",
)
def _trf005(ctx: RuleContext) -> Iterator[RuleHit]:
    for n in ctx.nodes:
        f = n.params.get("function") or {}
        if n.op == "function" and f.get("registered") and not f.get("fingerprint"):
            yield RuleHit(f"{n.name}: {f.get('name')} has no source fingerprint", node=n.name)


@rule(
    "TRF006",
    "UDF not registered now",
    "transformations",
    S.HIGH,
    "An expression calls a recorded UDF that is not registered in this process.",
    "Replay of the step fails at analysis time.",
    "Register the UDF with replay.register_udf before replaying.",
    requires=("graph", "registry"),
)
def _trf006(ctx: RuleContext) -> Iterator[RuleHit]:
    assert ctx.registry is not None
    for n in ctx.nodes:
        for ref in n.labels.get("udfs", []):
            status, _ = ctx.registry.check(ref["name"], ref["version"], ref.get("fingerprint"))
            if status in ("missing", "version_missing"):
                yield RuleHit(f"{n.name}: UDF {ref['name']} {status}", node=n.name)


@rule(
    "TRF007",
    "Cross join",
    "transformations",
    S.LOW,
    "A cross join (Cartesian product) was recorded.",
    "Replay cost grows with the product of input sizes.",
    "Confirm it is intended; filter inputs first.",
)
def _trf007(ctx: RuleContext) -> Iterator[RuleHit]:
    for n in ctx.nodes:
        if n.op == "crossJoin" or (n.op == "join" and "'cross'" in (n.display or "")):
            yield RuleHit(f"{n.name}: cross join", node=n.name)


@rule(
    "TRF008",
    "Unreplayable step without snapshot",
    "transformations",
    S.HIGH,
    "A step cannot be recomputed and has no exact snapshot.",
    "Every target downstream of it is unreplayable.",
    "Make the step replayable or snapshot it.",
)
def _trf008(ctx: RuleContext) -> Iterator[RuleHit]:
    for n in ctx.nodes:
        if n.kind != NodeKind.SOURCE and not n.replay.replayable and ctx.graph.exact_snapshot(n.node_id) is None:
            yield RuleHit(f"{n.name}: {'; '.join(n.replay.reasons)[:200]}", node=n.name)


@rule(
    "TRF009",
    "Native Spark checkpoint",
    "transformations",
    S.INFO,
    "DataFrame.checkpoint()/localCheckpoint() was used.",
    "Spark checkpoints are not durable replay artifacts; the step replays as identity.",
    "Use run.checkpoint(df, name) for a durable replay boundary.",
)
def _trf009(ctx: RuleContext) -> Iterator[RuleHit]:
    for n in ctx.nodes:
        if n.op in ("checkpoint", "localCheckpoint"):
            yield RuleHit(f"{n.name}: {n.op}", node=n.name)


@rule(
    "TRF010",
    "Deep graph without checkpoints",
    "transformations",
    S.LOW,
    "More than 50 steps lie between sources and an output without any exact snapshot.",
    "Selective replay and recovery must recompute long chains.",
    "Add run.checkpoint at stage boundaries.",
)
def _trf010(ctx: RuleContext) -> Iterator[RuleHit]:
    for nid in ctx.graph.sinks():
        chain = ctx.graph.closure([nid])
        if len(chain) > 50 and not any(ctx.graph.exact_snapshot(x) for x in chain):
            yield RuleHit(
                f"{ctx.graph.nodes[nid].name}: {len(chain)} steps without a checkpoint", node=ctx.graph.nodes[nid].name
            )


# ============================================================================ side effects


@rule(
    "SFX001",
    "External writes recorded",
    "side_effects",
    S.INFO,
    "The run wrote outside the replay repository.",
    "Replays never repeat these writes; use replay_writes='isolated' to capture the outputs instead.",
    "None needed; document the destinations.",
    requires=("actions",),
)
def _sfx001(ctx: RuleContext) -> Iterator[RuleHit]:
    for a in ctx.actions:
        if a.side_effect == SideEffect.EXTERNAL_WRITE:
            yield RuleHit(
                f"{a.op} -> {a.destination} ({a.write_mode or 'default mode'})", node=ctx.node_name(a.node_id)
            )


@rule(
    "SFX002",
    "Catalog writes recorded",
    "side_effects",
    S.MEDIUM,
    "The run created or modified catalog tables (saveAsTable, insertInto, DDL/DML).",
    "Never replayed; downstream readers of those tables are external dependencies.",
    "Keep catalog writes at the end of the pipeline.",
    requires=("actions",),
)
def _sfx002(ctx: RuleContext) -> Iterator[RuleHit]:
    for a in ctx.actions:
        if a.side_effect == SideEffect.CATALOG_WRITE:
            yield RuleHit(f"{a.op} -> {a.destination}", node=ctx.node_name(a.node_id))


@rule(
    "SFX003",
    "Executor-side user code",
    "side_effects",
    S.MEDIUM,
    "foreach/foreachPartition ran user code on executors.",
    "Effects are outside Spark's lineage and are not replayed.",
    "Make the effect idempotent; record its inputs with a snapshot.",
    requires=("actions",),
)
def _sfx003(ctx: RuleContext) -> Iterator[RuleHit]:
    for a in ctx.actions:
        if a.side_effect == SideEffect.USER_CODE:
            yield RuleHit(f"{a.op} on {ctx.node_name(a.node_id)}", node=ctx.node_name(a.node_id))


@rule(
    "SFX004",
    "Overwrite write",
    "side_effects",
    S.LOW,
    "A write used mode overwrite.",
    "The previous contents of the destination are gone; reruns are not comparable with earlier outputs unless captured.",
    "Snapshot the output before writing it.",
    requires=("actions",),
)
def _sfx004(ctx: RuleContext) -> Iterator[RuleHit]:
    for a in ctx.actions:
        if (a.write_mode or "").lower() == "overwrite":
            yield RuleHit(f"{a.op} -> {a.destination}", node=ctx.node_name(a.node_id))


@rule(
    "SFX005",
    "Write without output snapshot",
    "side_effects",
    S.LOW,
    "A written DataFrame has no snapshot in the run.",
    "The written data cannot be compared with a replay.",
    "Snapshot it before writing (run.snapshot).",
    requires=("actions", "snapshots"),
)
def _sfx005(ctx: RuleContext) -> Iterator[RuleHit]:
    for a in ctx.actions:
        if a.side_effect in (SideEffect.EXTERNAL_WRITE, SideEffect.CATALOG_WRITE) and not ctx.graph.exact_snapshot(
            a.node_id
        ):
            yield RuleHit(f"{a.op} output of {ctx.node_name(a.node_id)} not captured", node=ctx.node_name(a.node_id))


@rule(
    "SFX006",
    "Write into a source location",
    "side_effects",
    S.HIGH,
    "A write destination is also a recorded source location.",
    "The run modified its own input: re-reads and reruns see different data.",
    "Write to a new location or version.",
    requires=("actions", "sources"),
)
def _sfx006(ctx: RuleContext) -> Iterator[RuleHit]:
    locs = {str((s.reader or {}).get("path") or s.location or "").rstrip("/") for s in ctx.sources}
    locs.discard("")
    for a in ctx.actions:
        if a.destination and a.destination.rstrip("/") in locs:
            yield RuleHit(f"{a.op} writes to source location {a.destination}", node=ctx.node_name(a.node_id))


@rule(
    "SFX007",
    "Modifying SQL",
    "side_effects",
    S.MEDIUM,
    "A recorded SQL statement is not read-only.",
    "Never replayed; it changed catalog state during the recording.",
    "Separate DDL/DML from replayable query steps.",
)
def _sfx007(ctx: RuleContext) -> Iterator[RuleHit]:
    for n in ctx.nodes:
        if n.op == "sql" and (n.params.get("classification") or {}).get("category") not in ("read_only", None):
            yield RuleHit(f"{n.name}: {(n.params.get('classification') or {}).get('statement')}", node=n.name)


@rule(
    "SFX008",
    "Replay wrote externally",
    "side_effects",
    S.CRITICAL,
    "A replay run recorded writes outside the repository.",
    "Replays must be isolated; this indicates user code writing directly.",
    "Remove writes from overrides and continuation callbacks.",
    requires=("actions",),
)
def _sfx008(ctx: RuleContext) -> Iterator[RuleHit]:
    if ctx.run.kind.value in ("replay", "recovery", "branch"):
        for a in ctx.actions:
            if a.side_effect in (SideEffect.EXTERNAL_WRITE, SideEffect.CATALOG_WRITE):
                yield RuleHit(f"{a.op} -> {a.destination}", node=ctx.node_name(a.node_id))


# ============================================================================ determinism (from the analyzer)

_DET_RULES = [
    ("DET001", "DET-RAND-UNSEEDED", "Unseeded rand()", S.HIGH),
    ("DET002", "DET-RANDN-UNSEEDED", "Unseeded randn()", S.HIGH),
    ("DET003", "DET-RAND-SEEDED", "Seeded random numbers", S.INFO),
    ("DET004", "DET-UUID", "uuid() values", S.HIGH),
    ("DET005", "DET-SHUFFLE", "Random array shuffle", S.HIGH),
    ("DET006", "DET-CURRENT-TIME", "Current time in expressions", S.HIGH),
    ("DET007", "DET-CURRENT-DATE", "Current date in expressions", S.HIGH),
    ("DET008", "DET-UNIX-NOW", "unix_timestamp() without arguments", S.HIGH),
    ("DET009", "DET-MONO-ID", "Partition-dependent ids", S.MEDIUM),
    ("DET010", "DET-PARTITION-ID", "spark_partition_id() in results", S.MEDIUM),
    ("DET011", "DET-INPUT-FILE", "Input file metadata in results", S.LOW),
    ("DET012", "DET-FIRST-LAST", "Order-sensitive first/last", S.MEDIUM),
    ("DET013", "DET-COLLECT-ORDER", "Order of collected arrays", S.LOW),
    ("DET014", "DET-WINDOW-ORDER", "Window ranking ties", S.MEDIUM),
    ("DET015", "DET-FLOAT-REDUCTION", "Floating-point aggregation order", S.LOW),
    ("DET016", "DET-SAMPLE-UNSEEDED", "Unseeded sample()", S.HIGH),
    ("DET017", "DET-SAMPLE-SEEDED", "Seeded sample()", S.INFO),
    ("DET018", "DET-LIMIT-UNORDERED", "limit without ordering", S.HIGH),
    ("DET019", "DET-LIMIT-ORDERED", "limit after a possibly non-unique sort", S.LOW),
    ("DET020", "DET-DEDUP-SUBSET", "dropDuplicates over a column subset", S.MEDIUM),
    ("DET021", "DET-ROUND-ROBIN", "Round-robin repartition before partition-dependent steps", S.MEDIUM),
    ("DET022", "DET-UNREGISTERED-FUNCTION", "Function of unknown determinism", S.MEDIUM),
    ("DET023", "DET-FUNCTION-NONDET", "Nondeterministic registered function", S.HIGH),
    ("DET024", "DET-FUNCTION-UNDECLARED", "Function determinism undeclared", S.LOW),
    ("DET025", "DET-UDF-NONDET", "Nondeterministic UDF", S.HIGH),
    ("DET026", "DET-MUTABLE-INPUT", "Mutable input", S.MEDIUM),
    ("DET027", "DET-SPECULATION", "Speculative execution enabled", S.MEDIUM),
    ("DET028", "DET-TASK-RETRIES", "Task retries observed", S.LOW),
    ("DET029", "DET-TIMEZONE", "Time-zone dependent functions", S.INFO),
    ("DET030", "DET-RECORDED-PARAMETER", "Recorded time or seed substitution", S.INFO),
]


def _det_rule(det_id: str) -> Callable[[RuleContext], Iterator[RuleHit]]:
    def check(ctx: RuleContext) -> Iterator[RuleHit]:
        for f in ctx.determinism.findings:
            if f.id == det_id:
                conf = "high" if f.classification in ("detected", "controlled") else "medium"
                yield RuleHit(
                    f"{f.step}: {f.explanation}",
                    node=f.step if f.step != "<run>" else None,
                    evidence=[
                        f.evidence,
                        f"classification: {f.classification}",
                        f"affects: {', '.join(f.affects_outputs) or 'no captured output'}",
                    ],
                    confidence=conf,
                )

    return check


for _rid, _det, _name, _sev in _DET_RULES:
    R.add(
        Rule(
            _rid,
            _name,
            "determinism",
            _sev,
            f"Determinism analyzer finding {_det}.",
            "Repeated executions can produce different results for the affected outputs; strict equality validation may fail.",
            "See the finding's remediation in `sparkreplay determinism analyze RUN`.",
            _det_rule(_det),
            requires=("graph",),
            validation="replay twice and validate (replay.assess_determinism)",
            confidence="medium",
        )
    )

# ============================================================================ environment drift

_ENV_RULES = [
    ("ENV001", "spark.version", "Spark minor version differs", S.HIGH, lambda d: d.severity == S.HIGH),
    ("ENV002", "spark.version", "Spark maintenance release differs", S.LOW, lambda d: d.severity == S.LOW),
    ("ENV003", "pyspark.version", "PySpark version differs", S.MEDIUM, None),
    ("ENV004", "python.version", "Python minor version differs", S.MEDIUM, None),
    ("ENV005", "java.version", "Java major version differs", S.MEDIUM, None),
    ("ENV006", "scala.version", "Scala binary version differs", S.MEDIUM, None),
    ("ENV007", "os.system", "Operating system differs", S.LOW, None),
    ("ENV008", "cpu.architecture", "CPU architecture differs", S.LOW, None),
    ("ENV009", "locale", "Locale differs", S.LOW, None),
    ("ENV010", "git.commit", "Application source version differs", S.MEDIUM, None),
    ("ENV011", "container.image", "Container image differs", S.MEDIUM, None),
]


def _env_rule(key: str, pred: Callable[[Any], bool] | None) -> Callable[[RuleContext], Iterator[RuleHit]]:
    def check(ctx: RuleContext) -> Iterator[RuleHit]:
        other, label = ctx.comparison_environment
        assert ctx.environment is not None and other is not None
        for d in compare_environments(ctx.environment, other).differences:
            if d.key == key and (pred is None or pred(d)):
                yield RuleHit(f"{key}: recorded {d.before}, {label} {d.after}", evidence=[d.impact])

    return check


for _rid, _key, _name, _sev, _pred in _ENV_RULES:
    R.add(
        Rule(
            _rid,
            _name,
            "environment",
            _sev,
            f"Compares {_key} of the recording with the current (or baseline) environment.",
            "Behavior can differ between the environments; matching versions alone do not guarantee identical results.",
            "Reproduce in the recorded environment (sparkreplay environment export) or validate the difference.",
            _env_rule(_key, _pred),
            requires=("environment", "current_environment"),
        )
    )


def _pkg_rule(pkg: str) -> Callable[[RuleContext], Iterator[RuleHit]]:
    def check(ctx: RuleContext) -> Iterator[RuleHit]:
        other, label = ctx.comparison_environment
        assert ctx.environment is not None and other is not None
        a, b = ctx.environment.packages.get(pkg), other.packages.get(pkg)
        if ctx.environment.packages and other.packages and a != b:
            yield RuleHit(f"{pkg}: recorded {a}, {label} {b}")

    return check


for _i, _pkg in enumerate([p for p in KEY_PACKAGES if p not in ("wisen-sparkreplay", "pyspark")], start=12):
    R.add(
        Rule(
            f"ENV{_i:03d}",
            f"{_pkg} version differs",
            "environment",
            S.MEDIUM if _pkg in ("pyarrow", "pandas", "delta-spark") else S.LOW,
            f"Compares the installed {_pkg} version.",
            f"{_pkg} affects Arrow conversion, pandas UDFs or table-format behavior.",
            f"Pin {_pkg} to the recorded version for strict reproduction.",
            _pkg_rule(_pkg),
            requires=("environment", "current_environment"),
        )
    )


@rule(
    "ENV020",
    "Other package drift",
    "environment",
    S.INFO,
    "Python packages other than the key ones differ.",
    "Usually irrelevant; relevant when UDFs import them.",
    "Export requirements.txt from the recorded environment.",
    requires=("environment", "current_environment"),
)
def _env020(ctx: RuleContext) -> Iterator[RuleHit]:
    other, _ = ctx.comparison_environment
    assert ctx.environment is not None and other is not None
    if ctx.environment.packages and other.packages:
        diff = sorted(
            k
            for k in set(ctx.environment.packages) | set(other.packages)
            if k not in KEY_PACKAGES and ctx.environment.packages.get(k) != other.packages.get(k)
        )
        if diff:
            yield RuleHit(f"{len(diff)} other package(s) differ", evidence=diff[:20])


@rule(
    "ENV021",
    "JVM dependencies differ",
    "environment",
    S.MEDIUM,
    "spark.jars / spark.jars.packages differ.",
    "Data source connectors and JVM UDFs may behave differently.",
    "Use the recorded coordinates.",
    requires=("environment", "current_environment"),
)
def _env021(ctx: RuleContext) -> Iterator[RuleHit]:
    other, _ = ctx.comparison_environment
    assert ctx.environment is not None and other is not None
    a = {d for d in ctx.environment.jvm_dependencies if not d.startswith("pyspark/jars/")}
    b = {d for d in other.jvm_dependencies if not d.startswith("pyspark/jars/")}
    if a != b:
        yield RuleHit("JVM dependencies differ", evidence=sorted(a ^ b)[:20])


@rule(
    "ENV022",
    "Missing environment facts",
    "environment",
    S.INFO,
    "Important environment values were not observed (Java version, git commit...).",
    "Drift in those values cannot be detected.",
    "Set JAVA_HOME, run from a git checkout, or pass environment= to record().",
    requires=("environment",),
)
def _env022(ctx: RuleContext) -> Iterator[RuleHit]:
    assert ctx.environment is not None
    missing = [k for k in ("java.version", "spark.version", "git.commit") if ctx.environment.get(k) is None]
    if missing:
        yield RuleHit("not observed: " + ", ".join(missing))


# ============================================================================ configuration drift (one rule per setting)


def _cfg_rule(key: str) -> Callable[[RuleContext], Iterator[RuleHit]]:
    def check(ctx: RuleContext) -> Iterator[RuleHit]:
        other, label = ctx.comparison_environment
        assert ctx.environment is not None and other is not None
        a = ctx.environment.sql_conf.get(key, ctx.environment.spark_conf.get(key))
        b = other.sql_conf.get(key, other.spark_conf.get(key))
        if a != b and not (a is None and b is None):
            yield RuleHit(f"{key}: recorded {a!r}, {label} {b!r}")

    return check


for _i, (_key, (_impact, _semantic, _sev)) in enumerate(SQL_CONF_CATALOG.items(), start=1):
    R.add(
        Rule(
            f"CFG{_i:03d}",
            f"{_key} differs",
            "configuration",
            _sev,
            f"Compares {_key} between the recording and the current (or baseline) session.",
            _impact[0].upper() + _impact[1:] + ("." if not _impact.endswith(".") else ""),
            "Replays apply recorded result-affecting settings to their isolated session; set it explicitly for other comparisons."
            if _semantic
            else "Usually performance only; set it to the recorded value to compare plans.",
            _cfg_rule(_key),
            requires=("environment", "current_environment"),
        )
    )


@rule(
    "CFG100",
    "Speculation with user code",
    "configuration",
    S.MEDIUM,
    "spark.speculation is on and the run has executor-side user code or UDFs.",
    "Side effects in user code can run twice.",
    "Make user code idempotent or disable speculation.",
    requires=("environment",),
)
def _cfg100(ctx: RuleContext) -> Iterator[RuleHit]:
    assert ctx.environment is not None
    if str(ctx.environment.spark_conf.get("spark.speculation", "false")).lower() == "true":
        if any(a.side_effect == SideEffect.USER_CODE for a in ctx.actions) or any(
            n.labels.get("udfs") for n in ctx.nodes
        ):
            yield RuleHit("speculation enabled with user code")


@rule(
    "CFG101",
    "Redacted configuration",
    "configuration",
    S.INFO,
    "Configuration values were redacted as credentials.",
    "They are not stored; a replay environment must provide them.",
    "None (by design).",
    requires=("environment",),
)
def _cfg101(ctx: RuleContext) -> Iterator[RuleHit]:
    assert ctx.environment is not None
    if ctx.environment.redacted_keys:
        yield RuleHit(
            f"{len(ctx.environment.redacted_keys)} value(s) redacted", evidence=ctx.environment.redacted_keys[:10]
        )


# ============================================================================ schema


@rule(
    "SCH001",
    "Schema changed versus baseline",
    "schema",
    S.HIGH,
    "A step's schema differs from the same step in the baseline run.",
    "Validation fails at that step and everything downstream.",
    "Review the code change; update the baseline if intended.",
    requires=("graph", "baseline"),
)
def _sch001(ctx: RuleContext) -> Iterator[RuleHit]:
    bg = ctx.baseline_graph
    assert bg is not None
    for n in ctx.nodes:
        b = bg.nodes.get(bg.by_name.get(n.name, ""))
        if b and b.schema_fingerprint and n.schema_fingerprint and b.schema_fingerprint != n.schema_fingerprint:
            yield RuleHit(f"{n.name}: schema differs from baseline", node=n.name)


@rule(
    "SCH002",
    "Step removed versus baseline",
    "schema",
    S.MEDIUM,
    "A named step of the baseline does not exist in this run.",
    "Selective replay boundaries and comparisons by name lose that step.",
    "Keep step names stable.",
    requires=("graph", "baseline"),
)
def _sch002(ctx: RuleContext) -> Iterator[RuleHit]:
    bg = ctx.baseline_graph
    assert bg is not None
    for name in sorted(set(bg.by_name) - set(ctx.graph.by_name)):
        if bg.nodes[bg.by_name[name]].explicit_name:
            yield RuleHit(f"{name} missing", node=name)


@rule(
    "SCH003",
    "Plan changed versus baseline",
    "schema",
    S.LOW,
    "A step's analyzed plan differs from the baseline.",
    "Same code can produce different plans after config or version changes; results usually match.",
    "Compare outputs with validation.",
    requires=("graph", "baseline"),
)
def _sch003(ctx: RuleContext) -> Iterator[RuleHit]:
    bg = ctx.baseline_graph
    assert bg is not None
    for n in ctx.nodes:
        b = bg.nodes.get(bg.by_name.get(n.name, ""))
        if b and b.plan_fingerprint and n.plan_fingerprint and b.plan_fingerprint != n.plan_fingerprint:
            yield RuleHit(f"{n.name}: plan differs", node=n.name)


@rule(
    "SCH004",
    "Source schema changed versus baseline",
    "schema",
    S.HIGH,
    "An input's schema differs from the baseline run's input.",
    "Upstream data changed shape; downstream results are not comparable.",
    "Investigate the upstream producer.",
    requires=("graph", "baseline"),
)
def _sch004(ctx: RuleContext) -> Iterator[RuleHit]:
    bg = ctx.baseline_graph
    assert bg is not None
    for n in ctx.nodes:
        if n.kind != NodeKind.SOURCE:
            continue
        b = bg.nodes.get(bg.by_name.get(n.name, ""))
        if b and b.schema_fingerprint and n.schema_fingerprint and b.schema_fingerprint != n.schema_fingerprint:
            yield RuleHit(f"input {n.name} changed schema", node=n.name)


# ============================================================================ streaming


@rule(
    "STR001",
    "Streaming batches not captured",
    "streaming",
    S.MEDIUM,
    "Streaming progress was recorded without captured batch inputs.",
    "Historical micro-batches cannot be replayed (sources may have expired).",
    "Use replay.streaming.recorder(capture_inputs=True).",
    requires=("graph",),
)
def _str001(ctx: RuleContext) -> Iterator[RuleHit]:
    batches = ctx.repo.store.list_stream_batches(run_id=ctx.run_id)
    if batches and not any(b.get("snapshot_id") for b in batches):
        yield RuleHit(f"{len(batches)} batch(es) without captured input")


@rule(
    "STR002",
    "Stateful streaming operators",
    "streaming",
    S.HIGH,
    "The streaming query used stateful operators (aggregation, deduplication, joins, mapGroupsWithState).",
    "Batch replay of captured inputs does not restore historical state: results differ from the historical micro-batch.",
    "Validate stateless steps only, or replay from the first batch.",
    requires=("graph",),
)
def _str002(ctx: RuleContext) -> Iterator[RuleHit]:
    for b in ctx.repo.store.list_stream_batches(run_id=ctx.run_id):
        if (b["data"].get("progress") or {}).get("stateOperators"):
            yield RuleHit(f"batch {b['batch_id']} of {b['query_name']} has state operators")
            return


@rule(
    "STR003",
    "Watermark progression",
    "streaming",
    S.INFO,
    "A watermark advanced during the recorded batches.",
    "Late-data handling depends on watermark history, which batch replay does not reproduce.",
    "Compare per-batch outputs, not cumulative state.",
    requires=("graph",),
)
def _str003(ctx: RuleContext) -> Iterator[RuleHit]:
    marks = {
        (b["data"].get("progress") or {}).get("eventTime", {}).get("watermark")
        for b in ctx.repo.store.list_stream_batches(run_id=ctx.run_id)
    }
    marks.discard(None)
    if len(marks) > 1:
        yield RuleHit(f"{len(marks)} distinct watermarks")


@rule(
    "STR004",
    "Streaming exceptions",
    "streaming",
    S.HIGH,
    "A recorded streaming query terminated with an exception.",
    "Batches after the failure were not processed.",
    "Inspect the exception; replay the last captured batch in isolation.",
    requires=("events",),
)
def _str004(ctx: RuleContext) -> Iterator[RuleHit]:
    for e in ctx.events:
        if e.kind == "streaming.terminated" and e.data.get("exception"):
            yield RuleHit(str(e.data["exception"])[:300])


# ============================================================================ storage & integrity


@rule(
    "STO001",
    "Repository over storage budget",
    "storage",
    S.MEDIUM,
    "Snapshot storage exceeds snapshots.max_total_size_gb.",
    "New snapshots will be skipped.",
    "Run garbage collection or raise the budget.",
)
def _sto001(ctx: RuleContext) -> Iterator[RuleHit]:
    used = ctx.repo.store.total_snapshot_bytes()
    limit = ctx.policy.snapshots.max_total_size_gb * 1024**3
    if used > limit:
        yield RuleHit(f"{used} bytes used of {int(limit)}")


@rule(
    "STO002",
    "Run unprotected and old",
    "storage",
    S.INFO,
    "The run is older than the retention period and neither tagged nor committed.",
    "Garbage collection may delete its snapshots.",
    "Tag or commit the run to keep it.",
)
def _sto002(ctx: RuleContext) -> Iterator[RuleHit]:
    days = ctx.policy.retention.days
    if not days:
        return
    if parse_iso(ctx.run.created_at) < utcnow() - timedelta(days=days):
        protected = ctx.repo.store.list_refs(target_id=ctx.run_id) or ctx.repo.store.list_commits(run_id=ctx.run_id)
        if not protected:
            yield RuleHit(f"older than {days} days and unprotected")


@rule(
    "INT001",
    "Snapshot integrity failure",
    "integrity",
    S.CRITICAL,
    "Snapshot files no longer match their manifest (missing, resized or modified).",
    "The snapshot cannot be trusted for replay or validation.",
    "Restore the files or re-record; never edit snapshot directories.",
    requires=("snapshots", "integrity"),
)
def _int001(ctx: RuleContext) -> Iterator[RuleHit]:
    from ..snapshots.engine import SnapshotEngine

    eng = SnapshotEngine(ctx.repo, ctx.policy)
    for s in ctx.snapshots:
        if s.kind in (SnapshotKind.FULL, SnapshotKind.SAMPLE) and s.status == SnapshotStatus.COMPLETE:
            rep = eng.verify(s)
            if not rep.ok:
                yield RuleHit(f"{s.name}: {'; '.join(rep.problems[:3])}", node=ctx.node_name(s.node_id))


@rule(
    "INT002",
    "Manifest object corrupt",
    "integrity",
    S.CRITICAL,
    "The run manifest does not match its content hash.",
    "The run's recorded history cannot be trusted.",
    "Restore the object store from backup.",
    requires=("graph",),
)
def _int002(ctx: RuleContext) -> Iterator[RuleHit]:
    if ctx.run.manifest_hash and not ctx.repo.objects.verify(ctx.run.manifest_hash):
        yield RuleHit("manifest hash mismatch or object missing")


def default_registry() -> RuleRegistry:
    from ..plugins import load_rule_plugins

    load_rule_plugins(R)
    return R
