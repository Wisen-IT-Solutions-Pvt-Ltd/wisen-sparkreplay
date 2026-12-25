"""Retention, garbage collection and storage reporting.

Garbage collection is reference-aware and two-phase:

1. ``plan()`` lists candidate runs and snapshots and every protection that applies (tags,
   commits, branches, recent runs, active runs, shared data references) and saves the plan.
   Nothing is deleted.
2. ``apply(plan, approved=True)`` takes the repository lock, re-evaluates every protection
   against the current state (anything protected since the plan was made is skipped), and only
   then deletes snapshot data files inside the repository.

It never touches anything outside the repository (external sources, written outputs,
streaming checkpoints). Run metadata is kept (status ``archived``, snapshots ``expired``) so
history stays explainable; ``purge_metadata=True`` removes it too.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from rich.console import Console
from rich.table import Table

from .exceptions import ApprovalRequiredError, NotFoundError
from .ids import new_short_id
from .models import RunStatus, SnapshotKind, SnapshotStatus
from .utils.timeutil import now_iso, parse_iso, utcnow

if TYPE_CHECKING:
    from .config import ReplayPolicy
    from .repository import Repository


@dataclass
class GCPlan:
    plan_id: str
    created_at: str
    criteria: dict[str, Any]
    runs: list[dict[str, Any]] = field(default_factory=list)
    snapshots: list[dict[str, Any]] = field(default_factory=list)
    protected: list[dict[str, Any]] = field(default_factory=list)
    orphans: list[dict[str, Any]] = field(default_factory=list)
    reclaimable_bytes: int = 0
    status: str = "planned"

    def as_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan_id,
            "created_at": self.created_at,
            "status": self.status,
            "criteria": self.criteria,
            "runs": self.runs,
            "snapshots": self.snapshots,
            "protected": self.protected,
            "orphans": self.orphans,
            "reclaimable_bytes": self.reclaimable_bytes,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> GCPlan:
        return cls(
            d["plan_id"],
            d["created_at"],
            d["criteria"],
            d["runs"],
            d["snapshots"],
            d["protected"],
            d["orphans"],
            d["reclaimable_bytes"],
            d.get("status", "planned"),
        )

    def preview(self, console: Console | None = None) -> None:
        c = console or Console()
        c.print(
            f"[bold]Garbage-collection plan {self.plan_id}[/] (dry run, nothing deleted): {len(self.runs)} run(s), {len(self.snapshots)} snapshot(s), {len(self.orphans)} orphan(s), ~{self.reclaimable_bytes} bytes"
        )
        if self.runs:
            t = Table("run", "pipeline", "created", "snapshots")
            for r in self.runs[:50]:
                t.add_row(r["run_id"], r["pipeline"], r["created_at"], str(r["snapshots"]))
            c.print(t)
        for p in self.protected[:30]:
            c.print(f"  kept {p['run_id']}: {', '.join(p['reasons'])}")
        for o in self.orphans[:30]:
            c.print(f"  orphan {o['path']} ({o['reason']})")
        c.print(f"apply with: sparkreplay gc apply {self.plan_id} --approve")


class GarbageCollector:
    def __init__(self, repo: Repository, policy: ReplayPolicy) -> None:
        self.repo = repo
        self.policy = policy

    def _protections(
        self, *, preserve_tags: bool, preserve_commits: bool, preserve_branches: bool
    ) -> dict[str, list[str]]:
        store = self.repo.store
        prot: dict[str, list[str]] = {}

        def add(rid: str, why: str) -> None:
            prot.setdefault(rid, []).append(why)

        if preserve_tags:
            for t in store.list_refs("tag"):
                rid = store.get_commit(t.target_id).run_id if t.target_kind == "commit" else t.target_id
                add(rid, f"tag {t.name}")
        if preserve_commits:
            for rid in store.committed_run_ids():
                add(rid, "committed")
        if preserve_branches:
            for b in store.list_refs("branch"):
                add(b.target_id, f"base of branch {b.name}")
                if b.meta.get("head_run"):
                    add(str(b.meta["head_run"]), f"head of branch {b.name}")
        for r in store.list_runs(status=[s.value for s in RunStatus if s.active], limit=None):
            add(r.run_id, f"active ({r.status.value})")
        return prot

    def plan(
        self,
        *,
        older_than_days: float | None = None,
        pipeline: str | None = None,
        preserve_tags: bool | None = None,
        preserve_commits: bool | None = None,
        preserve_branches: bool | None = None,
        keep_last: int | None = None,
        include_orphans: bool = True,
        max_bytes: int | None = None,
    ) -> GCPlan:
        ret = self.policy.retention
        days = older_than_days if older_than_days is not None else ret.days
        criteria: dict[str, Any] = {
            "older_than_days": days,
            "pipeline": pipeline,
            "preserve_tags": ret.preserve_tagged_runs if preserve_tags is None else preserve_tags,
            "preserve_commits": ret.preserve_committed_runs if preserve_commits is None else preserve_commits,
            "preserve_branches": ret.preserve_branches if preserve_branches is None else preserve_branches,
            "keep_last": ret.keep_last if keep_last is None else keep_last,
            "max_bytes": max_bytes,
        }
        plan = GCPlan(new_short_id("gc", 5), now_iso(), criteria)
        store = self.repo.store
        prot = self._protections(
            preserve_tags=criteria["preserve_tags"],
            preserve_commits=criteria["preserve_commits"],
            preserve_branches=criteria["preserve_branches"],
        )
        runs = store.list_runs(pipeline=pipeline, limit=None, order="desc")
        recent: set[str] = set()
        if criteria["keep_last"]:
            per: dict[str, int] = {}
            for r in runs:
                per[r.pipeline] = per.get(r.pipeline, 0) + 1
                if per[r.pipeline] <= criteria["keep_last"]:
                    recent.add(r.run_id)
        cutoff = utcnow() - timedelta(days=float(days)) if days is not None else None
        candidates = []
        for r in runs:
            if r.status == RunStatus.ARCHIVED and not store.list_snapshots(
                r.run_id, status=["complete", "pending", "failed"]
            ):
                continue
            if cutoff is not None and parse_iso(r.created_at) >= cutoff:
                continue
            if cutoff is None and max_bytes is None:
                continue
            reasons = list(prot.get(r.run_id, []))
            if r.run_id in recent:
                reasons.append(f"among the last {criteria['keep_last']} runs of {r.pipeline}")
            if reasons:
                plan.protected.append({"run_id": r.run_id, "reasons": reasons})
                continue
            candidates.append(r)
        candidate_ids = {r.run_id for r in candidates}
        for r in sorted(candidates, key=lambda x: x.created_at):
            snaps = store.list_snapshots(r.run_id)
            run_bytes = 0
            for s in snaps:
                if s.status not in (SnapshotStatus.COMPLETE, SnapshotStatus.PENDING, SnapshotStatus.FAILED):
                    continue
                owner = s.data_ref in (None, s.snapshot_id)
                refs = [
                    x
                    for x in (store.data_references(s.snapshot_id) if owner else [])
                    if store.get_snapshot(x).run_id not in candidate_ids
                ]
                deletable_data = owner and not refs and bool(s.location)
                plan.snapshots.append(
                    {
                        "snapshot_id": s.snapshot_id,
                        "run_id": r.run_id,
                        "name": s.name,
                        "bytes": s.bytes or 0,
                        "delete_data": deletable_data,
                        "shared_with": refs,
                    }
                )
                if deletable_data:
                    run_bytes += s.bytes or 0
            plan.runs.append(
                {
                    "run_id": r.run_id,
                    "pipeline": r.pipeline,
                    "created_at": r.created_at,
                    "snapshots": len(snaps),
                    "bytes": run_bytes,
                }
            )
            plan.reclaimable_bytes += run_bytes
            if max_bytes is not None and store.total_snapshot_bytes() - plan.reclaimable_bytes <= max_bytes:
                break
        if include_orphans:
            plan.orphans = self.find_orphans()
            plan.reclaimable_bytes += sum(o.get("bytes", 0) for o in plan.orphans)
        store.save_gc_plan(plan.plan_id, plan.as_dict())
        self.repo.audit.append(
            "gc.planned",
            target_kind="gc_plan",
            target_id=plan.plan_id,
            details={"runs": len(plan.runs), "bytes": plan.reclaimable_bytes},
        )
        return plan

    def find_orphans(self, *, min_age_s: float = 3600) -> list[dict[str, Any]]:
        """Snapshot directories with no metadata row, or whose snapshot failed, older than ``min_age_s``."""
        out = []
        known = {s.snapshot_id: s for s in self.repo.store.list_snapshots()}
        now = time.time()
        for d in self.repo.backend.iter_dirs("snapshots"):
            sid = d.rsplit("/", 1)[-1]
            files = self.repo.backend.list_files(d)
            newest = max((f.mtime or 0 for f in files), default=0)
            if files and now - newest < min_age_s:
                continue
            snap = known.get(sid)
            if snap is None:
                out.append({"path": d, "reason": "no metadata row", "bytes": sum(f.size for f in files)})
            elif snap.status in (SnapshotStatus.FAILED, SnapshotStatus.SKIPPED) and files:
                out.append({"path": d, "reason": f"snapshot {snap.status.value}", "bytes": sum(f.size for f in files)})
        return out

    def get(self, plan_id: str) -> GCPlan:
        _, data = self.repo.store.get_gc_plan(plan_id)
        return GCPlan.from_dict(data)

    def apply(self, plan: GCPlan | str, *, approved: bool = False, purge_metadata: bool = False) -> dict[str, Any]:
        if not approved:
            raise ApprovalRequiredError(
                "garbage collection deletes data: pass approved=True (CLI: --approve) after reviewing the plan"
            )
        plan = self.get(plan) if isinstance(plan, str) else plan
        status, _ = self.repo.store.get_gc_plan(plan.plan_id)
        if status == "applied":
            raise ApprovalRequiredError(f"plan {plan.plan_id} was already applied; create a new plan")
        store = self.repo.store
        deleted_runs: list[str] = []
        skipped: list[dict[str, Any]] = []
        freed = 0
        with self.repo.lock("gc", timeout=300):
            c = plan.criteria
            prot = self._protections(
                preserve_tags=c["preserve_tags"],
                preserve_commits=c["preserve_commits"],
                preserve_branches=c["preserve_branches"],
            )
            planned_runs = {r["run_id"] for r in plan.runs}
            for r in plan.runs:
                rid = r["run_id"]
                if rid in prot:
                    skipped.append({"run_id": rid, "reasons": prot[rid]})
                    continue
                try:
                    run = store.get_run(rid)
                except NotFoundError:
                    continue
                if run.status.active:
                    skipped.append({"run_id": rid, "reasons": ["became active"]})
                    continue
                for s in [x for x in plan.snapshots if x["run_id"] == rid]:
                    try:
                        snap = store.get_snapshot(s["snapshot_id"])
                    except NotFoundError:
                        continue
                    owner = snap.data_ref in (None, snap.snapshot_id)
                    live_refs = (
                        [
                            x
                            for x in store.data_references(snap.snapshot_id)
                            if store.get_snapshot(x).run_id not in planned_runs or store.get_snapshot(x).run_id in prot
                        ]
                        if owner
                        else []
                    )
                    if (
                        owner
                        and snap.location
                        and not live_refs
                        and snap.kind in (SnapshotKind.FULL, SnapshotKind.SAMPLE)
                    ):
                        freed += self.repo.backend.delete_tree(snap.location)
                    elif owner and live_refs:
                        skipped.append(
                            {"snapshot_id": snap.snapshot_id, "reasons": [f"data shared with {', '.join(live_refs)}"]}
                        )
                        continue
                    snap.status = SnapshotStatus.EXPIRED
                    snap.notes.append(f"expired by garbage collection plan {plan.plan_id}")
                    store.put_snapshot(snap)
                if purge_metadata:
                    store.delete_run_metadata(rid)
                elif run.status != RunStatus.ARCHIVED:
                    store.transition(rid, RunStatus.ARCHIVED, reason=f"gc {plan.plan_id}")
                deleted_runs.append(rid)
            for o in plan.orphans:
                sid = o["path"].rsplit("/", 1)[-1]
                try:
                    snap = store.get_snapshot(sid)
                    if snap.status not in (SnapshotStatus.FAILED, SnapshotStatus.SKIPPED):
                        continue
                except NotFoundError:
                    pass
                freed += self.repo.backend.delete_tree(o["path"])
        store.save_gc_plan(
            plan.plan_id,
            {
                **plan.as_dict(),
                "status": "applied",
                "result": {"runs": deleted_runs, "skipped": skipped, "freed_bytes": freed},
            },
            status="applied",
        )
        self.repo.audit.append(
            "gc.applied",
            target_kind="gc_plan",
            target_id=plan.plan_id,
            details={"runs": len(deleted_runs), "freed_bytes": freed, "skipped": len(skipped)},
        )
        return {"plan_id": plan.plan_id, "archived_runs": deleted_runs, "skipped": skipped, "freed_bytes": freed}


def storage_usage(repo: Repository) -> dict[str, Any]:
    """Storage accounting from metadata (snapshot sizes) and the object store listing."""
    store = repo.store
    snaps = store.list_snapshots()
    by_run: dict[str, int] = {}
    by_kind: dict[str, int] = {}
    shared = 0
    for s in snaps:
        if s.status not in (SnapshotStatus.COMPLETE, SnapshotStatus.PENDING):
            continue
        if s.data_ref not in (None, s.snapshot_id):
            shared += s.bytes or 0
            continue
        by_run[s.run_id] = by_run.get(s.run_id, 0) + (s.bytes or 0)
        by_kind[s.kind.value] = by_kind.get(s.kind.value, 0) + (s.bytes or 0)
    objects = repo.backend.list_files("objects")
    largest = sorted(
        (s for s in snaps if s.status == SnapshotStatus.COMPLETE and s.data_ref in (None, s.snapshot_id)),
        key=lambda s: -(s.bytes or 0),
    )[:10]
    return {
        "snapshot_bytes": sum(by_run.values()),
        "deduplicated_bytes_saved": shared,
        "object_store_bytes": sum(f.size for f in objects),
        "objects": len(objects),
        "snapshots": len(snaps),
        "runs": store.count_runs(),
        "by_kind": by_kind,
        "largest_runs": sorted(by_run.items(), key=lambda kv: -kv[1])[:10],
        "largest_snapshots": [
            {"snapshot_id": s.snapshot_id, "name": s.name, "run_id": s.run_id, "bytes": s.bytes} for s in largest
        ],
        "budget_bytes": int(repo.policy.snapshots.max_total_size_gb * 1024**3),
        "backend": repo.backend.describe(),
    }


def storage_recommendations(repo: Repository) -> list[str]:
    usage = storage_usage(repo)
    recs = []
    if usage["snapshot_bytes"] > 0.8 * usage["budget_bytes"]:
        recs.append("snapshot storage is above 80% of snapshots.max_total_size_gb: run `sparkreplay gc plan`")
    store = repo.store
    reused = {s.data_ref for s in store.list_snapshots() if s.role.value == "reused" and s.data_ref}
    never = [
        s
        for s in store.list_snapshots(status="complete")
        if s.kind == SnapshotKind.FULL and s.snapshot_id not in reused and (s.bytes or 0) > 512 * 1024**2
    ]
    if never:
        recs.append(
            f"{len(never)} snapshot(s) above 512 MiB were never reused by a replay: snapshot after filters/aggregations or use sample/statistics kinds"
        )
    sources = [
        s for s in store.list_snapshots(status="complete") if s.role.value == "source" and s.kind == SnapshotKind.FULL
    ]
    if len(sources) > 3 and any((s.bytes or 0) > 1024**3 for s in sources):
        recs.append(
            "large source captures: for Delta/Iceberg inputs read through run.source() to pin versions instead of copying data"
        )
    if repo.policy.snapshots.compression not in ("zstd",):
        recs.append("snapshots.compression=zstd usually gives smaller Parquet snapshots than snappy")
    if not repo.policy.snapshots.deduplicate:
        recs.append("enable snapshots.deduplicate to share byte-identical snapshot files")
    return recs
