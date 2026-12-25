"""Execution commits, tags and branches.

Mutability, stated explicitly:

* **commits are immutable**: a commit's id is the SHA-256 of its canonical content (run
  manifest hash, environment hash, graph fingerprint, snapshot manifest hashes, validation
  result hashes, parents, author, message, time). Writing it again yields the same id;
  changing anything yields a different commit. A commit does *not* make externally mutable
  sources reproducible: it records what the evidence was;
* **tags are protected references**: moving a tag needs ``force=True`` and is recorded in the
  tag history; deleting one needs ``force=True``;
* **branches are mutable references**: a branch records its base run and step and its latest
  (head) run; replays on a branch create new runs and never modify the base run's artifacts.
"""

from __future__ import annotations

import builtins
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .exceptions import ImmutableArtifactError, NotFoundError, RepositoryError
from .ids import validate_name
from .models import COMMIT_SCHEMA, CommitInfo, RefInfo, SnapshotStatus
from .utils.hashing import sha256_text
from .utils.jsonutil import canonical_dumps
from .utils.timeutil import now_iso

if TYPE_CHECKING:
    from .repository import Repository
    from .snapshots.engine import SnapshotEngine

TAG_KINDS = ("named", "release", "baseline", "production", "failure", "validation")


class CommitManager:
    def __init__(self, repo: Repository, snapshots: SnapshotEngine) -> None:
        self.repo = repo
        self.snapshots = snapshots

    def create(
        self, run_id: str, message: str, *, author: str | None = None, parents: builtins.list[str] | None = None
    ) -> CommitInfo:
        store = self.repo.store
        run = store.get_run(run_id)
        if not run.status.finished:
            raise RepositoryError(f"run {run_id} is still {run.status.value}; commit finished runs only")
        if not run.manifest_hash:
            raise RepositoryError(f"run {run_id} has no finalized manifest")
        if not message.strip():
            raise ValueError("a commit needs a message")
        if parents is None:
            previous = store.list_commits(pipeline=run.pipeline, limit=1)
            parents = [previous[0].commit_id] if previous else []
        for p in parents:
            store.get_commit(p)
        snaps = [
            {
                "name": s.name,
                "snapshot_id": s.snapshot_id,
                "kind": s.kind.value,
                "status": s.status.value,
                "manifest_hash": s.manifest_hash,
                "content_hash": s.content_hash,
                "row_count": s.row_count,
            }
            for s in store.list_snapshots(run_id)
        ]
        validations = [
            {
                "validation_id": v["validation_id"],
                "outcome": v["outcome"],
                "classification": v["classification"],
                "result_hash": v["result_hash"],
                "original": v["original_run"],
                "replayed": v["replayed_run"],
            }
            for v in store.list_validations(run_id)
        ]
        sources = {
            s.name: {"reproducibility": s.reproducibility.value, "version": s.version}
            for s in store.list_sources(run_id)
        }
        body = {
            "schema_version": COMMIT_SCHEMA,
            "run_id": run_id,
            "pipeline": run.pipeline,
            "parents": sorted(parents),
            "message": message,
            "author": author,
            "created_at": now_iso(),
            "manifest_hash": run.manifest_hash,
            "environment_hash": run.environment_hash,
            "graph_fingerprint": run.graph_fingerprint,
            "snapshots": snaps,
            "validations": validations,
            "source_refs": sources,
        }
        commit_id = sha256_text(canonical_dumps(body))
        obj = self.repo.objects.put_json(body)
        if obj != commit_id:  # pragma: no cover - canonical_dumps and put_json share the encoding
            raise RepositoryError("commit id mismatch")
        info = CommitInfo(commit_id=commit_id, **{k: v for k, v in body.items() if k != "schema_version"})
        store.insert_commit(info)
        store.set_ref("head", run.pipeline, "commit", commit_id, force=True, protected=False, reason="commit")
        self.repo.audit.append(
            "commit.created",
            target_kind="commit",
            target_id=commit_id,
            details={"run_id": run_id, "message": message[:200]},
        )
        return info

    def get(self, ref: str) -> CommitInfo:
        head = self.repo.store.find_ref("head", ref)
        if head is not None:
            return self.repo.store.get_commit(head.target_id)
        tag = self.repo.store.find_ref("tag", ref)
        if tag is not None and tag.target_kind == "commit":
            return self.repo.store.get_commit(tag.target_id)
        return self.repo.store.get_commit(ref)

    def log(self, ref: str, *, limit: int = 100) -> builtins.list[CommitInfo]:
        """Commit history following parent links (first parent first)."""
        out: builtins.list[CommitInfo] = []
        seen: set[str] = set()
        queue = [self.get(ref).commit_id]
        while queue and len(out) < limit:
            cid = queue.pop(0)
            if cid in seen:
                continue
            seen.add(cid)
            c = self.repo.store.get_commit(cid)
            out.append(c)
            queue.extend(c.parents)
        return out

    def list(self, pipeline: str | None = None, limit: int = 200) -> builtins.list[CommitInfo]:
        return self.repo.store.list_commits(pipeline=pipeline, limit=limit)

    def verify(self, ref: str, *, deep: bool = False) -> tuple[bool, builtins.list[str]]:
        """Check the commit object, the run manifest it references and its snapshots.

        ``deep=True`` also re-hashes snapshot data files. This verifies integrity (content
        matches recorded hashes), not authenticity (who wrote it).
        """
        problems: builtins.list[str] = []
        c = self.get(ref)
        try:
            body = self.repo.objects.get_json(c.commit_id)
            if sha256_text(canonical_dumps(body)) != c.commit_id:
                problems.append("commit content does not hash to its id")
        except Exception as exc:  # noqa: BLE001
            problems.append(f"commit object: {exc}")
        if not self.repo.objects.verify(c.manifest_hash):
            problems.append("run manifest object missing or corrupt")
        try:
            run = self.repo.store.get_run(c.run_id)
            if run.manifest_hash != c.manifest_hash:
                problems.append("the run's manifest hash differs from the committed one")
        except NotFoundError:
            problems.append(f"run {c.run_id} no longer exists in the index")
        for s in c.snapshots:
            if s.get("manifest_hash") and not self.repo.objects.verify(s["manifest_hash"]):
                problems.append(f"snapshot {s['name']}: manifest object missing or corrupt")
            if deep and s.get("status") == "complete" and s.get("kind") in ("full", "sample"):
                try:
                    snap = self.repo.store.get_snapshot(s["snapshot_id"])
                except NotFoundError:
                    problems.append(f"snapshot {s['name']} missing from the index")
                    continue
                if snap.status != SnapshotStatus.COMPLETE:
                    problems.append(f"snapshot {s['name']} is now {snap.status.value}")
                    continue
                rep = self.snapshots.verify(snap)
                problems.extend(f"snapshot {s['name']}: {p}" for p in rep.problems)
        for v in c.validations:
            if not self.repo.objects.verify(v["result_hash"]):
                problems.append(f"validation {v['validation_id']} result object missing or corrupt")
        return (not problems, problems)


class TagManager:
    def __init__(self, repo: Repository) -> None:
        self.repo = repo

    def create(
        self,
        name: str,
        *,
        run_id: str | None = None,
        commit: str | None = None,
        kind: str = "named",
        force: bool = False,
        meta: dict[str, Any] | None = None,
    ) -> RefInfo:
        validate_name(name, "tag name")
        if kind not in TAG_KINDS:
            raise ValueError(f"tag kind must be one of {', '.join(TAG_KINDS)}")
        if (run_id is None) == (commit is None):
            raise ValueError("tag exactly one of run_id= or commit=")
        if commit is not None:
            target_kind, target = "commit", self.repo.store.get_commit(commit).commit_id
        else:
            target_kind, target = "run", self.repo.resolve_run(str(run_id))
        if self.repo.store.find_ref("branch", name) is not None:
            raise ValueError(f"{name!r} is already a branch name")
        ref = self.repo.store.set_ref(
            "tag",
            name,
            target_kind,
            target,
            force=force,
            protected=True,
            meta={"kind": kind, **(meta or {})},
            reason="tag" if not force else "tag moved (force)",
        )
        self.repo.audit.append(
            "tag.set", target_kind=target_kind, target_id=target, details={"tag": name, "kind": kind, "force": force}
        )
        from .search import index_run

        if target_kind == "run":
            index_run(self.repo, self.repo.store.get_run(target))
        return ref

    def get(self, name: str) -> RefInfo:
        return self.repo.store.get_ref("tag", name)

    def list(self, *, kind: str | None = None, target: str | None = None) -> builtins.list[RefInfo]:
        tags = self.repo.store.list_refs("tag", target_id=target)
        return [t for t in tags if kind is None or t.meta.get("kind") == kind]

    def history(self, name: str | None = None) -> builtins.list[dict[str, Any]]:
        return self.repo.store.ref_history("tag", name)

    def delete(self, name: str, *, force: bool = False) -> None:
        if not force:
            raise ImmutableArtifactError(
                f"tag {name!r} is protected; pass force=True to delete it (the deletion is recorded)"
            )
        self.repo.store.delete_ref("tag", name, reason="deleted (force)")
        self.repo.audit.append("tag.deleted", target_kind="tag", target_id=name)


@dataclass
class Branch:
    name: str
    base_run: str
    base_step: str | None
    parent: str | None
    head_run: str | None
    description: str | None
    created_at: str
    _replay: Any = None

    @classmethod
    def from_ref(cls, ref: RefInfo, replay: Any = None) -> Branch:
        m = ref.meta
        return cls(
            ref.name,
            ref.target_id,
            m.get("base_step"),
            m.get("parent"),
            m.get("head_run"),
            m.get("description"),
            ref.created_at,
            replay,
        )

    def describe(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "base_run": self.base_run,
            "base_step": self.base_step,
            "parent": self.parent,
            "head_run": self.head_run,
            "description": self.description,
            "created_at": self.created_at,
        }

    def history(self) -> builtins.list[Any]:
        return self._replay.repo.store.list_runs(branch=self.name, limit=None, order="asc")  # type: ignore[no-any-return]

    def replay(
        self, *, overrides: dict[str, Any] | None = None, mode: str = "compatible", validate: bool = False, **kw: Any
    ) -> Any:
        """Replay the base run from the branch point with experimental overrides (isolated outputs)."""
        return self._replay._branch_replay(self, overrides=overrides, mode=mode, validate=validate, **kw)

    def compare(self, other: Branch | str) -> Any:
        other_b = self._replay.branches.get(other) if isinstance(other, str) else other
        a = self.head_run or self.base_run
        b = other_b.head_run or other_b.base_run
        return self._replay.compare(baseline=a, candidate=b)


class BranchManager:
    def __init__(self, repo: Repository, replay: Any = None) -> None:
        self.repo = repo
        self.replay = replay

    def create(
        self,
        name: str,
        *,
        from_run: str,
        from_transformation: str | None = None,
        parent: str | None = None,
        description: str | None = None,
    ) -> Branch:
        validate_name(name, "branch name")
        if self.repo.store.find_ref("branch", name) is not None:
            raise ImmutableArtifactError(f"branch {name!r} already exists")
        if self.repo.store.find_ref("tag", name) is not None:
            raise ValueError(f"{name!r} is already a tag name")
        run_id = self.repo.resolve_run(from_run)
        if from_transformation:
            self.repo.store.get_node(run_id, from_transformation)
        if parent:
            self.get(parent)
        meta = {"base_step": from_transformation, "parent": parent, "head_run": None, "description": description}
        ref = self.repo.store.set_ref(
            "branch", name, "run", run_id, protected=False, meta=meta, reason="branch created"
        )
        self.repo.audit.append(
            "branch.created", target_kind="run", target_id=run_id, details={"branch": name, "step": from_transformation}
        )
        return Branch.from_ref(ref, self.replay)

    def get(self, name: str) -> Branch:
        return Branch.from_ref(self.repo.store.get_ref("branch", name), self.replay)

    def list(self) -> builtins.list[Branch]:
        return [Branch.from_ref(r, self.replay) for r in self.repo.store.list_refs("branch")]

    def set_head(self, name: str, run_id: str) -> None:
        ref = self.repo.store.get_ref("branch", name)
        meta = dict(ref.meta)
        meta["head_run"] = run_id
        self.repo.store.set_ref(
            "branch",
            name,
            ref.target_kind,
            ref.target_id,
            force=True,
            protected=False,
            meta=meta,
            reason=f"head -> {run_id}",
        )

    def delete(self, name: str, *, force: bool = False) -> None:
        """Delete the branch reference. Runs recorded on the branch are kept."""
        branch = self.get(name)
        children = [b.name for b in self.list() if b.parent == name]
        if children and not force:
            raise ImmutableArtifactError(
                f"branch {name!r} is the parent of {', '.join(children)}; delete those first or pass force=True"
            )
        protected = [
            r.run_id
            for r in branch.history()
            if self.repo.store.list_refs("tag", target_id=r.run_id) or self.repo.store.list_commits(run_id=r.run_id)
        ]
        if protected and not force:
            raise ImmutableArtifactError(
                f"runs on branch {name!r} are tagged or committed ({', '.join(protected)}); pass force=True"
            )
        self.repo.store.delete_ref("branch", name, reason="deleted")
        self.repo.audit.append("branch.deleted", target_kind="branch", target_id=name, details={"force": force})
