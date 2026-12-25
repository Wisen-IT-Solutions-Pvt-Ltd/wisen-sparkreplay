"""The replay repository: metadata index, object store, snapshot storage and locks.

Layout of a repository directory::

    repository.json      format marker and repository id
    metadata.db          SQLite index (must be on a local disk)
    policy.yaml          optional default policy (written by ``sparkreplay init``)
    locks/               inter-process file locks
    data/                local backend root (objects/, snapshots/, sandbox/, streaming/)

With ``backend: fsspec`` the data directories live under ``repository.storage_uri`` instead,
while metadata and locks stay local.
"""

from __future__ import annotations

import os
import socket
from pathlib import Path
from typing import Any

from filelock import FileLock

from .audit import AuditLog
from .config import ReplayPolicy, default_policy_yaml, load_policy
from .exceptions import AmbiguousReferenceError, NotFoundError, RepositoryError
from .ids import new_short_id
from .models import EventOrigin, RunInfo, RunStatus, SnapshotStatus
from .persistence import Database, MetadataStore
from .storage import StorageBackend, create_backend
from .storage.objects import ObjectStore
from .utils.jsonutil import dumps, safe_loads
from .utils.timeutil import now_iso

REPOSITORY_FORMAT = "wisen.sparkreplay.repository/v1"
MARKER = "repository.json"


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes

        kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
            return code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class Repository:
    def __init__(self, location: str | os.PathLike[str], policy: ReplayPolicy, *, create: bool = True) -> None:
        self.path = Path(location).resolve()
        marker = self.path / MARKER
        if not marker.exists():
            if not create:
                raise RepositoryError(
                    f"no replay repository at {self.path} (create one with `sparkreplay init {location}`)"
                )
            self.path.mkdir(parents=True, exist_ok=True)
            marker.write_text(
                dumps(
                    {
                        "format": REPOSITORY_FORMAT,
                        "repository_id": new_short_id("repo", 8),
                        "created_at": now_iso(),
                        "backend": policy.repository.backend,
                    }
                ),
                encoding="utf-8",
            )
        info = safe_loads(marker.read_bytes(), max_bytes=1024 * 1024)
        if not isinstance(info, dict) or info.get("format") != REPOSITORY_FORMAT:
            raise RepositoryError(f"{marker} is not a wisen-sparkreplay repository marker")
        self.info: dict[str, Any] = info
        self.policy = policy
        (self.path / "locks").mkdir(exist_ok=True)
        self.db = Database(self.path / "metadata.db")
        self.store = MetadataStore(self.db)
        self.audit = AuditLog(self.db)
        repo_cfg = policy.repository
        if repo_cfg.backend == "fsspec":
            if not repo_cfg.storage_uri:
                raise RepositoryError("repository.backend=fsspec needs repository.storage_uri")
            self.backend: StorageBackend = create_backend(
                "fsspec", repo_cfg.storage_uri, spark_uri=repo_cfg.spark_uri, options=repo_cfg.storage_options
            )
        else:
            self.backend = create_backend("local", str(self.path / "data"))
        self.objects = ObjectStore(self.backend)

    # ------------------------------------------------------------------ construction helpers
    @classmethod
    def init(
        cls, location: str | os.PathLike[str], *, policy: ReplayPolicy | None = None, write_policy: bool = True
    ) -> Repository:
        repo = cls(location, policy or load_policy(), create=True)
        policy_file = repo.path / "policy.yaml"
        if write_policy and not policy_file.exists():
            policy_file.write_text(default_policy_yaml(), encoding="utf-8")
        repo.audit.append("repository.init", target_kind="repository", target_id=repo.id)
        return repo

    @classmethod
    def open(
        cls, location: str | os.PathLike[str], *, policy: ReplayPolicy | None = None, create: bool = False
    ) -> Repository:
        path = Path(location)
        if policy is None:
            policy_file = path / "policy.yaml"
            policy = load_policy(policy_file if policy_file.exists() else None)
        return cls(path, policy, create=create)

    @property
    def id(self) -> str:
        return str(self.info.get("repository_id"))

    def lock(self, name: str = "repository", timeout: float = 60.0) -> FileLock:
        safe = "".join(ch if ch.isalnum() or ch in "-_." else "_" for ch in name)
        return FileLock(str(self.path / "locks" / f"{safe}.lock"), timeout=timeout)

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> Repository:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ------------------------------------------------------------------ references
    def resolve_run(self, ref: str) -> str:
        """Resolve a run reference: run id or unique prefix, tag, branch, commit or ``latest[:pipeline]``."""
        if not ref:
            raise NotFoundError("empty run reference")
        if self.store.run_exists(ref):
            return ref
        if ref == "latest" or ref.startswith("latest:"):
            pipeline = ref.split(":", 1)[1] if ":" in ref else None
            runs = self.store.list_runs(pipeline=pipeline, limit=1)
            if not runs:
                raise NotFoundError(f"no runs{' for pipeline ' + pipeline if pipeline else ''}")
            return runs[0].run_id
        for kind in ("tag", "branch"):
            r = self.store.find_ref(kind, ref)
            if r is not None:
                if r.target_kind == "commit":
                    return self.store.get_commit(r.target_id).run_id
                if kind == "branch":
                    head = r.meta.get("head_run")
                    return str(head or r.target_id)
                return r.target_id
        try:
            return self.store.get_commit(ref).run_id
        except NotFoundError:
            pass
        matches = self.store.find_runs_by_prefix(ref)
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            raise AmbiguousReferenceError(f"run reference {ref!r} matches several runs: {', '.join(matches)}")
        raise NotFoundError(f"no run, tag, branch or commit named {ref!r}")

    def run(self, ref: str) -> RunInfo:
        return self.store.get_run(self.resolve_run(ref))

    # ------------------------------------------------------------------ recovery of crashed sessions
    def recover_stale(self, *, stale_after_s: float = 0.0) -> list[str]:
        """Mark active runs whose owning process on this host has exited as interrupted.

        Runs owned by another host are left alone (their liveness cannot be checked from here).
        Pending snapshots of recovered runs become ``failed``: their files may be partial and are
        never treated as complete.
        """
        recovered = []
        host = socket.gethostname()
        active = [s.value for s in RunStatus if s.active]
        for run in self.store.list_runs(status=active, limit=None):
            pid, owner_host, _ = self.store.run_owner(run.run_id)
            if owner_host != host or pid is None or pid == os.getpid() or _pid_alive(pid):
                continue
            for snap in self.store.list_snapshots(run.run_id, status="pending"):
                snap.status = SnapshotStatus.FAILED
                snap.error = "owning process exited before the snapshot was published"
                self.store.put_snapshot(snap)
            self.store.add_event(
                run.run_id,
                "run.interrupted",
                origin=EventOrigin.INFERRED,
                data={"reason": f"owner process {pid} is no longer running"},
            )
            target = RunStatus.INTERRUPTED
            self.store.transition(run.run_id, target, reason="owner process exited", ended_at=now_iso())
            self.audit.append("run.recovered_stale", target_kind="run", target_id=run.run_id, details={"pid": pid})
            recovered.append(run.run_id)
        return recovered
