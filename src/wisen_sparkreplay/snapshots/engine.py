"""Dataset snapshot creation, publication, loading and integrity verification.

Publication protocol (works on file systems and object stores alike):

1. a metadata row is inserted with status ``pending``;
2. Spark writes the data files into ``snapshots/<snapshot_id>/data`` (a fresh directory that
   no reader treats as complete);
3. the data files are listed, hashed (optional) and their Parquet footers read for exact row
   counts (no Spark job);
4. the snapshot manifest is written as one object (atomic single-object write) both to the
   content-addressed object store and next to the data;
5. only then does the metadata row become ``complete``.

A crash at any point leaves a ``pending`` or ``failed`` snapshot that is never used for replay
and that garbage collection can remove. Only ``full`` snapshots of every row can stand in for
the original data (capability ``exact``); samples, statistics, schemas and fingerprints are
evidence for inspection and comparison only.

Creating a full, sample, statistics or fingerprint snapshot starts Spark jobs; schema and
metadata snapshots do not.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from ..config import ReplayPolicy
from ..exceptions import BudgetExceededError, IntegrityError, NotFoundError, SnapshotError
from ..ids import new_short_id
from ..models import (
    ReplayCapability,
    SnapshotFile,
    SnapshotInfo,
    SnapshotKind,
    SnapshotManifest,
    SnapshotRole,
    SnapshotStatus,
)
from ..utils.hashing import combine_hashes, sha256_stream, sha256_text
from ..utils.jsonutil import canonical_bytes, safe_loads
from ..utils.timeutil import now_iso, utcnow

if TYPE_CHECKING:
    from ..repository import Repository

log = logging.getLogger("wisen_sparkreplay.snapshots")

GB = 1024**3


def schema_fingerprint(schema_json: str | None) -> str | None:
    if not schema_json:
        return None
    try:
        data = safe_loads(schema_json)
    except Exception:  # noqa: BLE001
        return sha256_text(schema_json)[:16]
    return sha256_text(canonical_bytes(data).decode("utf-8"))[:16]


def _is_data_file(rel: str) -> bool:
    name = rel.rsplit("/", 1)[-1]
    return not (name.startswith(".") or name.startswith("_")) and "/_" not in rel.split("/data/", 1)[-1]


@dataclass
class IntegrityReport:
    snapshot_id: str
    ok: bool
    checked_files: int = 0
    problems: list[str] = field(default_factory=list)
    hashed: bool = True

    def as_dict(self) -> dict[str, Any]:
        return {
            "snapshot_id": self.snapshot_id,
            "ok": self.ok,
            "checked_files": self.checked_files,
            "hashed": self.hashed,
            "problems": self.problems,
        }


class SnapshotEngine:
    def __init__(self, repo: Repository, policy: ReplayPolicy) -> None:
        self.repo = repo
        self.policy = policy

    # ------------------------------------------------------------------ helpers
    def _base(
        self, run_id: str, node_id: str, name: str, kind: SnapshotKind, role: SnapshotRole, schema_json: str | None
    ) -> SnapshotInfo:
        retention_until = None
        if self.policy.snapshots.retention_days:
            from datetime import timedelta

            retention_until = (utcnow() + timedelta(days=self.policy.snapshots.retention_days)).isoformat()
        return SnapshotInfo(
            snapshot_id=new_short_id("snap"),
            run_id=run_id,
            node_id=node_id,
            name=name,
            kind=kind,
            role=role,
            status=SnapshotStatus.PENDING,
            schema_json=schema_json,
            schema_fingerprint=schema_fingerprint(schema_json),
            created_at=now_iso(),
            retention_until=retention_until,
        )

    def _count_materialized(self, run_id: str) -> int:
        return sum(
            1
            for s in self.repo.store.list_snapshots(run_id, status=["complete", "pending"])
            if s.kind in (SnapshotKind.FULL, SnapshotKind.SAMPLE) and (s.data_ref in (None, s.snapshot_id))
        )

    def check_count_budget(self, run_id: str) -> str | None:
        limit = self.policy.snapshots.max_snapshot_count
        if self._count_materialized(run_id) >= limit:
            return f"snapshot count budget reached ({limit}, snapshots.max_snapshot_count)"
        return None

    def check_storage_budget(self, extra_bytes: int = 0) -> str | None:
        limit = int(self.policy.snapshots.max_total_size_gb * GB)
        used = self.repo.store.total_snapshot_bytes()
        if used + extra_bytes > limit:
            return f"repository snapshot storage budget exceeded ({used + extra_bytes} > {limit} bytes, snapshots.max_total_size_gb)"
        return None

    # ------------------------------------------------------------------ creation
    def record_skipped(
        self,
        run_id: str,
        node_id: str,
        name: str,
        kind: SnapshotKind,
        role: SnapshotRole,
        reason: str,
        schema_json: str | None,
    ) -> SnapshotInfo:
        info = self._base(run_id, node_id, name, kind, role, schema_json)
        info.status = SnapshotStatus.SKIPPED
        info.error = reason
        self.repo.store.put_snapshot(info)
        return info

    def create(
        self,
        df: Any,
        *,
        run_id: str,
        node_id: str,
        name: str,
        kind: SnapshotKind = SnapshotKind.FULL,
        role: SnapshotRole = SnapshotRole.SNAPSHOT,
        schema_json: str | None = None,
        sample_rows: int | None = None,
        statistics: bool | None = None,
        fingerprint: bool | None = None,
        sensitive_columns: set[str] | None = None,
        mask_sensitive: bool | None = None,
        external_ref: dict[str, Any] | None = None,
    ) -> SnapshotInfo:
        if schema_json is None and df is not None:
            try:
                schema_json = df.schema.json()
            except Exception:  # noqa: BLE001
                schema_json = None
        info = self._base(run_id, node_id, name, kind, role, schema_json)
        store = self.repo.store
        if kind in (SnapshotKind.FULL, SnapshotKind.SAMPLE):
            reason = self.check_count_budget(run_id) or self.check_storage_budget()
            if reason:
                info.status = SnapshotStatus.SKIPPED
                info.error = reason
                store.put_snapshot(info)
                raise BudgetExceededError(reason)
        store.put_snapshot(info)
        try:
            if kind == SnapshotKind.SCHEMA or kind == SnapshotKind.METADATA:
                info.status = SnapshotStatus.COMPLETE
                info.capability = ReplayCapability.NONE
            elif kind == SnapshotKind.EXTERNAL_VERSION:
                if not external_ref:
                    raise SnapshotError("an external_version snapshot needs external_ref (format, path/table, version)")
                info.external_ref = dict(external_ref)
                info.status = SnapshotStatus.COMPLETE
                info.capability = ReplayCapability.REFERENCE
            elif kind == SnapshotKind.STATISTICS:
                from .spark_ops import compute_statistics

                info.statistics = compute_statistics(df)
                info.row_count = info.statistics.get("row_count")
                info.row_count_source = "spark_count"
                info.status = SnapshotStatus.COMPLETE
            elif kind == SnapshotKind.FINGERPRINT:
                from .spark_ops import compute_fingerprint

                info.fingerprint = compute_fingerprint(df)
                info.row_count = info.fingerprint.get("rows")
                info.row_count_source = "spark_count"
                info.status = SnapshotStatus.COMPLETE
            else:
                self._materialize(
                    df,
                    info,
                    sample_rows=sample_rows,
                    sensitive=sensitive_columns or set(),
                    mask=bool(
                        self.policy.privacy.mask_sensitive_in_snapshots if mask_sensitive is None else mask_sensitive
                    ),
                )
                if info.status == SnapshotStatus.COMPLETE and kind == SnapshotKind.FULL:
                    if fingerprint if fingerprint is not None else self.policy.snapshots.fingerprint:
                        from .spark_ops import compute_fingerprint

                        info.fingerprint = compute_fingerprint(df)
                    if statistics if statistics is not None else self.policy.snapshots.statistics:
                        from .spark_ops import compute_statistics

                        info.statistics = compute_statistics(df)
            info.completed_at = info.completed_at or now_iso()
        except BudgetExceededError:
            raise
        except Exception as exc:
            info.status = SnapshotStatus.FAILED
            info.error = f"{type(exc).__name__}: {exc}"[:2000]
            store.put_snapshot(info)
            if info.location:
                try:
                    self.repo.backend.delete_tree(info.location)
                except Exception:  # noqa: BLE001 - garbage collection removes leftovers later
                    log.warning("could not remove partial snapshot files at %s", info.location)
            raise SnapshotError(f"snapshot {name!r} failed: {info.error}") from exc
        store.put_snapshot(info)
        return info

    def _materialize(
        self, df: Any, info: SnapshotInfo, *, sample_rows: int | None, sensitive: set[str], mask: bool
    ) -> None:
        from pyspark.sql import functions as F

        cfg = self.policy.snapshots
        fmt = cfg.format
        location = f"snapshots/{info.snapshot_id}"
        info.location = location
        info.format = fmt
        self.repo.store.put_snapshot(info)
        to_write = df
        masked: list[str] = []
        columns = list(df.columns)
        # Samples never copy raw sensitive values unless raw records are explicitly allowed.
        mask_now = mask or (info.kind == SnapshotKind.SAMPLE and not self.policy.privacy.capture_raw_records)
        if mask_now and sensitive:
            for c in columns:
                if c.lower() in sensitive:
                    to_write = to_write.withColumn(c, F.sha2(F.col(f"`{c}`").cast("string"), 256))
                    masked.append(c)
        if info.kind == SnapshotKind.SAMPLE:
            to_write = to_write.limit(int(sample_rows or cfg.sample_rows))
        writer = to_write.write.mode("errorifexists").format(fmt)
        if fmt in ("parquet", "orc") and cfg.compression:
            writer = writer.option("compression", cfg.compression)
        writer.save(self.repo.backend.uri_for(f"{location}/data"))

        files = [f for f in self.repo.backend.list_files(f"{location}/data") if _is_data_file(f.path)]
        if not files and not self.repo.backend.list_files(f"{location}/data"):
            raise SnapshotError(
                f"Spark reported success but no files were found at {location}/data; "
                "the write went to a different location (check the storage URI mapping)"
            )
        entries: list[SnapshotFile] = []
        total_rows: int | None = 0
        hashes: list[str] = []
        for f in files:
            rel = f.path[len(location) + 1 :]
            digest = None
            if cfg.hash_files:
                with self.repo.backend.open_read(f.path) as stream:
                    digest, _ = sha256_stream(stream)
                hashes.append(digest)
            rows = None
            if fmt == "parquet" and f.path.endswith(".parquet"):
                rows = _parquet_rows(self.repo.backend, f.path)
            if rows is None:
                total_rows = None
            elif total_rows is not None:
                total_rows += rows
            entries.append(SnapshotFile(path=rel, size=f.size, sha256=digest, rows=rows))
        info.file_count = len(entries)
        info.bytes = sum(e.size for e in entries)
        info.row_count = total_rows if fmt == "parquet" else None
        info.row_count_source = "parquet_footer" if info.row_count is not None else None
        info.content_hash = combine_hashes(hashes) if cfg.hash_files else None
        info.masked_columns = masked
        if info.schema_json is None:
            info.schema_json = df.schema.json()
            info.schema_fingerprint = schema_fingerprint(info.schema_json)

        # size budgets are checked after the write (the size is unknown before) and roll back
        max_one = cfg.max_snapshot_size_gb
        if max_one is not None and (info.bytes or 0) > max_one * GB:
            raise BudgetExceededError(f"snapshot is {info.bytes} bytes, above snapshots.max_snapshot_size_gb={max_one}")
        over = self.check_storage_budget(0)
        if over:
            raise BudgetExceededError(over)

        manifest = SnapshotManifest(
            snapshot_id=info.snapshot_id,
            run_id=info.run_id,
            node_id=info.node_id,
            name=info.name,
            kind=info.kind,
            format=fmt,
            schema_json=info.schema_json,
            files=entries,
            row_count=info.row_count,
            content_hash=info.content_hash,
            created_at=info.created_at,
            writer={"compression": cfg.compression, "spark_version": _spark_version(df)},
            masked_columns=masked,
        )
        manifest_bytes = canonical_bytes(manifest.model_dump(mode="json"))
        info.manifest_hash = self.repo.objects.put_bytes(manifest_bytes)
        self.repo.backend.write_bytes(f"{location}/_MANIFEST.json", manifest_bytes, overwrite=False)

        if info.kind == SnapshotKind.FULL:
            info.capability = ReplayCapability.MASKED if masked else ReplayCapability.EXACT
        else:
            info.capability = ReplayCapability.NONE
            info.row_count_source = "sample_limit" if info.row_count is not None else None
            info.notes.append("sample: a bounded subset for inspection, never a complete dataset")
        info.data_ref = info.snapshot_id
        info.status = SnapshotStatus.COMPLETE
        info.completed_at = now_iso()
        if cfg.deduplicate and info.content_hash and entries and info.kind == SnapshotKind.FULL:
            self._deduplicate(info, entries)

    def _deduplicate(self, info: SnapshotInfo, entries: list[SnapshotFile]) -> None:
        """Reuse an existing snapshot's files when the new files are byte-identical."""
        assert info.content_hash and info.location
        for other in self.repo.store.list_snapshots(status="complete", content_hash=info.content_hash):
            if (
                other.snapshot_id == info.snapshot_id
                or other.kind != SnapshotKind.FULL
                or other.masked_columns != info.masked_columns
            ):
                continue
            owner_id = other.data_ref or other.snapshot_id
            try:
                owner = self.repo.store.get_snapshot(owner_id)
                owner_manifest = self.read_manifest(owner)
            except (NotFoundError, IntegrityError):
                continue
            if owner.status != SnapshotStatus.COMPLETE:
                continue
            mine = sorted((e.sha256, e.size) for e in entries)
            theirs = sorted((e.sha256, e.size) for e in owner_manifest.files)
            if mine != theirs:
                continue
            new_location = info.location
            info.data_ref = owner.snapshot_id
            info.location = owner.location
            info.notes.append(f"deduplicated: data files are byte-identical to snapshot {owner.snapshot_id}")
            # the manifest written for this snapshot stays in the object store; data files go
            self.repo.store.put_snapshot(info)
            self.repo.backend.delete_tree(f"{new_location}/data")
            return

    # ------------------------------------------------------------------ reading
    def read_manifest(self, snap: SnapshotInfo) -> SnapshotManifest:
        if not snap.manifest_hash:
            raise NotFoundError(f"snapshot {snap.snapshot_id} has no data manifest (kind {snap.kind.value})")
        return SnapshotManifest.model_validate(self.repo.objects.get_json(snap.manifest_hash))

    def data_files(self, snap: SnapshotInfo) -> list[str]:
        """Backend-relative paths of the data files that hold this snapshot's rows."""
        owner = (
            self.repo.store.get_snapshot(snap.data_ref) if snap.data_ref and snap.data_ref != snap.snapshot_id else snap
        )
        manifest = self.read_manifest(owner)
        return [f"{owner.location}/{f.path}" for f in manifest.files]

    def require_rows(self, snap: SnapshotInfo) -> None:
        if snap.status != SnapshotStatus.COMPLETE:
            raise SnapshotError(f"snapshot {snap.name} ({snap.snapshot_id}) is {snap.status.value}, not complete")
        if snap.kind not in (SnapshotKind.FULL, SnapshotKind.SAMPLE):
            raise SnapshotError(f"snapshot {snap.name} is a {snap.kind.value} snapshot and holds no rows")
        if snap.data_ref and snap.data_ref != snap.snapshot_id:
            owner = self.repo.store.get_snapshot(snap.data_ref)
            if owner.status != SnapshotStatus.COMPLETE:
                raise SnapshotError(
                    f"snapshot {snap.name} shares data with {owner.snapshot_id}, which is {owner.status.value}"
                )

    def load(self, snap: SnapshotInfo, spark: Any, *, verify: bool = False) -> Any:
        """Load a complete snapshot as a DataFrame (lazy; no Spark job until an action)."""
        from pyspark.sql.types import StructType

        self.require_rows(snap)
        if verify:
            report = self.verify(snap)
            if not report.ok:
                raise IntegrityError(
                    f"snapshot {snap.snapshot_id} failed verification: {'; '.join(report.problems[:5])}"
                )
        owner = (
            self.repo.store.get_snapshot(snap.data_ref) if snap.data_ref and snap.data_ref != snap.snapshot_id else snap
        )
        uri = self.repo.backend.uri_for(f"{owner.location}/data")
        reader = spark.read.format(snap.format or "parquet")
        if snap.schema_json:
            reader = reader.schema(StructType.fromJson(safe_loads(snap.schema_json)))
        return reader.load(uri)

    def verify(self, snap: SnapshotInfo, *, hash_contents: bool = True) -> IntegrityReport:
        """Re-list and re-hash the snapshot's files and compare them with its manifest."""
        report = IntegrityReport(snapshot_id=snap.snapshot_id, ok=True, hashed=hash_contents)
        if snap.kind not in (SnapshotKind.FULL, SnapshotKind.SAMPLE):
            report.problems.append(f"{snap.kind.value} snapshot: no data files to verify")
            report.ok = snap.status == SnapshotStatus.COMPLETE
            return report
        if snap.status != SnapshotStatus.COMPLETE:
            report.ok = False
            report.problems.append(f"status is {snap.status.value}")
            return report
        owner = (
            self.repo.store.get_snapshot(snap.data_ref) if snap.data_ref and snap.data_ref != snap.snapshot_id else snap
        )
        try:
            manifest = self.read_manifest(snap)
            owner_manifest = manifest if owner is snap else self.read_manifest(owner)
        except (NotFoundError, IntegrityError) as exc:
            report.ok = False
            report.problems.append(f"manifest: {exc}")
            return report
        try:
            on_disk = self.repo.backend.read_bytes(f"{owner.location}/_MANIFEST.json")
            if self.repo.objects.get_bytes(owner.manifest_hash or "") != on_disk:
                report.problems.append("manifest next to the data differs from the recorded manifest")
        except (NotFoundError, IntegrityError) as exc:
            report.problems.append(f"manifest next to the data is unavailable: {exc}")
        listed = {f.path: f for f in self.repo.backend.list_files(f"{owner.location}/data") if _is_data_file(f.path)}
        expected = {f"{owner.location}/{f.path}": f for f in owner_manifest.files}
        for path in sorted(set(listed) - set(expected)):
            report.problems.append(f"unexpected file not in the manifest: {path}")
        for path, entry in expected.items():
            if path not in listed:
                report.problems.append(f"missing file: {path}")
                continue
            if listed[path].size != entry.size:
                report.problems.append(f"size mismatch: {path} ({listed[path].size} != {entry.size})")
                continue
            if hash_contents and entry.sha256:
                with self.repo.backend.open_read(path) as stream:
                    digest, _ = sha256_stream(stream)
                if digest != entry.sha256:
                    report.problems.append(f"content hash mismatch: {path}")
            report.checked_files += 1
        report.ok = not report.problems
        return report


def _parquet_rows(backend: Any, rel: str) -> int | None:
    try:
        import pyarrow.parquet as pq

        with backend.open_read(rel) as f:
            return int(pq.ParquetFile(f).metadata.num_rows)
    except Exception:  # noqa: BLE001 - row counts are optional evidence
        return None


def _spark_version(df: Any) -> str | None:
    try:
        return str(df.sparkSession.version)
    except Exception:  # noqa: BLE001
        return None
