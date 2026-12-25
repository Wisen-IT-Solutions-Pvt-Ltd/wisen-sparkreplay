from datetime import timedelta

import pyarrow as pa
import pytest

from helpers import make_run
from wisen_sparkreplay.exceptions import ApprovalRequiredError, PolicyViolationError
from wisen_sparkreplay.models import RunStatus, SnapshotStatus
from wisen_sparkreplay.utils.timeutil import utcnow

TABLE = pa.table(
    {"id": list(range(100)), "email": [f"u{i}@x.com" for i in range(100)], "v": [float(i) for i in range(100)]}
)


def old(days):
    return (utcnow() - timedelta(days=days)).isoformat()


def test_preview_is_bounded_and_masks_sensitive_columns(repo_dir):
    from wisen_sparkreplay import SparkReplay

    r = SparkReplay(repository=repo_dir, config={"privacy": {"sensitive_columns": ["email"], "preview_max_rows": 5}})
    make_run(r.repo, "r1", tables={"out": TABLE})
    snap = r.snapshot("r1", "out")
    pv = snap.preview(limit=50)
    assert len(pv.rows) == 5 and pv.truncated
    assert all(row["email"] == "****" for row in pv.rows) and pv.masked_columns == ["email"]
    with pytest.raises(PolicyViolationError):
        snap.preview(reveal=True)
    prof = snap.profile()
    assert prof["rows"] == 100 and prof["columns"]["email"]["min"] == "****"
    assert prof["columns"]["id"]["min"] == 0 and prof["columns"]["id"]["max"] == 99
    r.close()


def test_full_scan_profile(replay):
    pytest.importorskip("duckdb")
    make_run(replay.repo, "r1", tables={"out": pa.table({"a": [1, 1, 2], "b": [1.0, 2.0, 3.0]})})
    p = replay.snapshot("r1", "out").profile(scan=True)
    assert p["rows"] == 3 and p["duplicate_rows"] == 0 and p["columns"]["a"]["distinct"] == 2
    assert "a~b" in p["correlations"]


def test_snapshot_integrity_detects_tampering(replay):
    make_run(replay.repo, "r1", tables={"out": TABLE})
    snap = replay.snapshot("r1", "out")
    assert snap.verify().ok
    path = replay.repo.backend.local_path(f"{snap.info.location}/data/part-00000.parquet")
    data = bytearray(open(path, "rb").read())
    data[10] ^= 0xFF
    open(path, "wb").write(bytes(data))
    rep = snap.verify()
    assert not rep.ok and "content hash mismatch" in rep.problems[0]


def test_gc_is_dry_run_reference_aware_and_needs_approval(replay):
    repo = replay.repo
    make_run(repo, "old_tagged", created_at=old(60), tables={"a": TABLE})
    make_run(repo, "old_committed", created_at=old(60), tables={"b": TABLE})
    make_run(repo, "old_plain", created_at=old(60), tables={"c": TABLE})
    make_run(repo, "new_plain", tables={"d": TABLE})
    replay.tag(run_id="old_tagged", name="keep")
    replay.commit("old_committed", "baseline")
    plan = replay.gc.plan(older_than_days=30)
    planned = {r["run_id"] for r in plan.runs}
    assert planned == {"old_plain"}
    assert {p["run_id"] for p in plan.protected} >= {"old_tagged", "old_committed"}
    # nothing deleted yet
    assert repo.store.find_snapshot("old_plain", "c").status == SnapshotStatus.COMPLETE
    with pytest.raises(ApprovalRequiredError):
        replay.gc.apply(plan)
    # protection added after planning is honored at apply time
    replay.tag(run_id="old_plain", name="late")
    result = replay.gc.apply(plan.plan_id, approved=True)
    assert result["archived_runs"] == [] and result["skipped"][0]["run_id"] == "old_plain"
    repo.store.delete_ref("tag", "late")
    plan2 = replay.gc.plan(older_than_days=30)
    result = replay.gc.apply(plan2, approved=True)
    assert result["archived_runs"] == ["old_plain"] and result["freed_bytes"] > 0
    assert repo.store.get_run("old_plain").status == RunStatus.ARCHIVED
    assert repo.store.find_snapshot("old_plain", "c").status == SnapshotStatus.EXPIRED
    with pytest.raises(ApprovalRequiredError):
        replay.gc.apply(plan2, approved=True)  # a plan applies once


def test_gc_keeps_shared_data(replay):
    repo = replay.repo
    make_run(repo, "owner", created_at=old(60), tables={"a": TABLE})
    make_run(repo, "sharer", tables={"b": pa.table({"x": [1]})})
    owner_snap = repo.store.find_snapshot("owner", "a")
    sharer = repo.store.find_snapshot("sharer", "b")
    sharer.data_ref = owner_snap.snapshot_id
    repo.store.put_snapshot(sharer)
    plan = replay.gc.plan(older_than_days=30)
    entry = next(s for s in plan.snapshots if s["snapshot_id"] == owner_snap.snapshot_id)
    assert entry["delete_data"] is False and entry["shared_with"] == [sharer.snapshot_id]


def test_orphans_detected(replay):
    replay.repo.backend.write_bytes("snapshots/snap_orphan/data/x.parquet", b"junk")
    orphans = replay.gc.find_orphans(min_age_s=0)
    assert orphans[0]["path"] == "snapshots/snap_orphan" and orphans[0]["reason"] == "no metadata row"


def test_commits_are_content_addressed_and_verifiable(replay):
    make_run(replay.repo, "r1", tables={"out": TABLE})
    c1 = replay.commit("r1", "first")
    assert len(c1.id) == 64 and replay.commits.verify(c1.id, deep=True) == (True, [])
    make_run(replay.repo, "r2", tables={"out": TABLE})
    c2 = replay.commit("r2", "second")
    assert c2.parents == [c1.id]
    assert [c.commit_id for c in replay.commits.log(c2.id)] == [c2.id, c1.id]
    snap = replay.snapshot("r1", "out")
    open(replay.repo.backend.local_path(f"{snap.info.location}/data/part-00000.parquet"), "ab").write(b"x")
    ok, problems = replay.commits.verify(c1.id, deep=True)
    assert not ok and any("size mismatch" in p for p in problems)


def test_commit_requires_finished_run(replay):
    from wisen_sparkreplay.models import RunInfo
    from wisen_sparkreplay.utils.timeutil import now_iso

    replay.repo.store.insert_run(RunInfo(run_id="active", pipeline="p", status=RunStatus.CREATED, created_at=now_iso()))
    with pytest.raises(Exception, match="still created"):
        replay.commit("active", "x")


def test_dataset_versions(replay):
    from wisen_sparkreplay.datasets import register_version

    make_run(replay.repo, "r1", tables={"out": TABLE})
    make_run(replay.repo, "r2", tables={"out": TABLE})
    for rid in ("r1", "r2"):
        register_version(replay.repo, "summary", replay.repo.store.find_snapshot(rid, "out"), pipeline="etl")
    ds = replay.datasets.get("summary")
    assert [v.version for v in ds.versions()] == ["v1", "v2"] and ds.version("v2").parent_version == "v1"
    assert ds.latest().data["run_id"] == "r2"
    snap = replay.repo.store.find_snapshot("r1", "out")
    snap.status = SnapshotStatus.EXPIRED
    replay.repo.store.put_snapshot(snap)
    assert [v.version for v in ds.stale_versions()] == ["v1"]
