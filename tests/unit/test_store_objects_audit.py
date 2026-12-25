import pytest

from wisen_sparkreplay.exceptions import ImmutableArtifactError, IntegrityError, RepositoryError
from wisen_sparkreplay.models import RunInfo, RunStatus
from wisen_sparkreplay.repository import Repository
from wisen_sparkreplay.utils.timeutil import now_iso


def test_lifecycle_transitions_enforced(replay):
    store = replay.repo.store
    store.insert_run(RunInfo(run_id="r1", pipeline="p", status=RunStatus.CREATED, created_at=now_iso()))
    with pytest.raises(RepositoryError):
        store.transition("r1", RunStatus.REPLAY_COMPLETED)
    store.transition("r1", RunStatus.RECORDING)
    store.transition("r1", RunStatus.COMPLETED, reason="done")
    with pytest.raises(RepositoryError):
        store.transition("r1", RunStatus.RECORDING)
    assert [t.to_status for t in store.transitions("r1")] == [
        RunStatus.CREATED,
        RunStatus.RECORDING,
        RunStatus.COMPLETED,
    ]
    with pytest.raises(RepositoryError):
        store.insert_run(RunInfo(run_id="r1", pipeline="p", status=RunStatus.CREATED, created_at=now_iso()))


def test_object_store_content_addressed_and_verified(replay):
    objs = replay.repo.objects
    oid = objs.put_json({"a": 1, "b": [1, 2]})
    assert objs.put_json({"b": [1, 2], "a": 1}) == oid  # canonical
    assert objs.get_json(oid) == {"a": 1, "b": [1, 2]}
    big = objs.put_bytes(b"x" * 5000)  # compressed on disk
    path = replay.repo.backend.local_path(f"objects/{big[:2]}/{big[2:]}")
    raw = open(path, "rb").read()
    open(path, "wb").write(raw[:-1] + bytes([raw[-1] ^ 1]))
    with pytest.raises(IntegrityError):  # corrupted zstd frame
        objs.get_bytes(big)
    assert not objs.verify(big)


def test_object_tampering_detected(replay):
    objs = replay.repo.objects
    oid = objs.put_bytes(b"small")
    path = replay.repo.backend.local_path(f"objects/{oid[:2]}/{oid[2:]}")
    open(path, "wb").write(b"other")
    with pytest.raises(IntegrityError):
        objs.get_bytes(oid)


def test_tags_protected(replay):
    store = replay.repo.store
    store.set_ref("tag", "t", "run", "a")
    with pytest.raises(ImmutableArtifactError):
        store.set_ref("tag", "t", "run", "b")
    store.set_ref("tag", "t", "run", "b", force=True)
    hist = store.ref_history("tag", "t")
    assert [h["new_target"] for h in hist] == ["a", "b"]


def test_audit_chain_detects_edits(replay):
    log = replay.repo.audit
    for i in range(3):
        log.append("x", details={"i": i, "password": "p"})
    ok, problems = log.verify()
    assert ok, problems
    assert all("p" != r.details.get("password") for r in log.records(action="x"))
    replay.repo.db.execute("UPDATE audit SET details_json='{}' WHERE seq=(SELECT MAX(seq) FROM audit)")
    ok, problems = log.verify()
    assert not ok and "modified" in problems[0]


def test_reopen_requires_marker(tmp_path):
    with pytest.raises(RepositoryError):
        Repository.open(tmp_path / "missing")
    Repository.init(tmp_path / "r").close()
    Repository.open(tmp_path / "r").close()
    assert (tmp_path / "r" / "policy.yaml").exists()


def test_resolve_references(replay):
    from helpers import make_run

    make_run(replay.repo, "run_20260101_aaa")
    make_run(replay.repo, "run_20260102_bbb")
    assert replay.resolve("run_20260101") == "run_20260101_aaa"
    replay.tag(run_id="run_20260102_bbb", name="prod")
    assert replay.resolve("prod") == "run_20260102_bbb"
    assert replay.resolve("latest:etl") in ("run_20260102_bbb", "run_20260101_aaa")
    with pytest.raises(Exception, match="matches several"):
        replay.resolve("run_2026010")
