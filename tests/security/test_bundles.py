import zipfile

import pyarrow as pa
import pytest

from helpers import make_run
from wisen_sparkreplay.exceptions import PolicyViolationError, UnsafeArchiveError

TABLE = pa.table({"id": [1, 2], "email": ["a@x", "b@x"]})


def test_bundle_roundtrip_and_replayability_flag(replay, tmp_path):
    make_run(replay.repo, "r1", tables={"out": pa.table({"id": [1, 2]})})
    meta = replay.export_bundle("r1", tmp_path / "a.sparkreplay", include_snapshots=False)
    assert meta.replayable is False and "no snapshot data included" in meta.data["replayability_reasons"]
    info = replay.verify_bundle(tmp_path / "a.sparkreplay")
    assert info.ok, info.problems
    full = replay.export_bundle("r1", tmp_path / "b.sparkreplay", include_snapshots=True)
    assert full.replayable is False  # the source step is neither captured nor replayable
    new = replay.import_bundle(tmp_path / "b.sparkreplay", run_id="imported_r1")
    assert replay.repo.store.get_run(new).kind.value == "imported"
    assert replay.snapshot(new, "out").verify().ok
    with pytest.raises(Exception, match="already exists"):
        replay.import_bundle(tmp_path / "b.sparkreplay", run_id="imported_r1")


def test_sensitive_snapshot_export_refused(repo_dir, tmp_path):
    from wisen_sparkreplay import SparkReplay

    r = SparkReplay(repository=repo_dir, config={"privacy": {"sensitive_columns": ["email"]}})
    make_run(r.repo, "r1", tables={"out": TABLE})
    with pytest.raises(PolicyViolationError):
        r.export_bundle("r1", tmp_path / "x.sparkreplay", include_snapshots=True)
    r.close()


def test_tampered_bundle_fails_verification(replay, tmp_path):
    make_run(replay.repo, "r1", tables={"out": pa.table({"id": [1]})})
    path = tmp_path / "a.sparkreplay"
    replay.export_bundle("r1", path)
    out = tmp_path / "t.sparkreplay"
    with zipfile.ZipFile(path) as zin, zipfile.ZipFile(out, "w") as zout:
        for item in zin.infolist():
            data = zin.read(item.filename)
            if item.filename == "run/manifest.json":
                data = data.replace(b'"etl"', b'"evil"')
            zout.writestr(item, data)
    info = replay.verify_bundle(out)
    assert not info.ok and any("manifest.json" in p for p in info.problems)
    with pytest.raises(UnsafeArchiveError):
        replay.import_bundle(out)


@pytest.mark.parametrize("name", ["../evil.json", "/abs.json", "a/../../evil"])
def test_traversal_members_rejected(tmp_path, name, replay):
    path = tmp_path / "evil.sparkreplay"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("bundle.json", "{}")
        zf.writestr(name, "x")
    with pytest.raises(UnsafeArchiveError):
        replay.inspect_bundle(path)


def test_symlink_member_rejected(tmp_path, replay):
    path = tmp_path / "link.sparkreplay"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("bundle.json", "{}")
        info = zipfile.ZipInfo("run/link")
        info.external_attr = 0o120777 << 16
        zf.writestr(info, "/etc/passwd")
    with pytest.raises(UnsafeArchiveError, match="symbolic link"):
        replay.inspect_bundle(path)


def test_not_a_zip(tmp_path, replay):
    p = tmp_path / "x.sparkreplay"
    p.write_text("hello")
    with pytest.raises(UnsafeArchiveError):
        replay.inspect_bundle(p)
