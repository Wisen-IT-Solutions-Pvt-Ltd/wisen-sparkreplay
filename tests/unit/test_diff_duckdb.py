import pyarrow as pa
import pytest

from helpers import make_run

pytest.importorskip("duckdb")


def t(**cols):
    return pa.table(cols)


def mk(replay, left, right):
    make_run(replay.repo, "r_left", tables={"out": left})
    make_run(replay.repo, "r_right", tables={"out": right})


def test_equal_multisets_in_different_order(replay):
    mk(replay, t(id=[1, 2, 3], v=[1.0, 2.0, None]), t(id=[3, 1, 2], v=[None, 1.0, 2.0]))
    d = replay.diff("r_left/out", "r_right/out", engine="duckdb")
    assert d.equal is True and d.exactness == "exact" and d.left_rows == 3


def test_duplicates_count(replay):
    mk(replay, t(id=[1, 1, 2]), t(id=[1, 2, 2]))
    d = replay.diff("r_left/out", "r_right/out", engine="duckdb")
    assert d.equal is False
    assert d.only_left == 1 and d.only_right == 1 and d.duplicate_count_changes == 2


def test_nan_and_null_are_compared_safely(replay):
    mk(replay, t(x=[float("nan"), None, 1.0]), t(x=[None, float("nan"), 1.0]))
    assert replay.diff("r_left/out", "r_right/out", engine="duckdb").equal is True


def test_keyed_modified_and_missing(replay):
    mk(replay, t(id=[1, 2, 3], v=[10, 20, 30]), t(id=[1, 2, 4], v=[10, 21, 40]))
    d = replay.diff("r_left/out", "r_right/out", keys=["id"], engine="duckdb")
    assert (d.only_left, d.only_right, d.matched, d.modified) == (1, 1, 2, 1)
    assert d.column_changes == {"v": 1}
    sides = sorted(s["__side"] for s in d.samples)
    assert sides == ["left_only", "modified", "right_only"]


def test_ambiguous_keys_never_get_a_correspondence(replay):
    mk(replay, t(id=[1, 1, 2], v=[1, 2, 3]), t(id=[1, 1, 2], v=[2, 1, 3]))
    d = replay.diff("r_left/out", "r_right/out", keys=["id"], engine="duckdb")
    assert d.ambiguous_keys == {"left_groups": 1, "left_rows": 2, "right_groups": 1, "right_rows": 2}
    assert d.equal is True  # decided by the duplicate-aware multiset comparison
    assert any("duplicate keys" in n for n in d.notes)


def test_numeric_tolerance(replay):
    mk(replay, t(id=[1, 2], v=[1.0, 2.0]), t(id=[1, 2], v=[1.0 + 1e-9, 2.0]))
    assert replay.diff("r_left/out", "r_right/out", keys=["id"], engine="duckdb").equal is False
    d = replay.diff("r_left/out", "r_right/out", keys=["id"], engine="duckdb", numeric_tolerance=1e-6)
    assert d.equal is True and d.exactness == "within_tolerance"


def test_schema_change_reported(replay):
    mk(replay, t(id=[1], a=["x"]), t(id=[1], b=["x"]))
    d = replay.diff("r_left/out", "r_right/out", engine="duckdb")
    changes = {c["change"] for c in d.schema_changes}
    assert {"removed", "added"} <= changes and d.equal is False


def test_sensitive_values_masked_in_samples(repo_dir):
    from wisen_sparkreplay import SparkReplay

    r = SparkReplay(repository=repo_dir, config={"privacy": {"sensitive_columns": ["email"]}})
    make_run(r.repo, "a", tables={"out": t(id=[1], email=["a@x.com"])})
    make_run(r.repo, "b", tables={"out": t(id=[1], email=["b@x.com"])})
    d = r.diff("a/out", "b/out", keys=["id"], engine="duckdb")
    assert d.modified == 1 and "a@x.com" not in str(d.samples) and d.masked_columns == ["email"]
    r.close()


def test_statistics_distribution_changes(replay):
    mk(replay, t(v=[1.0, 2.0, 3.0]), t(v=[1.0, 2.0, 30.0]))
    d = replay.diff("r_left/out", "r_right/out", engine="duckdb")
    assert {c["metric"] for c in d.distribution_changes} >= {"max", "mean"}


def test_count_and_fingerprint_modes_do_not_claim_row_equality(replay):
    mk(replay, t(id=[1, 2]), t(id=[3, 4]))
    d = replay.diff("r_left/out", "r_right/out", mode="count")
    assert d.equal is None and d.left_rows == d.right_rows == 2
    f = replay.diff("r_left/out", "r_right/out", mode="fingerprint")
    assert f.fingerprint_match is None and f.exactness == "probabilistic"
