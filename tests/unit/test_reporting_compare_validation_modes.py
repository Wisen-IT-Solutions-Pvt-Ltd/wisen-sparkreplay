import json

import pyarrow as pa
import yaml

from helpers import make_run
from wisen_sparkreplay.models import Outcome
from wisen_sparkreplay.reporting import FORMATS


def setup_runs(replay):
    make_run(replay.repo, "a", tables={"out": pa.table({"id": [1, 2, 3], "v": [1.0, 2.0, 3.0]})})
    make_run(replay.repo, "b", tables={"out": pa.table({"id": [1, 2, 3], "v": [1.0, 2.0, 4.0]})})


def test_all_report_formats(replay, tmp_path):
    setup_runs(replay)
    outputs = {fmt: replay.report("a", format=fmt, baseline="b") for fmt in FORMATS}
    assert json.loads(outputs["json"])["executive_summary"]["run_id"] == "a"
    assert yaml.safe_load(outputs["yaml"])["title"].startswith("wisen-sparkreplay report")
    assert "## 4. Transformation graph" in outputs["markdown"] and "```mermaid" in outputs["markdown"]
    assert outputs["csv"].startswith("severity,rule_id")
    assert outputs["junit"].startswith("<?xml") and "<testsuite" in outputs["junit"]
    html = outputs["html"]
    for _, title in __import__("wisen_sparkreplay.reporting", fromlist=["SECTIONS"]).SECTIONS:
        assert title in html
    assert "Data Engineering Course" in html and "pythontrainingcourses.com" in html


def test_report_escapes_html(replay):
    make_run(replay.repo, "x", tables={"out": pa.table({"id": [1]})})
    replay.repo.store.update_run("x", description="<script>alert(1)</script>")
    html = replay.report("x", format="html")
    assert "<script>alert(1)</script>" not in html and "&lt;script&gt;" in html


def test_compare_runs(replay, capsys):
    setup_runs(replay)
    cmp = replay.compare("a", "b")
    out = {o["name"]: o for o in cmp.behavioral["outputs"]}
    assert out["out"]["content"].startswith("not compared")
    cmp.show_changes()
    data = cmp.show_data_differences(keys=["id"], engine="duckdb")
    assert data["out"]["modified"] == 1
    same = replay.compare("a", "a")
    assert {o["content"] for o in same.behavioral["outputs"]} == {"byte-identical"}
    assert not same.has_changes and "has_changes" in same.as_dict()


def test_validation_modes(replay):
    setup_runs(replay)
    v = replay.validate("a", "b", policy={"engine": "duckdb"})
    assert v.outcome == Outcome.FAILED and v.classification in ("not reproduced", "partially reproduced")
    with __import__("pytest").raises(AssertionError):
        v.assert_equivalent()
    assert "<failure" in v.junit_xml()
    assert replay.validate("a", "b", policy={"rows": "count"}).outcome == Outcome.PASSED
    assert replay.validate("a", "b", policy={"rows": "count"}).classification == "statistically consistent"
    assert replay.validate("a", "b", policy={"rows": "fingerprint"}).outcome == Outcome.INCONCLUSIVE
    assert (
        replay.validate("a", "b", policy={"rows": "keyed"}).outcome == Outcome.INCONCLUSIVE
    )  # no keys -> unsupported check
    st = replay.validate("a", "b", policy={"rows": "statistical", "engine": "duckdb"})
    assert st.outcome == Outcome.FAILED
    tol = replay.validate("a", "b", policy={"keys": ["id"], "numeric_tolerance": 2.0, "engine": "duckdb"})
    assert tol.outcome == Outcome.PASSED and tol.classification == "equivalent within tolerance"
    none = replay.validate("a", "b", policy={"rows": "none"})
    assert none.outcome == Outcome.INCONCLUSIVE and none.classification == "not evaluated"
    assert replay.repo.store.get_run("b").validation_status == "inconclusive"


def test_debugger_offline(replay):
    setup_runs(replay)
    d = replay.debug("a")
    assert [s["kind"] for s in d.steps()] == ["unavailable", "captured"]
    d.goto("out")
    assert d.previous().step == "source" and d.next().step == "out"
    assert d.back().step == "source" and d.forward().step == "out"
    assert d.statistics()["rows"] == 3 and d.show(2).rows
    assert d.events() is not None and d.exceptions() == []
    assert d.compare_with_run("b")["data"]["modified"] if replay.spark else d.compare_with_run("b")
    res = d.bisect("out", lambda st: st["rows"] > 5)
    assert res["first_bad"] == "out"
    assert d.bisect("out", lambda st: True)["first_bad"] is None
