import pyarrow as pa

from helpers import make_run
from wisen_sparkreplay.rules import default_registry
from wisen_sparkreplay.search import search, similar_runs


def test_rule_catalog_metadata_complete_and_unique():
    reg = default_registry()
    assert len(reg) >= 150
    ids = [r.id for r in reg]
    assert len(ids) == len(set(ids))
    for r in reg:
        d = r.describe()
        assert d["description"] and d["replay_impact"] and d["remediation"] and d["requires"], r.id
    assert set(reg.categories()) >= {
        "recording",
        "snapshots",
        "sources",
        "transformations",
        "side_effects",
        "determinism",
        "environment",
        "configuration",
        "schema",
        "streaming",
        "storage",
        "integrity",
    }


def test_rules_report_missing_evidence_instead_of_passing(replay):
    make_run(replay.repo, "r1", tables={"out": pa.table({"id": [1]})})
    rep = replay.diagnose("r1")
    assert "ENV001" in rep.not_evaluated and "missing evidence" in rep.not_evaluated["ENV001"]
    ids = {f.rule_id for f in rep.findings}
    assert "REC013" in ids  # no environment manifest in this synthetic run
    assert not rep.errors


def test_search_and_similarity(replay):
    make_run(replay.repo, "r1", pipeline="customer_etl", tables={"orders_summary": pa.table({"id": [1]})})
    make_run(replay.repo, "r2", pipeline="other", tables={"x": pa.table({"id": [1]})})
    from wisen_sparkreplay.search import index_run

    for rid in ("r1", "r2"):
        index_run(replay.repo, replay.repo.store.get_run(rid))
    assert [h.run.run_id for h in search(replay.repo, "orders_summary")] == ["r1"]
    assert [h.run.run_id for h in search(replay.repo, "", pipeline="other")] == ["r2"]
    sims = dict(similar_runs(replay.repo, "r1"))
    assert 0 < sims["r2"] < 1


def test_readiness_scores_are_capped_without_evidence(replay):
    make_run(replay.repo, "r1", tables={"out": pa.table({"id": [1]})})
    rep = replay.readiness("r1")
    d = rep.as_dict()
    assert d["observed_replay_fidelity"] is None and "not calibrated" in d["note"]
    assert d["replay_readiness"] < 100 and rep.readiness_cap
    assert rep.categories["environment"].score is None
