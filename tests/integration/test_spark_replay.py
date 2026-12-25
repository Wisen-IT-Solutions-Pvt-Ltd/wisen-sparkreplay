"""End-to-end tests against a local Spark session."""

from __future__ import annotations

import pytest

from wisen_sparkreplay import SparkReplay, expr
from wisen_sparkreplay.exceptions import BudgetExceededError, SnapshotError
from wisen_sparkreplay.models import Outcome, RunStatus, SnapshotKind

pytestmark = pytest.mark.spark

ROWS = [
    (1, "  Ann ", "IN", True, 10.0),
    (2, "Bob", "US", False, 20.0),
    (3, "Cy", "IN", True, None),
    (4, "Dee", "US", True, 5.5),
]
COLS = ["id", "name", "country", "active", "amount"]


def customers(spark):
    return spark.createDataFrame(ROWS, COLS)


def record_basic(r, spark, run_id="run_001", *, checkpoint=False):
    @r.register_function(name="normalize", version="1.0.0", deterministic=True)
    def normalize(df):
        return df.withColumn("name", expr("lower(trim(name))").to_column())

    with r.record("customer_etl", run_id=run_id) as run:
        src = run.track(customers(spark), name="customers", snapshot=True)
        active = src.filter("active = true").named("active_customers")
        if checkpoint:
            run.checkpoint(active, "active_checkpoint")
        norm = active.transform(normalize).named("normalized")
        summary = (
            norm.groupBy("country").agg(expr("count(*) AS n"), expr("sum(amount) AS total")).named("country_summary")
        )
        run.snapshot(summary, "country_summary")
        assert summary.count() == 2
    return run


def test_record_snapshot_replay_validate(sreplay, spark):
    run = record_basic(sreplay, spark)
    info = sreplay.repo.store.get_run(run.id)
    assert info.status == RunStatus.COMPLETED and info.manifest_hash and info.environment_hash
    # the in-memory source cannot be re-read; it is replayed from its captured snapshot
    assert info.coverage["replayable_nodes"] == info.coverage["nodes"] - 1
    assert info.coverage["sources_by_reproducibility"] == {"immutable_captured_snapshot": 1}
    snap = sreplay.snapshot("run_001", "country_summary")
    assert snap.info.row_count == 2 and snap.info.row_count_source == "parquet_footer"
    assert snap.verify().ok
    restored = snap.load(spark)
    assert sorted(r.country for r in restored.collect()) == ["IN", "US"]
    actions = sreplay.repo.store.list_actions(run.id)
    assert actions[0].op == "count" and actions[0].job_ids and actions[0].result_meta["value"] == 2
    res = sreplay.replay("run_001", mode="strict", validate=True)
    assert res.status == "completed", res.errors
    assert [s["strategy"] for s in res.steps] == ["load_captured_input", "recompute", "recompute", "recompute"]
    assert res.validation.outcome == Outcome.PASSED
    assert res.validation.classification == "exact match under the declared comparison policy"
    rep_nodes = {n.name: n for n in sreplay.repo.store.get_nodes(res.run_id)}
    assert rep_nodes["country_summary"].labels["provenance"] == "recomputed"
    assert sreplay.repo.store.get_run(res.run_id).parent_run == "run_001"
    assert sreplay.readiness("run_001").observed == 100.0


def test_metadata_mode_starts_no_spark_job(sreplay, spark):
    sc = spark.sparkContext
    sc.setJobGroup("probe-metadata", "probe")
    with sreplay.record("meta", level="metadata") as run:
        src = run.track(customers(spark), name="src")
        out = src.filter("active").select("id", "country").named("out")
        snap = run.snapshot(out, "out")
    jobs = sc.statusTracker().getJobIdsForGroup("probe-metadata")
    sc.setLocalProperty("spark.jobGroup.id", None)
    assert list(jobs) == []
    assert snap.kind == SnapshotKind.SCHEMA and "downgraded" in snap.notes[0]
    assert sreplay.repo.store.get_run(run.id).status == RunStatus.COMPLETED


def test_column_objects_block_strict_replay_but_snapshot_allows_compatible(sreplay, spark):
    from pyspark.sql import functions as F

    with sreplay.record("cols", run_id="cols_1") as run:
        src = run.track(customers(spark), name="src", snapshot=True)
        out = src.withColumn("flag", F.col("amount") > 6).named("flagged")
        run.snapshot(out, "flagged")
    node = sreplay.repo.store.get_node("cols_1", "flagged")
    assert not node.replay.replayable and "no lossless serialization" in node.replay.reasons[0]
    strict = sreplay.replay("cols_1", mode="strict")
    assert strict.status == "unsupported" and strict.plan.blocked
    compat = sreplay.replay("cols_1", mode="compatible", validate=True)
    assert compat.status == "completed" and compat.reused_targets == ["flagged"]
    # a target reused from history is never evidence of reproduction
    assert compat.validation.outcome == Outcome.INCONCLUSIVE
    assert any(c.outcome == Outcome.NOT_EXECUTED and "reused" in c.evidence[0] for c in compat.validation.checks)


def test_selective_replay_reuses_upstream_checkpoint(sreplay, spark):
    record_basic(sreplay, spark, checkpoint=True)
    res = sreplay.replay("run_001", from_transformation="normalized", reuse_snapshots=True, validate=True)
    strategies = {s["name"]: s["strategy"] for s in res.steps}
    assert strategies["active_customers"] == "reuse_snapshot"
    assert strategies["normalized"] == "recompute" and strategies["country_summary"] == "recompute"
    assert "customers" not in strategies  # not needed: the checkpoint covers it
    assert res.validation.outcome == Outcome.PASSED, [
        c.as_dict() for c in res.validation.checks if c.outcome != Outcome.PASSED
    ]
    plan = sreplay.plan_replay("run_001", from_transformation="active_customers", to_transformation="normalized")
    assert plan.targets == ["normalized"]


def test_mutable_source_never_silently_reread(sreplay, spark, tmp_path):
    path = str(tmp_path / "in.parquet")
    customers(spark).write.parquet(path)
    with sreplay.record("files", run_id="files_1") as run:
        src = run.source("customers", format="parquet", path=path)
        out = src.filter("active").named("active")
        run.snapshot(out, "active")
    src_info = sreplay.repo.store.list_sources("files_1")[0]
    assert src_info.reproducibility.value == "mutable_source" and src_info.files
    strict = sreplay.replay("files_1", mode="strict", reuse_snapshots=False)
    assert strict.status == "unsupported"
    assert any("mutable source" in b for b in strict.plan.blocked)
    compat = sreplay.replay("files_1", mode="compatible", reuse_snapshots=False, allow_source_reread=True)
    assert compat.status == "requires_approval"
    approved = sreplay.replay(
        "files_1", mode="compatible", reuse_snapshots=False, allow_source_reread=True, approved=True, validate=True
    )
    assert approved.status == "completed"
    assert any("re-read" in d for d in approved.deviations)
    assert approved.validation.outcome == Outcome.INCONCLUSIVE  # inputs were not the recorded data
    # change the files: compatible mode refuses, the rule flags it
    spark.createDataFrame([(9, "Z", "XX", True, 1.0)], COLS).write.mode("append").parquet(path)
    assert (
        sreplay.replay(
            "files_1", mode="compatible", reuse_snapshots=False, allow_source_reread=True, approved=True
        ).status
        == "unsupported"
    )
    assert "SRC002" in {f.rule_id for f in sreplay.diagnose("files_1").findings}


def test_branch_override_is_isolated_and_detected(sreplay, spark):
    record_basic(sreplay, spark)
    before = sreplay.snapshot("run_001", "country_summary").info.content_hash
    branch = sreplay.branch("experiment/upper", from_run="run_001", from_transformation="normalized")

    def upper(df):
        from pyspark.sql import functions as F

        return df.withColumn("amount", F.col("amount") * 2)

    res = branch.replay(overrides={"normalized": upper}, validate=True)
    assert res.status == "completed" and sreplay.repo.store.get_run(res.run_id).branch == "experiment/upper"
    assert res.validation.outcome == Outcome.FAILED
    assert sreplay.snapshot("run_001", "country_summary").info.content_hash == before
    assert sreplay.snapshot("run_001", "country_summary").verify().ok
    assert sreplay.branches.get("experiment/upper").head_run == res.run_id
    cmp = branch.compare(sreplay.branches.create("control", from_run="run_001"))
    assert cmp.behavioral["outputs"]


def test_external_writes_are_recorded_never_replayed(sreplay, spark, tmp_path):
    out_dir = tmp_path / "prod_output"
    with sreplay.record("writer", run_id="w1") as run:
        src = run.track(customers(spark), name="src", snapshot=True)
        out = src.filter("active").named("out")
        out.write.mode("overwrite").parquet(str(out_dir))
    action = [a for a in sreplay.repo.store.list_actions("w1") if a.op.startswith("write.")][0]
    assert action.side_effect.value == "external_write" and action.write_mode == "overwrite"
    mtime = max(p.stat().st_mtime for p in out_dir.iterdir())
    res = sreplay.replay("w1", replay_writes="isolated")
    assert res.status == "completed" and res.skipped_side_effects == []
    assert any(s.name.startswith("output__") for s in sreplay.repo.store.list_snapshots(res.run_id))
    assert max(p.stat().st_mtime for p in out_dir.iterdir()) == mtime
    res2 = sreplay.replay("w1")
    assert res2.skipped_side_effects and res2.skipped_side_effects[0]["plan"] == "not re-executed"


def test_failed_run_and_recovery_from_checkpoint(sreplay, spark):
    @sreplay.register_function(name="explode_on_us", version="1.0.0")
    def boom(df):
        from pyspark.sql import functions as F

        return df.withColumn("x", F.when(F.col("country") == "US", F.raise_error("boom")).otherwise(F.lit(1)))

    with pytest.raises(Exception), sreplay.record("fragile", run_id="fail_1") as run:  # noqa: B017 - the pipeline error propagates
        src = run.track(customers(spark), name="src", snapshot=True)
        active = src.filter("active").named("active")
        run.checkpoint(active, "active_ckpt")
        bad = run.apply("explode_on_us", active, name="enriched")
        run.snapshot(bad, "enriched")
    info = sreplay.repo.store.get_run("fail_1")
    assert info.status == RunStatus.FAILED and info.failure_signature
    plan = sreplay.create_recovery_plan("fail_1")
    assert plan.targets == ["enriched"] and [p.snapshot_name for p in plan.recovery_points][-1] == "active_ckpt"
    assert plan.replay_plan.step("active").strategy == "reuse_snapshot"

    def fixed(df):
        from pyspark.sql import functions as F

        return df.withColumn("x", F.lit(1))

    with pytest.raises(Exception, match="approved"):
        sreplay.recover(plan)
    res = sreplay.recover(plan, approved=True, corrected={"enriched": fixed})
    assert res.status == "completed", res.errors
    assert sreplay.repo.store.get_run(res.run_id).kind.value == "recovery"
    assert sreplay.snapshot(res.run_id, "enriched").info.row_count == 3


def test_sql_and_udf_replay(sreplay, spark):
    sreplay.register_udf(lambda s: (s or "").strip().upper(), name="clean_name", return_type="string")
    with sreplay.record("sql_etl", run_id="sql_1") as run:
        src = run.track(customers(spark), name="src", snapshot=True)
        src.createOrReplaceTempView("customers")
        out = run.sql("SELECT country, clean_name(name) AS nm FROM customers WHERE active", name="names")
        run.snapshot(out, "names")
    node = sreplay.repo.store.get_node("sql_1", "names")
    assert node.op == "sql" and node.replay.replayable
    res = sreplay.replay("sql_1", validate=True)
    assert res.status == "completed", res.errors
    assert res.validation.outcome == Outcome.PASSED
    # a fresh process without the UDF registered: the step fails at replay time, never silently
    other = SparkReplay(spark=spark, repository=sreplay.repo.path)
    res2 = other.replay("sql_1")
    assert res2.status in ("failed", "partial", "unsupported")
    other.close()


def test_modifying_sql_is_recorded_not_replayed(sreplay, spark):
    with sreplay.record("ddl", run_id="ddl_1") as run:
        run.track(customers(spark), name="src").createOrReplaceTempView("c")
        run.sql("CREATE OR REPLACE TEMPORARY VIEW c2 AS SELECT * FROM c", name="make_view")
    node = sreplay.repo.store.get_node("ddl_1", "make_view")
    assert not node.replay.replayable
    assert any(a.side_effect.value == "catalog_write" for a in sreplay.repo.store.list_actions("ddl_1"))


def test_breakpoints_and_predicates(sreplay, spark):
    @sreplay.register_predicate("has_us")
    def has_us(df):
        return df.filter("country = 'US'").count() > 0

    hits = []
    with sreplay.debug_session("bp_etl") as debug:
        debug.breakpoint(transformation="active", position="after", snapshot=True, handler=hits.append)
        debug.breakpoint(transformation="active", position="before", condition="has_us")
        with sreplay.record("bp_etl", run_id="bp_1") as run:
            src = run.track(customers(spark), name="src")
            src.filter("active").named("active")
    assert len(debug.hits) == 2 and hits[0].snapshot is not None
    assert hits[0].preview(1)
    assert not sreplay.breakpoints.list()  # removed when the debug session ends
    kinds = [e.kind for e in sreplay.timeline("bp_1").events]
    assert kinds.count("breakpoint.hit") == 2


def test_determinism_findings_and_recorded_parameters(sreplay, spark):
    with sreplay.record("rnd", run_id="rnd_1") as run:
        seed = run.seed()
        when = run.now()
        src = run.track(customers(spark), name="src", snapshot=True)
        a = src.withColumn("r", expr("rand()")).named("noisy")
        b = src.withColumn("r", expr(f"rand({seed})")).limit(2).named("limited")
        run.snapshot(a, "noisy")
        run.snapshot(b, "limited")
    rep = sreplay.analyze_determinism("rnd_1")
    by_id = {f.id: f for f in rep.findings}
    assert by_id["DET-RAND-UNSEEDED"].classification == "detected" and by_id["DET-RAND-UNSEEDED"].affects_outputs == [
        "noisy"
    ]
    assert by_id["DET-RAND-SEEDED"].classification == "controlled"
    assert by_id["DET-LIMIT-UNORDERED"].classification == "detected"
    assert "DET-RECORDED-PARAMETER" in by_id
    assert sreplay.repo.store.get_run("rnd_1").params["seed:seed"] == seed
    assert when.tzinfo is not None
    res = sreplay.replay("rnd_1", targets=["limited"], validate=True)
    assert res.status == "completed"


def test_streaming_capture_and_isolated_batch_replay(sreplay, spark, tmp_path):
    inp = tmp_path / "stream_in"
    customers(spark).write.parquet(str(inp))
    schema = customers(spark).schema
    processed = []

    @sreplay.register_function(name="active_only", version="1.0.0", deterministic=True)
    def active_only(df):
        return df.filter("active")

    rec = sreplay.streaming.recorder("orders_stream", capture_inputs=True)
    rec.attach(spark)
    q = (
        spark.readStream.schema(schema)
        .parquet(str(inp))
        .writeStream.foreachBatch(rec.wrap(lambda df, bid: processed.append(df.count())))
        .option("checkpointLocation", str(tmp_path / "ckpt"))
        .trigger(availableNow=True)
        .start()
    )
    q.awaitTermination(120)
    rec.close()
    batches = sreplay.streaming.batches("orders_stream")
    assert batches and batches[0]["snapshot_id"] and processed == [4]
    res = sreplay.streaming.replay_batch(
        query_id="orders_stream", batch_id=batches[0]["batch_id"], function="active_only"
    )
    assert res.status == "completed" and res.rows == 3
    assert "stateless transformation replay" in res.classification
    assert any("state stores are not restored" in x for x in res.limitations)


def test_dedup_and_budgets(spark, tmp_path):
    # deduplicated snapshots share files and do not consume the count budget
    r = SparkReplay(spark=spark, repository=tmp_path / "r", config={"snapshots": {"max_snapshot_count": 2}})
    df = customers(spark).coalesce(1)
    with r.record("dedup", run_id="d1") as run:
        t = run.track(df, name="src")
        a = run.snapshot(t, "copy_a")
        b = run.snapshot(t.select("*").named("same"), "copy_b")
        run.snapshot(t.filter("id > 1").named("third"), "copy_c")
        with pytest.raises(BudgetExceededError):
            run.snapshot(t.filter("id > 2").named("fourth"), "copy_d")
    assert b.data_ref == a.snapshot_id and any("deduplicated" in n for n in b.notes)
    assert r.storage_usage()["deduplicated_bytes_saved"] == b.bytes
    assert r.repo.store.get_run("d1").status == RunStatus.PARTIALLY_RECORDED
    assert r.snapshot("d1", "copy_b").load(spark).count() == 4
    r.close()


def test_snapshot_failure_is_recorded(sreplay, spark, monkeypatch):
    with sreplay.record("broken", run_id="b1") as run:
        t = run.track(customers(spark), name="src")
        monkeypatch.setattr(sreplay.repo.backend, "list_files", lambda rel: (_ for _ in ()).throw(OSError("disk gone")))
        with pytest.raises(SnapshotError):
            run.snapshot(t, "x")
        monkeypatch.undo()
    snap = sreplay.repo.store.find_snapshot("b1", "x")
    assert snap.status.value == "failed" and "disk gone" in snap.error


def test_ci_regression_with_current_pipeline(sreplay, spark):
    record_basic(sreplay, spark)
    sreplay.tag(run_id="run_001", name="production-baseline-v1", kind="baseline")

    def current_pipeline(run, inputs):
        src = inputs["customers"]
        out = (
            src.filter("active = true")
            .groupBy("country")
            .agg(expr("count(*) AS n"), expr("sum(amount) AS total"))
            .named("country_summary")
        )
        run.snapshot(out, "country_summary")

    baseline = sreplay.resolve("production-baseline-v1")
    candidate = sreplay.replay(baseline, pipeline=current_pipeline)
    assert candidate.status == "completed", candidate.errors
    validation = sreplay.validate(original=baseline, replayed=candidate, policy={"keys": ["country"]})
    # the current code skips name normalization, but names are not part of this output: equivalent
    assert validation.outcome == Outcome.PASSED
    from wisen_sparkreplay.cicd import run_gate

    gate = run_gate(
        sreplay, baseline="production-baseline-v1", candidate=candidate.run_id, policy={"keys": ["country"]}
    )
    assert gate.exit_code in (0, 2) and "<testsuites>" in gate.junit_xml()


def test_compare_and_diff_spark(sreplay, spark):
    record_basic(sreplay, spark, run_id="a1")
    res = sreplay.replay("a1")
    cmp = sreplay.compare("a1", res.run_id)
    out = {o["name"]: o for o in cmp.behavioral["outputs"]}
    assert out["country_summary"]["rows"] == [2, 2]
    d = sreplay.diff("a1/country_summary", f"{res.run_id}/country_summary", keys=["country"])
    assert d.engine == "spark" and d.equal is True
    df_diff = sreplay.diff(customers(spark), customers(spark).filter("id < 4"))
    assert df_diff.only_left == 1 and df_diff.only_right == 0


def test_debugger_recompute_and_environment(sreplay, spark):
    record_basic(sreplay, spark)
    dbg = sreplay.debug("run_001")
    assert dbg.goto("active_customers").kind == "schema_only"
    dbg.recompute()
    assert dbg.state().kind == "recomputed"
    assert dbg.goto("country_summary").kind == "captured"
    env = sreplay.environment("run_001")
    assert env.manifest.get("spark.version") == spark.version
    assert not [d for d in env.compare_current().differences if d.category in ("spark", "runtime")]


def test_bundle_with_snapshots_is_replayable_after_import(sreplay, spark, tmp_path):
    record_basic(sreplay, spark)
    b = sreplay.export_bundle("run_001", tmp_path / "x.sparkreplay", include_snapshots=True)
    assert b.replayable, b.data["replayability_reasons"]
    other = SparkReplay(spark=spark, repository=tmp_path / "other")
    rid = other.import_bundle(tmp_path / "x.sparkreplay")
    other.registry = sreplay.registry
    res = other.replay(rid, mode="compatible", validate=True)
    assert res.status == "completed", res.errors
    assert res.validation.outcome == Outcome.PASSED, [
        c.as_dict() for c in res.validation.checks if c.outcome != Outcome.PASSED
    ]
    other.close()


def test_repository_path_with_spaces_and_empty_dataframe(spark, tmp_path):
    repo = tmp_path / "dir with spaces" / "repo"
    r = SparkReplay(spark=spark, repository=repo)
    with r.record("spaces", run_id="s1") as run:
        t = run.track(customers(spark), name="src")
        full = run.snapshot(t, "full")
        empty = run.snapshot(t.filter("id < 0").named("none"), "empty")
    assert full.file_count >= 1 and full.row_count == 4
    assert all(str(repo) in str(r.repo.backend.local_path(f)) for f in r.snapshots.data_files(full))
    assert empty.row_count == 0
    assert r.snapshot("s1", "empty").load(spark).count() == 0
    assert not (tmp_path / "dir%20with%20spaces").exists()
    r.close()


def test_snapshot_kinds_fingerprint_statistics_and_masked_samples(spark, tmp_path):
    r = SparkReplay(spark=spark, repository=tmp_path / "r", config={"privacy": {"sensitive_columns": ["name"]}})
    for rid in ("k1", "k2"):
        with r.record("kinds", run_id=rid) as run:
            t = run.track(
                customers(spark).coalesce(1), name="src", snapshot=True
            )  # captured: inputs provably identical
            fp = run.snapshot(t, "fp", kind="fingerprint")
            st = run.snapshot(t, "stats", kind="statistics")
            sm = run.snapshot(t, "sample", kind="sample", sample_rows=2)
            run.snapshot(t.orderBy("id").named("ordered"), "full", fingerprint=True)
    assert fp.fingerprint["rows"] == 4 and fp.fingerprint["probabilistic"]
    assert st.statistics["columns"]["amount"]["nulls"] == 1 and st.statistics["columns"]["id"]["max"] == 4
    assert sm.capability.value == "none" and sm.masked_columns == ["name"] and sm.row_count == 2
    assert all(row["name"] != "Ann" for row in r.snapshot("k1", "sample").preview().rows)
    d = r.diff("k1/full", "k2/full", mode="fingerprint")
    assert d.fingerprint_match is True and d.exactness == "probabilistic"
    v = r.validate("k1", "k2", policy={"rows": "fingerprint", "snapshots": ["fp", "full"]})
    assert v.outcome == Outcome.PASSED
    # a statistics snapshot has no fingerprint: comparing it is inconclusive, never a pass
    assert r.validate("k1", "k2", policy={"rows": "fingerprint"}).outcome == Outcome.INCONCLUSIVE
    r.close()


def test_full_level_auto_snapshots_within_budget(spark, tmp_path):
    r = SparkReplay(
        spark=spark,
        repository=tmp_path / "r",
        config={"recording": {"mode": "full"}, "snapshots": {"strategy": "named", "max_snapshot_count": 2}},
    )
    with r.record("auto", run_id="a1") as run:
        t = run.track(customers(spark), name="src")
        a = t.filter("active").named("active")
        a.select("id").named("ids")
        a.select("country").named("countries")
    auto = [s for s in r.repo.store.list_snapshots("a1") if s.role.value == "auto"]
    assert sum(1 for s in auto if s.status.value == "complete") == 2
    assert any(s.status.value == "skipped" for s in auto)
    assert r.repo.store.get_run("a1").status == RunStatus.COMPLETED
    assert any("budget" in n for n in r.repo.store.get_run("a1").coverage["budget_notes"])
    r.close()


def test_cli_replay_with_spark_master(sreplay, spark, monkeypatch):
    from typer.testing import CliRunner

    from wisen_sparkreplay.cli import S, app

    record_basic(sreplay, spark)
    S._replay = sreplay  # reuse the test session instead of starting another
    res = CliRunner().invoke(
        app,
        ["--repo", str(sreplay.repo.path), "--spark-master", "local[2]", "replay", "run_001", "--approve"],
        catch_exceptions=False,
    )
    S._replay = None
    assert res.exit_code == 0, res.stdout
