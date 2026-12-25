"""CI regression: run current pipeline code on the baseline's captured inputs and gate on validation."""

from _common import customers, fresh_repo, spark_session

from wisen_sparkreplay import SparkReplay, expr
from wisen_sparkreplay.cicd import run_gate

spark = spark_session()
replay = SparkReplay(spark=spark, repository=fresh_repo("20"))
with replay.record("customer_etl", run_id="baseline_run") as run:
    src = run.track(customers(spark), name="customers", snapshot=True)
    run.snapshot(src.filter("active").groupBy("country").agg(expr("count(*) AS n")).named("summary"), "summary")
replay.tag(run_id="baseline_run", name="production-v1", kind="baseline")


def current_pipeline(run, inputs):
    out = inputs["customers"].filter("active = true").groupBy("country").agg(expr("count(*) AS n")).named("summary")
    run.snapshot(out, "summary")


baseline = replay.resolve("production-v1")
candidate = replay.replay(baseline, pipeline=current_pipeline)
validation = replay.validate(original=baseline, replayed=candidate, policy={"keys": ["country"]})
validation.assert_equivalent()
gate = run_gate(replay, baseline="production-v1", candidate=candidate.run_id, policy={"keys": ["country"]})
print("exit code:", gate.exit_code, gate.reasons)
