"""Environment manifest, drift against the current environment, reproduction candidates."""

from _common import OUT, spark_session

from wisen_sparkreplay import SparkReplay

spark = spark_session()
replay = SparkReplay(spark=spark, repository=OUT / "01", create=False)
environment = replay.environment(run_id="run_001")
for k, v in list(environment.manifest.values.items())[:8]:
    print(f"{k:20} {v.value!s:24} {v.provenance.value}")
print([d.as_dict() for d in environment.compare_current().differences][:5])
environment.export(OUT / "environment.json")
print(environment.requirements().splitlines()[:4])
print(environment.dockerfile())
