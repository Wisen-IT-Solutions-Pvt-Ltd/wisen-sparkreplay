"""Compare snapshots offline with DuckDB (no JVM). Run 08 first."""

from _common import OUT

from wisen_sparkreplay import SparkReplay

replay = SparkReplay(repository=OUT / "08", create=False)
d = replay.diff("run_001/customer_summary", "run_002/customer_summary", keys=["country"], engine="duckdb")
d.summary()
print(d.as_dict()["exactness"])
