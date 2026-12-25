"""Inspect history, graph, timeline and snapshots without Spark (run 01 first)."""

from _common import OUT

from wisen_sparkreplay import SparkReplay

replay = SparkReplay(repository=OUT / "01", create=False)  # no Spark session
graph = replay.graph("run_001")
print(graph.to_mermaid())
for e in replay.timeline("run_001").entries(category="snapshot"):
    print(e.seq, e.kind, e.summary)
snap = replay.snapshot(run_id="run_001", name="customer_summary")
print(snap.schema())
snap.preview(limit=5).show()
print(snap.profile()["rows"], "rows (from Parquet footers)")
print("integrity ok:", snap.verify().ok)
