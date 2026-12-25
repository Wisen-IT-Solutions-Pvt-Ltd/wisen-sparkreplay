"""Reports in every format. Run 01 first."""

from _common import OUT

from wisen_sparkreplay import SparkReplay

replay = SparkReplay(repository=OUT / "01", create=False)
for fmt, ext in (
    ("html", "html"),
    ("json", "json"),
    ("yaml", "yaml"),
    ("markdown", "md"),
    ("csv", "csv"),
    ("text", "txt"),
    ("junit", "xml"),
):
    replay.report("run_001", format=fmt, path=OUT / "reports" / f"run_001.{ext}")
print(sorted(p.name for p in (OUT / "reports").iterdir()))
