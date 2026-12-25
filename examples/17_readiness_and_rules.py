"""Explainable replay readiness and diagnostic rules. Run 03 first."""

from _common import OUT

from wisen_sparkreplay import SparkReplay

replay = SparkReplay(repository=OUT / "03", create=False)
replay.readiness("run_2026_001").show()
for f in replay.diagnose("run_2026_001").findings:
    print(f.severity.value, f.rule_id, f.message)
