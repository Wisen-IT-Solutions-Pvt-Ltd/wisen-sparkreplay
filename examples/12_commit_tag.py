"""Immutable commits and protected tags. Run 01 first."""

from _common import OUT

from wisen_sparkreplay import SparkReplay

replay = SparkReplay(repository=OUT / "01", create=False)
commit = replay.commit(run_id="run_001", message="Validated customer ETL baseline")
print(commit.id)
print(replay.commits.verify(commit.id, deep=True))
replay.tag(run_id="run_001", name="production-baseline-v1", kind="baseline", force=True)
print(replay.resolve("production-baseline-v1"))
try:
    replay.tag(run_id="run_001", name="production-baseline-v1")
except Exception as exc:  # moving a tag needs force=True
    print("protected:", exc)
