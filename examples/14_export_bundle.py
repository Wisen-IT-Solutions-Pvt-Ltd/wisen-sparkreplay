"""Portable bundles: export, verify, import into another repository. Run 01 first."""

from _common import OUT, fresh_repo

from wisen_sparkreplay import SparkReplay

replay = SparkReplay(repository=OUT / "01", create=False)
meta = replay.export_bundle(
    run_id="run_001", path=OUT / "customer-etl.sparkreplay", include_snapshots=False, redact_sensitive=True
)
print("replayable without snapshots:", meta.replayable, meta.data["replayability_reasons"][:2])
full = replay.export_bundle(
    run_id="run_001",
    path=OUT / "customer-etl-full.sparkreplay",
    include_snapshots=True,
    redact_sensitive=False,
    overwrite=True,
)
print("with snapshots:", full.replayable)
print(replay.verify_bundle(OUT / "customer-etl-full.sparkreplay").ok)
other = SparkReplay(repository=fresh_repo("14_import"))
print("imported as", other.import_bundle(OUT / "customer-etl-full.sparkreplay"))
