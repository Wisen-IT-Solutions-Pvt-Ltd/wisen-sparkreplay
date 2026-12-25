"""Overhead budgets for offline operations (no Spark). Run with: pytest -m performance."""

import time

import pyarrow as pa
import pytest

from helpers import make_run

pytestmark = pytest.mark.performance


def test_offline_operations_are_fast(replay):
    make_run(replay.repo, "r1", tables={f"t{i}": pa.table({"id": list(range(1000))}) for i in range(20)})
    t0 = time.perf_counter()
    replay.graph("r1").to_dict()
    replay.diagnose("r1")
    replay.readiness("r1")
    replay.snapshot("r1", "t0").preview(limit=20)
    elapsed = time.perf_counter() - t0
    assert elapsed < 10, f"offline analysis took {elapsed:.2f}s"


def test_history_listing_scales(replay):
    for i in range(300):
        make_run(replay.repo, f"r{i:04d}")
    t0 = time.perf_counter()
    runs = replay.repo.store.list_runs(limit=50)
    assert len(runs) == 50 and time.perf_counter() - t0 < 1.0
