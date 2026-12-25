"""Measure wisen-sparkreplay's own overhead on a local Spark session.

Usage: python benchmarks/bench_overhead.py --out benchmarks/results/overhead.json [--rows 200000] [--repeat 5]

Each scenario runs the same pipeline (filter -> withColumn -> groupBy/agg -> count) and reports
the median wall-clock time of ``repeat`` runs. Numbers depend on hardware, Spark version and
data size; they are measurements of this machine, not guarantees.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import tempfile
import time
from pathlib import Path

from pyspark.sql import SparkSession

from wisen_sparkreplay import SparkReplay, __version__, expr


def session() -> SparkSession:
    b = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
    )
    for k, v in json.loads(os.environ.get("WSR_TEST_SPARK_CONF", "{}")).items():
        b = b.config(k, v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    return s


def pipeline(df):
    return df.filter("v % 3 <> 0").withColumn("w", df.v * 2).groupBy("k").agg({"w": "sum"})


def tracked_pipeline(src):
    a = src.filter("v % 3 <> 0").named("filtered")
    b = a.withColumn("w", expr("v * 2")).named("doubled")
    return b.groupBy("k").agg({"w": "sum"}).named("summary")


def timeit(fn, repeat):
    times = []
    for _ in range(repeat):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    return round(statistics.median(times) * 1000, 2), [round(t * 1000, 2) for t in times]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="benchmarks/results/overhead.json")
    ap.add_argument("--rows", type=int, default=200_000)
    ap.add_argument("--repeat", type=int, default=5)
    args = ap.parse_args()
    spark = session()
    base = spark.range(args.rows).selectExpr("id % 100 AS k", "id AS v").cache()
    base.count()
    tmp = Path(tempfile.mkdtemp(prefix="wsr-bench-"))
    replay = SparkReplay(spark=spark, repository=tmp / "repo")
    counter = {"n": 0}

    def plain():
        pipeline(base).count()

    def recorded(level, snapshot):
        def run():
            counter["n"] += 1
            with replay.record("bench", run_id=f"b{counter['n']}", level=level, capture_environment=False) as r:
                out = tracked_pipeline(r.track(base, name="src"))
                if snapshot:
                    r.snapshot(out, "summary_snap")
                out.count()

        return run

    scenarios = [
        ("plain_pyspark", plain),
        ("metadata_recording", recorded("metadata", False)),
        ("lightweight_recording", recorded("lightweight", False)),
        ("selective_with_full_snapshot", recorded("selective", True)),
    ]
    for _, fn in scenarios:
        fn()  # warm up
    samples: dict[str, list[float]] = {name: [] for name, _ in scenarios}
    for _ in range(args.repeat):  # interleaved rounds, so JVM warm-up affects every scenario alike
        for name, fn in scenarios:
            t0 = time.perf_counter()
            fn()
            samples[name].append(round((time.perf_counter() - t0) * 1000, 2))
    results = {k: (round(statistics.median(v), 2), v) for k, v in samples.items()}
    last = f"b{counter['n']}"
    results["strict_replay_from_captured"] = timeit(
        lambda: replay.replay(last, mode="compatible"), max(2, args.repeat // 2)
    )
    snap = replay.snapshot(last, "summary_snap")
    results["offline_preview_20_rows"] = timeit(lambda: snap.preview(limit=20), args.repeat)
    results["offline_parquet_footer_profile"] = timeit(lambda: snap.profile(), args.repeat)
    results["diagnostics_152_rules"] = timeit(lambda: replay.diagnose(last), args.repeat)
    t0 = time.perf_counter()
    env = replay.current_environment()
    env_ms = round((time.perf_counter() - t0) * 1000, 2)
    report = {
        "generator": f"wisen-sparkreplay {__version__}",
        "spark": spark.version,
        "python": platform.python_version(),
        "machine": platform.machine(),
        "os": platform.system(),
        "rows": args.rows,
        "repeat": args.repeat,
        "median_ms": {k: v[0] for k, v in results.items()},
        "all_ms": {k: v[1] for k, v in results.items()},
        "environment_capture_ms": env_ms,
        "packages_captured": len(env.packages),
        "note": "medians of interleaved local-mode runs on this machine; recording overhead = scenario minus plain_pyspark",
    }
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report["median_ms"], indent=2))
    replay.close()
    spark.stop()


if __name__ == "__main__":
    main()
