"""Distributed (Spark) and offline (DuckDB) dataset comparison."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any

from ..exceptions import SparkReplayError
from ..models import SnapshotInfo
from ..snapshots.spark_ops import fingerprints_equal
from .engine import (
    ColumnInfo,
    DiffResult,
    DuckDBEngine,
    SparkEngine,
    columns_from_spark_schema,
    compare,
    schema_diff,
)

if TYPE_CHECKING:
    from ..repository import Repository
    from ..snapshots.engine import SnapshotEngine

__all__ = [
    "ColumnInfo",
    "DiffResult",
    "DuckDBEngine",
    "SparkEngine",
    "choose_engine",
    "columns_from_spark_schema",
    "compare",
    "diff_dataframes",
    "diff_snapshots",
    "schema_diff",
]


def choose_engine(requested: str, spark: Any) -> str:
    if requested in ("spark", "duckdb"):
        return requested
    if spark is not None:
        return "spark"
    try:
        import duckdb  # noqa: F401
    except ImportError as exc:
        raise SparkReplayError(
            'comparing datasets needs a Spark session or the optional DuckDB engine: pip install "wisen-sparkreplay[duckdb]"'
        ) from exc
    return "duckdb"


def diff_dataframes(
    spark: Any, left: Any, right: Any, *, left_label: str = "left", right_label: str = "right", **kw: Any
) -> DiffResult:
    engine = SparkEngine(spark)
    lv, rv = engine.register(left), engine.register(right)
    lj, rj = left.schema.json(), right.schema.json()
    return compare(  # temporary views are dropped by the engine's close() in diff_snapshots; here they live with the session
        engine,
        lv,
        rv,
        columns_from_spark_schema(lj),
        columns_from_spark_schema(rj),
        left_label=left_label,
        right_label=right_label,
        schema_changes=schema_diff(lj, rj),
        **kw,
    )


def diff_snapshots(
    repo: Repository,
    snapshots: SnapshotEngine,
    left: SnapshotInfo,
    right: SnapshotInfo,
    *,
    engine: str = "auto",
    spark: Any = None,
    mode: str = "rows",
    **kw: Any,
) -> DiffResult:
    left_label = f"{left.run_id}/{left.name}"
    right_label = f"{right.run_id}/{right.name}"
    changes = schema_diff(left.schema_json, right.schema_json)
    if mode == "fingerprint":
        res = DiffResult(left=left_label, right=right_label, engine="none", mode="fingerprint", schema_changes=changes)
        res.left_rows, res.right_rows = left.row_count, right.row_count
        res.fingerprint_match = fingerprints_equal(left.fingerprint, right.fingerprint)
        if res.fingerprint_match is None:
            res.notes.append("fingerprints were not recorded for both snapshots with the same method")
        return res
    if mode == "count":
        res = DiffResult(
            left=left_label, right=right_label, engine="metadata", mode="statistics", schema_changes=changes
        )
        res.left_rows, res.right_rows = left.row_count, right.row_count
        res.notes.append("row counts from Parquet footers; rows were not compared")
        return res
    snapshots.require_rows(left)
    snapshots.require_rows(right)
    name = choose_engine(engine, spark)
    if name == "spark":
        se = SparkEngine(spark)
        lv = se.register(snapshots.load(left, spark))
        rv = se.register(snapshots.load(right, spark))
        res = compare(
            se,
            lv,
            rv,
            columns_from_spark_schema(left.schema_json or "{}"),
            columns_from_spark_schema(right.schema_json or "{}"),
            left_label=left_label,
            right_label=right_label,
            schema_changes=changes,
            **kw,
        )
    else:
        de = DuckDBEngine()
        paths = []
        for snap in (left, right):
            files = snapshots.data_files(snap)
            local = [repo.backend.local_path(f) for f in files]
            if any(p is None for p in local):
                raise SparkReplayError(
                    "the DuckDB engine reads local snapshot files only; use engine='spark' for object storage"
                )
            paths.append([p for p in local if p and os.path.exists(p)])
        lv, rv = de.register_parquet(paths[0]), de.register_parquet(paths[1])
        res = compare(
            de,
            lv,
            rv,
            de.columns(lv),
            de.columns(rv),
            left_label=left_label,
            right_label=right_label,
            schema_changes=changes,
            **kw,
        )
    fm = fingerprints_equal(left.fingerprint, right.fingerprint)
    if fm is not None:
        res.fingerprint_match = fm
    for snap, side in ((left, "left"), (right, "right")):
        if snap.kind.value == "sample":
            res.notes.append(f"{side} is a sample snapshot: differences describe the samples, not the full datasets")
        if snap.masked_columns:
            res.notes.append(f"{side} snapshot has masked columns {snap.masked_columns}: their values are hashes")
    return res
