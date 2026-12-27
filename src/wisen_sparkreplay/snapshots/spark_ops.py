"""Spark aggregations used by snapshots (each runs exactly one Spark job).

The content fingerprint is order-independent and *probabilistic*: each row is serialized with
``to_json(struct(...))`` (nulls kept) and hashed with xxhash64 and murmur3; the fingerprint is
the row count, the sums of both hashes and the XOR of the 64-bit hashes. Equal fingerprints
are strong evidence of equal row multisets, not proof; different fingerprints prove a
difference only if both were computed with the same Spark version and column order.
"""

from __future__ import annotations

from typing import Any

FINGERPRINT_METHOD = "rows+sum(xxhash64)+sum(murmur3)+xor(xxhash64) over to_json(struct(*)) v1"
NUMERIC = ("byte", "short", "integer", "long", "float", "double", "decimal")
ORDERABLE = (*NUMERIC, "string", "date", "timestamp", "timestamp_ntz", "boolean")
MAX_STAT_COLUMNS = 200


def _row_json(df: Any) -> Any:
    from pyspark.sql import functions as F

    cols = [F.col(f"`{c}`") for c in df.columns]
    if not cols:
        return F.lit("{}")
    return F.to_json(F.struct(*cols), {"ignoreNullFields": "false"})


def compute_fingerprint(df: Any) -> dict[str, Any]:
    from pyspark.sql import functions as F

    row = _row_json(df)
    hashed = df.select(F.xxhash64(row).alias("h64"), F.hash(row).alias("h32"))
    r = hashed.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.col("h64").cast("decimal(38,0)")).alias("s64"),
        F.sum(F.col("h32").cast("decimal(38,0)")).alias("s32"),
        F.expr("bit_xor(h64)").alias("x64"),  # SQL function: also on PySpark 3.4 (F.bit_xor is 3.5+)
    ).collect()[0]
    return {
        "method": FINGERPRINT_METHOD,
        "columns": list(df.columns),
        "rows": int(r["rows"]),
        "sum_xxhash64": str(r["s64"] if r["s64"] is not None else 0),
        "sum_murmur3": str(r["s32"] if r["s32"] is not None else 0),
        "xor_xxhash64": int(r["x64"] or 0),
        "probabilistic": True,
    }


def fingerprints_equal(a: dict[str, Any] | None, b: dict[str, Any] | None) -> bool | None:
    if not a or not b or a.get("method") != b.get("method"):
        return None
    keys = ("columns", "rows", "sum_xxhash64", "sum_murmur3", "xor_xxhash64")
    return all(a.get(k) == b.get(k) for k in keys)


def compute_statistics(df: Any) -> dict[str, Any]:
    from pyspark.sql import functions as F

    fields = list(df.schema.fields)[:MAX_STAT_COLUMNS]
    exprs = [F.count(F.lit(1)).alias("__rows")]
    for i, f in enumerate(fields):
        c = F.col(f"`{f.name}`")
        t = f.dataType.typeName()
        exprs.append(F.count(c).alias(f"nn_{i}"))
        if t in ORDERABLE:
            exprs.append(F.min(c).alias(f"min_{i}"))
            exprs.append(F.max(c).alias(f"max_{i}"))
            exprs.append(F.approx_count_distinct(c).alias(f"nd_{i}"))
        if t in NUMERIC:
            exprs.append(F.avg(c.cast("double")).alias(f"avg_{i}"))
            exprs.append(F.stddev(c.cast("double")).alias(f"sd_{i}"))
        if t in ("float", "double"):
            exprs.append(F.sum(F.when(F.isnan(c), 1).otherwise(0)).alias(f"nan_{i}"))
    r = df.agg(*exprs).collect()[0].asDict()
    rows = int(r["__rows"])
    columns: dict[str, Any] = {}
    for i, f in enumerate(fields):
        nn = int(r.get(f"nn_{i}") or 0)
        entry: dict[str, Any] = {"type": f.dataType.simpleString(), "non_null": nn, "nulls": rows - nn}
        for key, label in (
            ("min", "min"),
            ("max", "max"),
            ("nd", "approx_distinct"),
            ("avg", "mean"),
            ("sd", "stddev"),
            ("nan", "nan"),
        ):
            v = r.get(f"{key}_{i}")
            if f"{key}_{i}" in r:
                entry[label] = v if isinstance(v, (int, float, str, bool)) or v is None else str(v)
        columns[f.name] = entry
    return {
        "row_count": rows,
        "columns": columns,
        "truncated_columns": max(0, len(df.schema.fields) - MAX_STAT_COLUMNS),
    }
