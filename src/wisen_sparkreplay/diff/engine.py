"""Scalable dataset comparison.

The comparison is expressed as SQL aggregations that run inside the engine holding the data:
Spark (distributed) or DuckDB (offline, out-of-core, for Parquet snapshots on local disk).
Only aggregate counts and a bounded sample of differing rows ever reach the driver.

Modes:

* **multiset** (no keys): rows are grouped by all compared columns with their multiplicity,
  so duplicates count; equality means equal row multisets (order is ignored).
* **keyed**: rows are matched by key. Keys that occur more than once on either side are
  *ambiguous*: they are reported, excluded from row correspondence, and equality of the whole
  dataset is then decided by the multiset comparison instead of being guessed.
* numeric tolerance: absolute; in keyed mode compared per value, in multiset mode by
  bucketing (``floor(x / tol)``), which can report values near a bucket edge as different but
  never reports values further apart than ``tol`` as equal.
* fingerprints (see :mod:`wisen_sparkreplay.snapshots.spark_ops`) are probabilistic and are
  reported as such; they never replace an exact comparison when one is requested.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from rich.console import Console
from rich.table import Table

from ..exceptions import OptionalDependencyError, SparkReplayError
from ..security.redaction import mask_value
from ..utils.jsonutil import safe_loads

FLOAT_TYPES = {"float", "double", "real", "float4", "float8"}
EXACT_NUMERIC = {
    "byte",
    "short",
    "integer",
    "long",
    "tinyint",
    "smallint",
    "int",
    "bigint",
    "hugeint",
    "utinyint",
    "usmallint",
    "uinteger",
    "ubigint",
}


@dataclass(frozen=True)
class ColumnInfo:
    name: str
    type: str
    kind: str  # float | exact_numeric | decimal | timestamp | date | string | boolean | binary | complex | other
    nullable: bool = True


def _kind(t: str) -> str:
    low = t.lower()
    if low in FLOAT_TYPES:
        return "float"
    if low in EXACT_NUMERIC:
        return "exact_numeric"
    if low.startswith("decimal"):
        return "decimal"
    if low.startswith("timestamp"):
        return "timestamp"
    if low == "date" or low.startswith("date32"):
        return "date"
    if low in ("string", "varchar", "large_string", "utf8") or low.startswith("varchar") or low.startswith("char"):
        return "string"
    if low in ("boolean", "bool"):
        return "boolean"
    if low in ("binary", "blob", "large_binary"):
        return "binary"
    if (
        low.startswith(("struct", "array", "map", "list", "large_list"))
        or "<" in low
        or ("(" in low and low.startswith(("struct", "map")))
    ):
        return "complex"
    return "other"


def _spark_type_name(t: Any) -> str:
    if isinstance(t, str):
        return t
    if isinstance(t, dict):
        return str(t.get("type"))
    return str(t)


def columns_from_spark_schema(schema_json: str) -> list[ColumnInfo]:
    data = safe_loads(schema_json)
    out = []
    for f in data.get("fields", []):
        t = f["type"]
        name = _spark_type_name(t)
        kind = "complex" if isinstance(t, dict) else _kind(name)
        out.append(
            ColumnInfo(
                f["name"], name if isinstance(t, str) else str(t.get("type")), kind, bool(f.get("nullable", True))
            )
        )
    return out


def schema_diff(left_json: str | None, right_json: str | None) -> list[dict[str, Any]]:
    """Nested schema comparison of two Spark StructType JSON documents (paths use dots)."""
    if not left_json or not right_json:
        return [{"change": "unknown", "path": "", "detail": "schema not recorded on one side"}]
    changes: list[dict[str, Any]] = []

    def fields(t: Any) -> dict[str, Any]:
        return {f["name"]: f for f in t.get("fields", [])} if isinstance(t, dict) and t.get("type") == "struct" else {}

    def walk(a: Any, b: Any, prefix: str) -> None:
        fa, fb = fields(a), fields(b)
        for name in fa.keys() - fb.keys():
            changes.append({"change": "removed", "path": prefix + name, "type": _type_text(fa[name]["type"])})
        for name in fb.keys() - fa.keys():
            changes.append({"change": "added", "path": prefix + name, "type": _type_text(fb[name]["type"])})
        for name in sorted(fa.keys() & fb.keys()):
            x, y = fa[name], fb[name]
            tx, ty = x["type"], y["type"]
            if isinstance(tx, dict) and isinstance(ty, dict) and tx.get("type") == ty.get("type") == "struct":
                walk(tx, ty, prefix + name + ".")
            elif _type_text(tx) != _type_text(ty):
                changes.append(
                    {"change": "type_changed", "path": prefix + name, "before": _type_text(tx), "after": _type_text(ty)}
                )
            if bool(x.get("nullable", True)) != bool(y.get("nullable", True)):
                changes.append(
                    {
                        "change": "nullability_changed",
                        "path": prefix + name,
                        "before": x.get("nullable"),
                        "after": y.get("nullable"),
                    }
                )
        order_a = [n for n in fa if n in fb]
        order_b = [n for n in fb if n in fa]
        if order_a != order_b:
            changes.append({"change": "column_order_changed", "path": prefix.rstrip(".") or "<root>"})

    walk(safe_loads(left_json), safe_loads(right_json), "")
    return changes


def _type_text(t: Any) -> str:
    if isinstance(t, str):
        return t
    if not isinstance(t, dict):
        return str(t)
    kind = t.get("type")
    if kind == "struct":
        return "struct<" + ",".join(f"{f['name']}:{_type_text(f['type'])}" for f in t.get("fields", [])) + ">"
    if kind == "array":
        return f"array<{_type_text(t.get('elementType'))}>"
    if kind == "map":
        return f"map<{_type_text(t.get('keyType'))},{_type_text(t.get('valueType'))}>"
    return str(kind)


# ---------------------------------------------------------------------- SQL dialects


class Dialect:
    name = "generic"

    def q(self, ident: str) -> str:
        raise NotImplementedError

    def nse(self, a: str, b: str) -> str:
        return f"({a} IS NOT DISTINCT FROM {b})"

    def isnan(self, x: str) -> str:
        return f"isnan({x})"

    def epoch_us(self, x: str) -> str:
        raise NotImplementedError

    def normalize(self, x: str, col: ColumnInfo) -> str:
        return x


class SparkDialect(Dialect):
    name = "spark"

    def q(self, ident: str) -> str:
        return "`" + ident.replace("`", "``") + "`"

    def epoch_us(self, x: str) -> str:
        return f"unix_micros(CAST({x} AS TIMESTAMP))"

    def normalize(self, x: str, col: ColumnInfo) -> str:
        if col.kind == "complex":
            return f"to_json({x})"
        return x


class DuckDBDialect(Dialect):
    name = "duckdb"

    def q(self, ident: str) -> str:
        return '"' + ident.replace('"', '""') + '"'

    def epoch_us(self, x: str) -> str:
        return f"epoch_us(CAST({x} AS TIMESTAMP))"

    def normalize(self, x: str, col: ColumnInfo) -> str:
        if col.kind == "complex":
            return f"CAST({x} AS VARCHAR)"
        return x


# ---------------------------------------------------------------------- result


@dataclass
class DiffResult:
    left: str
    right: str
    engine: str
    mode: str  # multiset | keyed | statistics | fingerprint
    keys: list[str] = field(default_factory=list)
    schema_changes: list[dict[str, Any]] = field(default_factory=list)
    compared_columns: list[str] = field(default_factory=list)
    left_rows: int | None = None
    right_rows: int | None = None
    only_left: int | None = None
    only_right: int | None = None
    matched: int | None = None
    modified: int | None = None
    duplicate_count_changes: int | None = None
    column_changes: dict[str, int] = field(default_factory=dict)
    ambiguous_keys: dict[str, int] = field(default_factory=dict)
    numeric_tolerance: float = 0.0
    timestamp_tolerance_us: int = 0
    statistics: dict[str, Any] = field(default_factory=dict)
    distribution_changes: list[dict[str, Any]] = field(default_factory=list)
    fingerprint_match: bool | None = None
    samples: list[dict[str, Any]] = field(default_factory=list)
    masked_columns: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    @property
    def schema_equal(self) -> bool:
        return not [c for c in self.schema_changes if c["change"] != "column_order_changed"]

    @property
    def data_equal(self) -> bool | None:
        """True/False when an exact (or tolerance-based) row comparison ran, else None."""
        if self.mode in ("multiset", "keyed") and self.only_left is not None and self.only_right is not None:
            return (
                self.only_left == 0
                and self.only_right == 0
                and not (self.modified or 0)
                and not (self.duplicate_count_changes or 0)
            )
        return None

    @property
    def equal(self) -> bool | None:
        de = self.data_equal
        if de is None:
            return None
        return de and self.schema_equal

    @property
    def exactness(self) -> str:
        if self.mode == "fingerprint":
            return "probabilistic"
        if self.mode == "statistics":
            return "statistical"
        if self.numeric_tolerance or self.timestamp_tolerance_us:
            return "within_tolerance"
        return "exact"

    def as_dict(self) -> dict[str, Any]:
        return {
            "left": self.left,
            "right": self.right,
            "engine": self.engine,
            "mode": self.mode,
            "exactness": self.exactness,
            "keys": self.keys,
            "equal": self.equal,
            "schema_equal": self.schema_equal,
            "data_equal": self.data_equal,
            "schema_changes": self.schema_changes,
            "compared_columns": self.compared_columns,
            "left_rows": self.left_rows,
            "right_rows": self.right_rows,
            "only_left": self.only_left,
            "only_right": self.only_right,
            "matched": self.matched,
            "modified": self.modified,
            "duplicate_count_changes": self.duplicate_count_changes,
            "column_changes": self.column_changes,
            "ambiguous_keys": self.ambiguous_keys,
            "numeric_tolerance": self.numeric_tolerance,
            "timestamp_tolerance_us": self.timestamp_tolerance_us,
            "distribution_changes": self.distribution_changes,
            "fingerprint_match": self.fingerprint_match,
            "samples": self.samples,
            "masked_columns": self.masked_columns,
            "notes": self.notes,
        }

    def summary(self, console: Console | None = None) -> None:
        c = console or Console()
        verdict = {True: "[green]equal[/]", False: "[red]different[/]", None: "[yellow]not compared row by row[/]"}[
            self.equal
        ]
        c.print(
            f"[bold]{self.left}[/] vs [bold]{self.right}[/]: {verdict} ({self.mode}, {self.exactness}, engine {self.engine})"
        )
        c.print(f"rows: {self.left_rows} vs {self.right_rows}")
        if self.mode in ("multiset", "keyed"):
            c.print(
                f"only left: {self.only_left}  only right: {self.only_right}  matched: {self.matched}"
                + (f"  modified: {self.modified}" if self.mode == "keyed" else "")
            )
        if self.duplicate_count_changes:
            c.print(f"rows whose duplicate count changed: {self.duplicate_count_changes}")
        if self.ambiguous_keys:
            c.print(f"[yellow]ambiguous (duplicate) keys[/]: {self.ambiguous_keys} - excluded from row correspondence")
        if self.column_changes:
            c.print("changed values per column: " + ", ".join(f"{k}={v}" for k, v in self.column_changes.items() if v))
        for ch in self.schema_changes:
            c.print(f"schema: {ch}")
        for d in self.distribution_changes[:20]:
            c.print(f"distribution: {d}")
        if self.fingerprint_match is not None:
            c.print(f"fingerprint (probabilistic): {'match' if self.fingerprint_match else 'differ'}")
        for n in self.notes:
            c.print(f"note: {n}")

    def show_differences(self, limit: int = 20, console: Console | None = None) -> None:
        c = console or Console()
        if not self.samples:
            c.print("no differing rows sampled")
            return
        cols = sorted({k for s in self.samples[:limit] for k in s})
        t = Table(*cols)
        for s in self.samples[:limit]:
            t.add_row(*[str(s.get(k)) for k in cols])
        c.print(t)
        if self.masked_columns:
            c.print("masked sensitive columns: " + ", ".join(self.masked_columns))


# ---------------------------------------------------------------------- engines


class SqlEngine:
    dialect: Dialect

    def query(self, sql: str) -> list[dict[str, Any]]:
        raise NotImplementedError


class SparkEngine(SqlEngine):
    def __init__(self, spark: Any) -> None:
        self.dialect = SparkDialect()
        self.spark = spark
        self._n = 0
        self.views: list[str] = []

    def register(self, df: Any) -> str:
        """Register ``df`` as a uniquely named temporary view in its own session."""
        self._n += 1
        name = f"__wsr_diff_{id(self)}_{self._n}"
        df.createOrReplaceTempView(name)
        self.spark = df.sparkSession
        self.views.append(name)
        return name

    def close(self) -> None:
        for v in self.views:
            try:
                self.spark.catalog.dropTempView(v)
            except Exception:  # noqa: BLE001 - best-effort cleanup of temporary views
                pass
        self.views.clear()

    def query(self, sql: str) -> list[dict[str, Any]]:
        return [r.asDict(recursive=True) for r in self.spark.sql(sql).collect()]


class DuckDBEngine(SqlEngine):
    def __init__(self, *, memory_limit: str = "2GB", threads: int | None = None) -> None:
        try:
            import duckdb
        except ImportError as exc:
            raise OptionalDependencyError("Offline dataset comparison", "duckdb", "duckdb") from exc
        self.dialect = DuckDBDialect()
        self.con = duckdb.connect(database=":memory:")
        self.con.execute(f"SET memory_limit='{memory_limit.replace(chr(39), '')}'")
        if threads:
            self.con.execute(f"SET threads={int(threads)}")
        self._n = 0

    def register_parquet(self, files: list[str]) -> str:
        if not files:
            raise SparkReplayError("no Parquet files to compare")
        self._n += 1
        name = f"wsr_diff_{self._n}"
        listing = ", ".join("'" + Path(f).as_posix().replace("'", "''") + "'" for f in files)
        self.con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet([{listing}])")  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
        return name

    def columns(self, view: str) -> list[ColumnInfo]:
        rows = self.con.execute(f"DESCRIBE {view}").fetchall()
        return [
            ColumnInfo(
                r[0],
                str(r[1]),
                "complex"
                if str(r[1]).upper().startswith(("STRUCT", "MAP")) or str(r[1]).endswith("[]")
                else _kind(str(r[1]).lower()),
                r[2] == "YES",
            )
            for r in rows
        ]

    def query(self, sql: str) -> list[dict[str, Any]]:
        cur = self.con.execute(sql)
        names = [d[0] for d in cur.description]
        return [dict(zip(names, row, strict=False)) for row in cur.fetchall()]


# ---------------------------------------------------------------------- the comparison


def _change_expr(d: Dialect, left: str, right: str, col: ColumnInfo, tol: float, ts_tol: int) -> str:
    parts = [f"WHEN {d.nse(left, right)} THEN 0", f"WHEN {left} IS NULL OR {right} IS NULL THEN 1"]
    if col.kind == "float":
        parts.append(f"WHEN {d.isnan(left)} AND {d.isnan(right)} THEN 0")
    if tol and col.kind in ("float", "exact_numeric", "decimal"):
        parts.append(f"WHEN ABS(CAST({left} AS DOUBLE) - CAST({right} AS DOUBLE)) <= {float(tol)!r} THEN 0")
    if ts_tol and col.kind == "timestamp":
        parts.append(f"WHEN ABS({d.epoch_us(left)} - {d.epoch_us(right)}) <= {int(ts_tol)} THEN 0")
    return "(CASE " + " ".join(parts) + " ELSE 1 END)"


def _bucket(d: Dialect, x: str, col: ColumnInfo, tol: float) -> str:
    if tol and col.kind in ("float", "exact_numeric", "decimal"):
        return f"FLOOR(CAST({x} AS DOUBLE) / {float(tol)!r})"
    return d.normalize(x, col)


def compare(
    engine: SqlEngine,
    left_view: str,
    right_view: str,
    left_cols: list[ColumnInfo],
    right_cols: list[ColumnInfo],
    *,
    left_label: str,
    right_label: str,
    keys: list[str] | None = None,
    numeric_tolerance: float = 0.0,
    timestamp_tolerance_us: int = 0,
    columns: list[str] | None = None,
    sample_limit: int = 20,
    sensitive_columns: set[str] | None = None,
    reveal: bool = False,
    statistics: bool = True,
    schema_changes: list[dict[str, Any]] | None = None,
) -> DiffResult:
    d = engine.dialect
    lmap = {c.name: c for c in left_cols}
    rmap = {c.name: c for c in right_cols}
    common = [c for c in left_cols if c.name in rmap and (columns is None or c.name in columns)]
    keys = list(keys or [])
    for k in keys:
        if k not in lmap or k not in rmap:
            raise SparkReplayError(f"key column {k!r} is missing on {'left' if k not in lmap else 'right'} side")
    res = DiffResult(left=left_label, right=right_label, engine=d.name, mode="keyed" if keys else "multiset", keys=keys)
    res.numeric_tolerance = float(numeric_tolerance or 0.0)
    res.timestamp_tolerance_us = int(timestamp_tolerance_us or 0)
    res.compared_columns = [c.name for c in common]
    if schema_changes is not None:
        res.schema_changes = schema_changes
    else:
        for c in left_cols:
            if c.name not in rmap:
                res.schema_changes.append({"change": "removed", "path": c.name, "type": c.type})
            elif rmap[c.name].type != c.type:
                res.schema_changes.append(
                    {"change": "type_changed", "path": c.name, "before": c.type, "after": rmap[c.name].type}
                )
        for c in right_cols:
            if c.name not in lmap:
                res.schema_changes.append({"change": "added", "path": c.name, "type": c.type})
    sens = {s.lower() for s in (sensitive_columns or set())}
    res.masked_columns = [c.name for c in common if c.name.lower() in sens] if not reveal else []
    L, R = left_view, right_view
    res.left_rows = int(engine.query(f"SELECT COUNT(*) AS n FROM {L}")[0]["n"])  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
    res.right_rows = int(engine.query(f"SELECT COUNT(*) AS n FROM {R}")[0]["n"])  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
    if not common:
        res.mode = "statistics"
        res.notes.append("no common columns: only row counts were compared")
        return res

    # ------------------------------------------------ multiset comparison (always for keyless, fallback for ambiguous keys)
    def multiset(sample: bool) -> None:
        sel_l = ", ".join(f"{_bucket(d, d.q(c.name), c, res.numeric_tolerance)} AS c{i}" for i, c in enumerate(common))
        grp = ", ".join(f"c{i}" for i in range(len(common)))
        on = " AND ".join(d.nse(f"l.c{i}", f"r.c{i}") for i in range(len(common)))
        cte = (
            f"WITH l AS (SELECT {grp}, COUNT(*) AS n__ FROM (SELECT {sel_l} FROM {L}) a GROUP BY {grp}), "  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
            f"r AS (SELECT {grp}, COUNT(*) AS n__ FROM (SELECT {sel_l} FROM {R}) b GROUP BY {grp}) "
        )
        row = engine.query(
            cte + "SELECT "  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
            "COALESCE(SUM(CASE WHEN r.n__ IS NULL THEN l.n__ WHEN l.n__ IS NULL THEN 0 WHEN l.n__ > r.n__ THEN l.n__ - r.n__ ELSE 0 END), 0) AS only_left, "
            "COALESCE(SUM(CASE WHEN l.n__ IS NULL THEN r.n__ WHEN r.n__ IS NULL THEN 0 WHEN r.n__ > l.n__ THEN r.n__ - l.n__ ELSE 0 END), 0) AS only_right, "
            "COALESCE(SUM(CASE WHEN l.n__ IS NOT NULL AND r.n__ IS NOT NULL THEN LEAST(l.n__, r.n__) ELSE 0 END), 0) AS matched, "
            "COALESCE(SUM(CASE WHEN l.n__ IS NOT NULL AND r.n__ IS NOT NULL AND l.n__ <> r.n__ THEN 1 ELSE 0 END), 0) AS dup_changes "
            f"FROM l FULL OUTER JOIN r ON {on}"
        )[0]
        res.only_left = int(row["only_left"])
        res.only_right = int(row["only_right"])
        res.matched = int(row["matched"])
        res.duplicate_count_changes = int(row["dup_changes"])
        if sample and sample_limit and (res.only_left or res.only_right):
            cols_l = ", ".join(f"l.c{i} AS l{i}" for i in range(len(common)))
            cols_r = ", ".join(f"r.c{i} AS r{i}" for i in range(len(common)))
            rows = engine.query(
                cte + f"SELECT {cols_l}, {cols_r}, l.n__ AS ln, r.n__ AS rn FROM l FULL OUTER JOIN r ON {on} "  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
                f"WHERE l.n__ IS NULL OR r.n__ IS NULL OR l.n__ <> r.n__ LIMIT {int(sample_limit)}"
            )
            for r in rows:
                side = "right_only" if r["ln"] is None else "left_only" if r["rn"] is None else "count_changed"
                src = "r" if side == "right_only" else "l"
                sample_row: dict[str, Any] = {"__side": side, "__left_count": r["ln"], "__right_count": r["rn"]}
                for i, c in enumerate(common):
                    v = r[f"{src}{i}"]
                    sample_row[c.name] = mask_value(v) if c.name in res.masked_columns else v
                res.samples.append(sample_row)
        if res.numeric_tolerance:
            res.notes.append(
                "multiset comparison with tolerance buckets values by floor(x / tolerance): values near a bucket edge may be reported as different"
            )

    if not keys:
        multiset(sample=True)
    else:
        kexpr = ", ".join(d.q(k) for k in keys)
        amb = {}
        for side, view in (("left", L), ("right", R)):
            row = engine.query(
                f"SELECT COUNT(*) AS g, COALESCE(SUM(k__), 0) AS r FROM (SELECT {kexpr}, COUNT(*) AS k__ FROM {view} GROUP BY {kexpr} HAVING COUNT(*) > 1) t"  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
            )[0]
            if int(row["g"]):
                amb[f"{side}_groups"] = int(row["g"])
                amb[f"{side}_rows"] = int(row["r"])
        res.ambiguous_keys = amb
        idx = {c.name: i for i, c in enumerate(common)}
        sel = ", ".join(f"{d.normalize(d.q(c.name), c)} AS c{i}" for i, c in enumerate(common))
        part = ", ".join(d.q(k) for k in keys)
        on = " AND ".join(d.nse(f"l1.c{idx[k]}", f"r1.c{idx[k]}") for k in keys)
        diffs = [
            _change_expr(d, f"l{i}", f"r{i}", c, res.numeric_tolerance, res.timestamp_tolerance_us)
            for i, c in enumerate(common)
        ]
        value_cols = [i for i, c in enumerate(common) if c.name not in keys]
        any_change = " + ".join(f"d{i}" for i in value_cols) if value_cols else "0"
        cte = (
            f"WITH l1 AS (SELECT {', '.join(f'c{i}' for i in range(len(common)))}, 1 AS pl__ FROM (SELECT {sel}, COUNT(*) OVER (PARTITION BY {part}) AS kc__ FROM {L}) a WHERE kc__ = 1), "  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
            f"r1 AS (SELECT {', '.join(f'c{i}' for i in range(len(common)))}, 1 AS pr__ FROM (SELECT {sel}, COUNT(*) OVER (PARTITION BY {part}) AS kc__ FROM {R}) b WHERE kc__ = 1), "
            f"j AS (SELECT l1.pl__, r1.pr__, {', '.join(f'l1.c{i} AS l{i}, r1.c{i} AS r{i}' for i in range(len(common)))} FROM l1 FULL OUTER JOIN r1 ON {on}), "
            f"j2 AS (SELECT *, {', '.join(f'{diffs[i]} AS d{i}' for i in range(len(common)))} FROM j) "
        )
        sums = ", ".join(
            f"COALESCE(SUM(CASE WHEN pl__ = 1 AND pr__ = 1 THEN d{i} ELSE 0 END), 0) AS s{i}" for i in value_cols
        )
        row = engine.query(
            cte + "SELECT COALESCE(SUM(CASE WHEN pr__ IS NULL THEN 1 ELSE 0 END), 0) AS only_left, "
            "COALESCE(SUM(CASE WHEN pl__ IS NULL THEN 1 ELSE 0 END), 0) AS only_right, "
            "COALESCE(SUM(CASE WHEN pl__ = 1 AND pr__ = 1 THEN 1 ELSE 0 END), 0) AS matched, "
            f"COALESCE(SUM(CASE WHEN pl__ = 1 AND pr__ = 1 AND ({any_change}) > 0 THEN 1 ELSE 0 END), 0) AS modified"
            + (f", {sums}" if sums else "")
            + " FROM j2"
        )[0]
        res.only_left = int(row["only_left"])
        res.only_right = int(row["only_right"])
        res.matched = int(row["matched"])
        res.modified = int(row["modified"])
        res.column_changes = {common[i].name: int(row[f"s{i}"]) for i in value_cols}
        if sample_limit and (res.only_left or res.only_right or res.modified):
            key_sel = ", ".join(f"COALESCE(l{idx[k]}, r{idx[k]}) AS k{idx[k]}" for k in keys)
            vals = ", ".join(f"l{i}, r{i}, d{i}" for i in value_cols)
            rows = engine.query(
                cte
                + f"SELECT pl__, pr__, {key_sel}{', ' + vals if vals else ''} FROM j2 WHERE pl__ IS NULL OR pr__ IS NULL OR ({any_change}) > 0 LIMIT {int(sample_limit)}"  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
            )
            for r in rows:
                side = "right_only" if r["pl__"] is None else "left_only" if r["pr__"] is None else "modified"
                srow: dict[str, Any] = {"__side": side}
                for k in keys:
                    v = r[f"k{idx[k]}"]
                    srow[k] = mask_value(v) if k in res.masked_columns else v
                for i in value_cols:
                    if side != "modified" or r[f"d{i}"]:
                        name = common[i].name
                        lv, rv = r[f"l{i}"], r[f"r{i}"]
                        if name in res.masked_columns:
                            lv, rv = mask_value(lv), mask_value(rv)
                        srow[name] = f"{lv!r} -> {rv!r}" if side == "modified" else (lv if side == "left_only" else rv)
                res.samples.append(srow)
        if amb:
            keyed = (res.only_left, res.only_right, res.matched, res.modified)
            res.notes.append(
                "duplicate keys found: rows with ambiguous keys were excluded from the keyed correspondence; "
                "equality of the full datasets is decided by a duplicate-aware multiset comparison"
            )
            multiset(sample=False)
            res.notes.append(
                f"keyed comparison over unique keys: only_left={keyed[0]}, only_right={keyed[1]}, matched={keyed[2]}, modified={keyed[3]}"
            )
            res.modified = keyed[3]

    if statistics:
        res.statistics, res.distribution_changes = _distribution(
            engine, L, R, common, res.left_rows or 0, res.right_rows or 0
        )
    return res


def _distribution(
    engine: SqlEngine, L: str, R: str, cols: list[ColumnInfo], nl: int, nr: int
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    d = engine.dialect
    exprs = []
    for i, c in enumerate(cols[:200]):
        q = d.q(c.name)
        exprs.append(f"COUNT({q}) AS nn{i}")
        if c.kind in ("float", "exact_numeric", "decimal"):
            exprs.append(f"AVG(CAST({q} AS DOUBLE)) AS avg{i}")
        if c.kind in ("float", "exact_numeric", "decimal", "string", "date", "timestamp", "boolean"):
            exprs.append(f"MIN({q}) AS min{i}")
            exprs.append(f"MAX({q}) AS max{i}")
    if not exprs:
        return {}, []
    a = engine.query(f"SELECT {', '.join(exprs)} FROM {L}")[0]  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
    b = engine.query(f"SELECT {', '.join(exprs)} FROM {R}")[0]  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
    stats: dict[str, Any] = {}
    changes = []
    for i, c in enumerate(cols[:200]):
        left = {"nulls": nl - int(a[f"nn{i}"] or 0)}
        right = {"nulls": nr - int(b[f"nn{i}"] or 0)}
        for key in ("avg", "min", "max"):
            if f"{key}{i}" in a:
                left[key] = a[f"{key}{i}"]
                right[key] = b[f"{key}{i}"]
        stats[c.name] = {"left": left, "right": right}
        if left["nulls"] != right["nulls"]:
            changes.append({"column": c.name, "metric": "nulls", "left": left["nulls"], "right": right["nulls"]})
        for key in ("min", "max"):
            if key in left and left[key] != right[key]:
                changes.append(
                    {"column": c.name, "metric": key, "left": _short(left[key]), "right": _short(right[key])}
                )
        if "avg" in left and left["avg"] is not None and right["avg"] is not None:
            la, ra = float(left["avg"]), float(right["avg"])
            scale = max(abs(la), abs(ra), 1e-12)
            if abs(la - ra) / scale > 1e-9:
                changes.append(
                    {
                        "column": c.name,
                        "metric": "mean",
                        "left": la,
                        "right": ra,
                        "relative_difference": abs(la - ra) / scale,
                    }
                )
    return stats, changes


def _short(v: Any) -> Any:
    s = str(v)
    return v if len(s) <= 60 else s[:57] + "..."
