"""Safe, bounded inspection of captured datasets without Spark.

* Previews read Parquet row groups one batch at a time and stop at the row and byte limits:
  a whole dataset is never loaded into memory.
* Profiles from Parquet metadata read only file footers (row counts, null counts, min/max per
  column chunk where the writer recorded statistics).
* Full-scan profiles (exact distinct counts, duplicates, quantiles, correlations) use DuckDB,
  which streams from disk; they are optional and labelled as a full scan.
* Sensitive columns are masked by default and ``allowed_preview_columns`` restricts columns.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from rich.console import Console
from rich.table import Table

from ..exceptions import PolicyViolationError, SnapshotError
from ..models import SnapshotInfo, SnapshotKind, SnapshotStatus
from ..security.redaction import mask_value
from ..utils.jsonutil import safe_loads

if TYPE_CHECKING:
    from ..config import ReplayPolicy
    from ..repository import Repository
    from .engine import SnapshotEngine


@dataclass
class Preview:
    columns: list[str]
    rows: list[dict[str, Any]]
    truncated: bool
    masked_columns: list[str] = field(default_factory=list)
    hidden_columns: list[str] = field(default_factory=list)
    source: str = ""
    notes: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "columns": self.columns,
            "rows": [{k: _jsonable(v) for k, v in r.items()} for r in self.rows],
            "truncated": self.truncated,
            "masked_columns": self.masked_columns,
            "hidden_columns": self.hidden_columns,
            "source": self.source,
            "notes": self.notes,
        }

    def show(self, console: Console | None = None) -> None:
        c = console or Console()
        t = Table(*self.columns, title=self.source)
        for r in self.rows:
            t.add_row(*[str(r.get(col)) for col in self.columns])
        c.print(t)
        for n in self.notes:
            c.print(f"[dim]{n}[/]")


def _jsonable(v: Any) -> Any:
    if v is None or isinstance(v, (int, float, str, bool)):
        return v
    if isinstance(v, (list, tuple)):
        return [_jsonable(x) for x in v]
    if isinstance(v, dict):
        return {str(k): _jsonable(x) for k, x in v.items()}
    return str(v)


class DatasetInspector:
    def __init__(self, repo: Repository, engine: SnapshotEngine, policy: ReplayPolicy) -> None:
        self.repo = repo
        self.engine = engine
        self.policy = policy

    def _files(self, snap: SnapshotInfo) -> list[str]:
        if snap.status != SnapshotStatus.COMPLETE or snap.kind not in (SnapshotKind.FULL, SnapshotKind.SAMPLE):
            raise SnapshotError(
                f"snapshot {snap.name} ({snap.kind.value}, {snap.status.value}) holds no rows to inspect"
            )
        if snap.format not in (None, "parquet"):
            raise SnapshotError(f"offline inspection reads Parquet snapshots; {snap.name} is {snap.format} (use Spark)")
        return [f for f in self.engine.data_files(snap) if f.endswith(".parquet")]

    def schema(self, snap: SnapshotInfo) -> list[dict[str, Any]]:
        if not snap.schema_json:
            return []
        return [
            {
                "name": f["name"],
                "type": f["type"] if isinstance(f["type"], str) else f["type"].get("type"),
                "nullable": f.get("nullable", True),
            }
            for f in safe_loads(snap.schema_json).get("fields", [])
        ]

    def preview(
        self,
        snap: SnapshotInfo,
        *,
        limit: int | None = None,
        columns: list[str] | None = None,
        reveal: bool = False,
        max_bytes: int | None = None,
    ) -> Preview:
        import pyarrow.parquet as pq

        priv = self.policy.privacy
        if reveal and not priv.capture_raw_records:
            raise PolicyViolationError("revealing sensitive columns requires privacy.capture_raw_records=true")
        limit = min(
            limit if limit is not None else priv.preview_max_rows,
            max(priv.preview_max_rows, 1) if not reveal else 10_000,
        )
        max_bytes = max_bytes or priv.preview_max_bytes
        all_cols = [c["name"] for c in self.schema(snap)]
        cols = [c for c in (columns or all_cols) if c in all_cols] if all_cols else list(columns or [])
        hidden: list[str] = []
        if priv.allowed_preview_columns is not None:
            hidden = [c for c in cols if c not in priv.allowed_preview_columns]
            cols = [c for c in cols if c in priv.allowed_preview_columns]
        sens = self.policy.sensitive_columns
        masked = [c for c in cols if c.lower() in sens and not reveal]
        rows: list[dict[str, Any]] = []
        used = 0
        truncated = False
        for rel in self._files(snap):
            if len(rows) >= limit or truncated:
                break
            with self.repo.backend.open_read(rel) as f:
                pf = pq.ParquetFile(f)
                read_cols = [c for c in cols if c in pf.schema_arrow.names] or None
                for batch in pf.iter_batches(batch_size=max(1, min(limit - len(rows), 1024)), columns=read_cols):
                    for rec in batch.to_pylist():
                        if len(rows) >= limit:
                            truncated = True
                            break
                        row = {k: (mask_value(v) if k in masked else v) for k, v in rec.items()}
                        used += len(str(row))
                        if used > max_bytes:
                            truncated = True
                            break
                        rows.append(row)
                    if len(rows) >= limit or truncated:
                        truncated = truncated or len(rows) >= limit
                        break
        notes = ["read offline from Parquet files (no Spark job)"]
        if snap.kind == SnapshotKind.SAMPLE:
            notes.append("sample snapshot: rows are a bounded subset, not the dataset")
        if snap.masked_columns:
            notes.append(f"columns masked at capture time (hashes): {', '.join(snap.masked_columns)}")
        return Preview(
            cols or (list(rows[0]) if rows else []),
            rows,
            truncated,
            masked,
            hidden,
            f"{snap.run_id}/{snap.name}",
            notes,
        )

    def profile_metadata(self, snap: SnapshotInfo) -> dict[str, Any]:
        """Column profile from Parquet footers only (no data pages are read)."""
        import pyarrow.parquet as pq

        out: dict[str, dict[str, Any]] = {}
        rows = 0
        row_groups = 0
        files = self._files(snap)
        for rel in files:
            with self.repo.backend.open_read(rel) as f:
                md = pq.ParquetFile(f).metadata
                rows += md.num_rows
                row_groups += md.num_row_groups
                for rg in range(md.num_row_groups):
                    g = md.row_group(rg)
                    for ci in range(g.num_columns):
                        col = g.column(ci)
                        name = col.path_in_schema
                        e = out.setdefault(
                            name,
                            {"nulls": 0, "min": None, "max": None, "statistics_complete": True, "compressed_bytes": 0},
                        )
                        e["compressed_bytes"] += col.total_compressed_size
                        st = col.statistics
                        if st is None or not st.has_null_count:
                            e["statistics_complete"] = False
                        else:
                            e["nulls"] += st.null_count
                        if st is not None and st.has_min_max:
                            mn, mx = st.min, st.max
                            if name.lower() in self.policy.sensitive_columns:
                                mn = mx = "****"
                            try:
                                e["min"] = mn if e["min"] is None else min(e["min"], mn)
                                e["max"] = mx if e["max"] is None else max(e["max"], mx)
                            except TypeError:
                                e["min"], e["max"] = str(mn), str(mx)
                        else:
                            e["statistics_complete"] = False
        for e in out.values():
            for k in ("min", "max"):
                e[k] = _jsonable(e[k])
        return {
            "rows": rows,
            "files": len(files),
            "row_groups": row_groups,
            "columns": out,
            "source": "parquet footers (no data scan)",
        }

    def profile_scan(
        self, snap: SnapshotInfo, *, columns: list[str] | None = None, quantiles: tuple[float, ...] = (0.25, 0.5, 0.75)
    ) -> dict[str, Any]:
        """Exact full-scan profile with DuckDB: distinct counts, duplicates, quantiles, correlations."""
        from ..diff.engine import DuckDBEngine

        files = [self.repo.backend.local_path(f) for f in self._files(snap)]
        if any(f is None for f in files):
            raise SnapshotError("full-scan profiling with DuckDB needs local snapshot files")
        eng = DuckDBEngine()
        view = eng.register_parquet([f for f in files if f])
        cols = [c for c in eng.columns(view) if columns is None or c.name in columns][:100]
        d = eng.dialect
        exprs = ["COUNT(*) AS n"]
        for i, c in enumerate(cols):
            q = d.q(c.name)
            exprs += [f"COUNT(DISTINCT {q}) AS nd{i}", f"COUNT({q}) AS nn{i}"]
            if c.kind in ("float", "exact_numeric", "decimal"):
                exprs += [f"AVG(CAST({q} AS DOUBLE)) AS avg{i}", f"STDDEV_SAMP(CAST({q} AS DOUBLE)) AS sd{i}"]
                exprs += [f"QUANTILE_CONT(CAST({q} AS DOUBLE), {qq}) AS q{i}_{int(qq * 100)}" for qq in quantiles]
            if c.kind == "string":
                exprs += [f"AVG(LENGTH({q})) AS len{i}", f"MAX(LENGTH({q})) AS maxlen{i}"]
        r = eng.query(f"SELECT {', '.join(exprs)} FROM {view}")[0]  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
        dup = (
            eng.query(f"SELECT COUNT(*) - (SELECT COUNT(*) FROM (SELECT DISTINCT * FROM {view})) AS d FROM {view}")[0][  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
                "d"
            ]
            if cols and all(c.kind != "complex" for c in cols)
            else None
        )
        profile: dict[str, Any] = {"rows": r["n"], "duplicate_rows": dup, "columns": {}, "source": "DuckDB full scan"}
        numeric = [c for c in cols if c.kind in ("float", "exact_numeric", "decimal")]
        for i, c in enumerate(cols):
            e: dict[str, Any] = {"type": c.type, "distinct": r[f"nd{i}"], "nulls": r["n"] - r[f"nn{i}"]}
            for k in ("avg", "sd", "len", "maxlen"):
                if f"{k}{i}" in r:
                    e[k] = r[f"{k}{i}"]
            qs = {k.split("_", 1)[1]: v for k, v in r.items() if k.startswith(f"q{i}_")}
            if qs:
                e["quantiles"] = qs
            if c.name.lower() in self.policy.sensitive_columns:
                e = {"type": c.type, "nulls": e["nulls"], "distinct": e["distinct"], "masked": True}
            profile["columns"][c.name] = _jsonable(e)
        if 1 < len(numeric) <= 12:
            pairs = [
                (a, b)
                for i, a in enumerate(numeric)
                for b in numeric[i + 1 :]
                if a.name.lower() not in self.policy.sensitive_columns
                and b.name.lower() not in self.policy.sensitive_columns
            ]
            if pairs:
                exprs = [
                    f"CORR(CAST({d.q(a.name)} AS DOUBLE), CAST({d.q(b.name)} AS DOUBLE)) AS c{j}"
                    for j, (a, b) in enumerate(pairs)
                ]
                cr = eng.query(f"SELECT {', '.join(exprs)} FROM {view}")[0]  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
                profile["correlations"] = {f"{a.name}~{b.name}": cr[f"c{j}"] for j, (a, b) in enumerate(pairs)}
        return profile
