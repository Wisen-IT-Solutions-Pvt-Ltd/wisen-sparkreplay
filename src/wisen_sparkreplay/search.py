"""Execution search and indexing (SQLite FTS5 when available, LIKE otherwise).

The index holds run metadata, step names, operations, snapshot and source names, tags and
failure messages. It never holds dataset contents.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .models import Node, RunInfo

if TYPE_CHECKING:
    from .repository import Repository


def index_run(repo: Repository, run: RunInfo, nodes: list[Node] | None = None) -> None:
    store = repo.store
    nodes = nodes if nodes is not None else store.get_nodes(run.run_id)
    parts = [run.run_id, run.pipeline, run.kind.value, run.status.value, run.description or "", run.branch or ""]
    parts += [n.name for n in nodes] + sorted({n.op for n in nodes})
    parts += [s.name for s in store.list_snapshots(run.run_id)]
    parts += [s.name + " " + (s.location or "") for s in store.list_sources(run.run_id)]
    parts += [r.name for r in store.list_refs(target_id=run.run_id)]
    if run.failure_message:
        parts.append(run.failure_message[:2000])
    parts += [f"{k} {v}" for k, v in run.labels.items()]
    store.index_text(run.run_id, " ".join(p for p in parts if p))


@dataclass
class SearchHit:
    run: RunInfo
    score: float

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run.run_id,
            "pipeline": self.run.pipeline,
            "status": self.run.status.value,
            "created_at": self.run.created_at,
            "score": self.score,
        }


def search(repo: Repository, query: str, *, limit: int = 50, offset: int = 0, **filters: Any) -> list[SearchHit]:
    """Full-text search over run metadata combined with structured filters (see ``list_runs``)."""
    db = repo.db
    ids: list[str] = []
    scores: dict[str, float] = {}
    q = query.strip()
    if q:
        if db.fts:
            terms = [t for t in re.findall(r"[\w\-.]+", q) if t]
            match = " AND ".join('"' + t.replace('"', '""') + '"' for t in terms)
            rows = (
                db.query(
                    "SELECT run_id, bm25(search_fts) AS s FROM search_fts WHERE search_fts MATCH ? ORDER BY s LIMIT 1000",
                    (match,),
                )
                if match
                else []
            )
            for r in rows:
                ids.append(r[0])
                scores[r[0]] = -float(r[1])
        else:
            like = "%" + q.replace("%", "\\%").replace("_", "\\_") + "%"
            rows = db.query("SELECT run_id FROM search_text WHERE body LIKE ? ESCAPE '\\' LIMIT 1000", (like,))
            ids = [r[0] for r in rows]
            scores = dict.fromkeys(ids, 1.0)
        runs = repo.store.list_runs(run_ids=ids, limit=None, **filters)
    else:
        runs = repo.store.list_runs(limit=None, **filters)
        scores = {r.run_id: 0.0 for r in runs}
    hits = [SearchHit(r, scores.get(r.run_id, 0.0)) for r in runs]
    hits.sort(key=lambda h: (-h.score, h.run.created_at), reverse=False)
    return hits[offset : offset + limit]


def similar_runs(repo: Repository, run_id: str, *, limit: int = 10) -> list[tuple[str, float]]:
    """Runs whose step structure overlaps most (Jaccard similarity of structural keys)."""
    keys = repo.store.structural_keys(run_id)
    if not keys:
        return []
    placeholders = ",".join("?" * len(keys))
    rows = repo.db.query(
        f"SELECT run_id, COUNT(*) FROM nodes WHERE structural_key IN ({placeholders}) AND run_id<>? GROUP BY run_id",  # nosec B608 - quoted/internal identifiers; values are bound parameters or numbers
        (*keys, run_id),
    )
    out = []
    for other, shared in rows:
        other_keys = repo.store.structural_keys(other)
        union = len(keys | other_keys)
        out.append((other, round(shared / union, 4) if union else 0.0))
    out.sort(key=lambda t: -t[1])
    return out[:limit]
