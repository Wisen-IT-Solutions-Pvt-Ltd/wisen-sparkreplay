"""Optional interoperability with other Wisen Spark packages (no imports of them).

The interchange format ``wisen.spark.interchange/v1`` is plain JSON, so wisen-sparkoptimizer,
wisen-sparkforensics and wisen-sparkmigration (or any tool) can read or write it without
depending on this package. Imported documents are untrusted: they are size-limited, parsed as
JSON only, and attached to a run as artifacts and annotations; nothing in them is executed or
treated as verified replay evidence.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from .._version import __version__
from ..exceptions import RepositoryError
from ..graph import ExecutionGraph
from ..models import Outcome
from ..utils.jsonutil import dumps, safe_loads
from ..utils.timeutil import now_iso

if TYPE_CHECKING:
    from ..replay_api import SparkReplay

INTERCHANGE_SCHEMA = "wisen.spark.interchange/v1"
MAX_IMPORT_BYTES = 64 * 1024**2


def export_interchange(replay: SparkReplay, run_id: str, path: str | Path | None = None) -> dict[str, Any]:
    """A tool-neutral description of a run: workload fingerprint, plans, environment, outputs."""
    repo = replay.repo
    run = repo.run(run_id)
    graph = ExecutionGraph.from_repo(repo, run.run_id)
    plans = {}
    for n in graph.nodes.values():
        obj = n.labels.get("plan_object")
        if obj and repo.objects.exists(obj):
            plans[n.name] = repo.objects.get_bytes(obj).decode("utf-8", "replace")
    doc = {
        "schema_version": INTERCHANGE_SCHEMA,
        "producer": f"wisen-sparkreplay {__version__}",
        "created_at": now_iso(),
        "run": {
            "id": run.run_id,
            "pipeline": run.pipeline,
            "status": run.status.value,
            "created_at": run.created_at,
            "spark_version": run.spark_version,
        },
        "workload_fingerprint": graph.fingerprint(),
        "steps": [
            {
                "name": n.name,
                "op": n.op,
                "plan_fingerprint": n.plan_fingerprint,
                "schema_fingerprint": n.schema_fingerprint,
            }
            for n in graph.nodes.values()
        ],
        "execution_plans": plans,
        "actions": [
            {
                "step": graph.nodes[a.node_id].name if a.node_id in graph.nodes else a.node_id,
                "op": a.op,
                "duration_ms": a.duration_ms,
                "jobs": a.job_ids,
                "status": a.status,
            }
            for a in graph.actions
        ],
        "outputs": [
            {"name": s.name, "rows": s.row_count, "content_hash": s.content_hash, "kind": s.kind.value}
            for s in graph.snapshots
            if s.status.value == "complete"
        ],
        "environment_hash": run.environment_hash,
        "failure": {"signature": run.failure_signature, "message": run.failure_message}
        if run.failure_signature
        else None,
    }
    if path:
        Path(path).write_text(dumps(doc), encoding="utf-8")
    return doc


def import_document(replay: SparkReplay, run_id: str, path: str | Path, *, kind: str) -> dict[str, Any]:
    """Attach a JSON document from a companion tool (optimizer report, forensic evidence...) to a run."""
    p = Path(path)
    if p.stat().st_size > MAX_IMPORT_BYTES:
        raise RepositoryError(f"{p.name} is larger than {MAX_IMPORT_BYTES} bytes")
    data = safe_loads(p.read_bytes())
    if not isinstance(data, dict):
        raise RepositoryError("expected a JSON object")
    repo = replay.repo
    rid = repo.resolve_run(run_id)
    oid = repo.objects.put_json(data)
    name = f"{kind}:{p.name}"
    summary = _summarize(kind, data)
    repo.store.put_artifact(
        rid, name, kind, oid, {"source_file": p.name, "summary": summary, "trust": "untrusted import"}
    )
    repo.store.add_annotation(
        "run", rid, f"imported {kind} document {p.name}: {summary.get('headline', '')}"[:1000], "integration"
    )
    repo.audit.append("integration.imported", target_kind="run", target_id=rid, details={"kind": kind, "object": oid})
    return {"run_id": rid, "artifact": name, "object": oid, "summary": summary}


def _summarize(kind: str, data: dict[str, Any]) -> dict[str, Any]:
    if kind == "sparkoptimizer":
        recs = data.get("recommendations") or []
        return {
            "headline": f"{len(recs)} optimization recommendation(s); health {data.get('overall_score')}",
            "recommendations": [r.get("title") for r in recs[:20] if isinstance(r, dict)],
        }
    if kind == "sparkforensics":
        return {
            "headline": str(data.get("root_cause") or data.get("summary") or "forensic evidence")[:300],
            "keys": sorted(data)[:30],
        }
    if kind == "interchange":
        return {
            "headline": f"run {data.get('run', {}).get('id')} ({data.get('producer')})",
            "workload_fingerprint": data.get("workload_fingerprint"),
        }
    return {"headline": f"{kind} document", "keys": sorted(data)[:30]}


def optimization_experiment(
    replay: SparkReplay, *, before: str, after: str, policy: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Validate that an optimized run produces the same outputs as the original and compare timings."""
    v = replay.validate(original=before, replayed=after, policy=policy)
    cmp = replay.compare(baseline=before, candidate=after)
    return {
        "equivalent": v.outcome == Outcome.PASSED,
        "validation": v.as_dict(),
        "performance": cmp.performance,
        "structural": cmp.structural,
    }


def migration_check(
    replay: SparkReplay, *, source_run: str, target_run: str, policy: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Pre/post Spark-version migration comparison: outputs, environment and behavioral changes."""
    v = replay.validate(original=source_run, replayed=target_run, policy=policy)
    cmp = replay.compare(baseline=source_run, candidate=target_run)
    spark_diffs = [
        d
        for d in cmp.environment.get("differences", [])
        if d["key"] in ("spark.version", "pyspark.version", "java.version", "scala.version")
        or d["category"] == "sql_conf"
    ]
    return {
        "outcome": v.outcome.value,
        "classification": v.classification,
        "validation": v.as_dict(),
        "version_and_config_changes": spark_diffs,
        "behavioral": cmp.behavioral,
        "note": "a passing validation covers the compared outputs under the declared policy only",
    }
