"""Run manifests: the immutable, content-addressed record of one execution.

A manifest is written once when a recording or replay finishes and is referenced by its
SHA-256 (``runs.manifest_hash``). Later activity (validations, tags, commits, annotations)
references the run but never rewrites its manifest.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ._version import __version__
from .models import MANIFEST_SCHEMA, Node, RunInfo
from .utils.hashing import sha256_text
from .utils.jsonutil import canonical_dumps

if TYPE_CHECKING:
    from .repository import Repository


def graph_fingerprint(nodes: list[Node]) -> str:
    """Structure-only fingerprint: operations, parameters and edges, independent of ids and names."""
    keys = sorted(n.structural_key for n in nodes)
    return sha256_text("\n".join(keys))[:32]


def build_manifest(repo: Repository, run_id: str, *, extra: dict[str, Any] | None = None) -> dict[str, Any]:
    store = repo.store
    run = store.get_run(run_id)
    events = [e.model_dump(mode="json") for e in store.list_events(run_id)]
    events_hash = repo.objects.put_json(events)
    manifest: dict[str, Any] = {
        "schema_version": MANIFEST_SCHEMA,
        "generator": f"wisen-sparkreplay {__version__}",
        "run": run.model_dump(mode="json", exclude={"manifest_hash", "fidelity", "validation_status"}),
        "nodes": [n.model_dump(mode="json") for n in store.get_nodes(run_id)],
        "actions": [a.model_dump(mode="json") for a in store.list_actions(run_id)],
        "sources": [s.model_dump(mode="json") for s in store.list_sources(run_id)],
        "snapshots": [s.model_dump(mode="json") for s in store.list_snapshots(run_id)],
        "transitions": [t.model_dump(mode="json") for t in store.transitions(run_id)],
        "events": {"count": len(events), "object": events_hash},
        "environment": run.environment_hash,
    }
    if extra:
        manifest.update(extra)
    return manifest


def load_manifest(repo: Repository, run: RunInfo | str) -> dict[str, Any]:
    info = repo.store.get_run(run) if isinstance(run, str) else run
    if not info.manifest_hash:
        raise ValueError(f"run {info.run_id} has no finalized manifest (status {info.status.value})")
    data = repo.objects.get_json(info.manifest_hash)
    if not isinstance(data, dict) or data.get("schema_version") != MANIFEST_SCHEMA:
        raise ValueError(f"manifest of {info.run_id} has an unsupported schema version")
    return data


def manifest_digest(manifest: dict[str, Any]) -> str:
    return sha256_text(canonical_dumps(manifest))
