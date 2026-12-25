"""Read-only time-travel dashboard (``[dashboard]`` extra: FastAPI + Uvicorn).

Binds to 127.0.0.1 by default. Serving on any other address requires an access token
(``--token-env NAME``: the token is read from that environment variable) that every request
must send as ``Authorization: Bearer <token>``. The dashboard shows metadata, plans and
verdicts; row previews are bounded and mask sensitive columns; it never executes replays,
deletes artifacts or shows credentials (they are never recorded).
"""

from __future__ import annotations

import hmac
import ipaddress
import os
from importlib import resources
from typing import TYPE_CHECKING, Any

from ..exceptions import ConfigurationError, NotFoundError, OptionalDependencyError, SparkReplayError
from ..utils.jsonutil import dumps

if TYPE_CHECKING:
    from ..replay_api import SparkReplay


def _loopback(host: str) -> bool:
    if host in ("localhost",):
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def create_app(replay: SparkReplay, *, token: str | None = None) -> Any:
    try:
        from fastapi import FastAPI, HTTPException, Request
        from fastapi.responses import HTMLResponse, JSONResponse, Response
    except ImportError as exc:
        raise OptionalDependencyError("The dashboard", "dashboard", "fastapi") from exc

    app = FastAPI(title="wisen-sparkreplay dashboard", docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def auth(request: Request, call_next: Any) -> Any:
        if token:
            supplied = request.headers.get("authorization", "")
            if not hmac.compare_digest(supplied.encode(), f"Bearer {token}".encode()):
                return JSONResponse({"detail": "unauthorized"}, status_code=401)
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; img-src 'self' data:"
        )
        response.headers["Referrer-Policy"] = "no-referrer"
        return response

    def j(data: Any) -> Response:
        return Response(dumps(data), media_type="application/json")

    def guard(fn: Any) -> Response:
        try:
            return j(fn())
        except SparkReplayError as exc:
            raise HTTPException(status_code=404 if isinstance(exc, NotFoundError) else 400, detail=str(exc)) from exc

    @app.get("/", response_class=HTMLResponse)
    def index() -> str:
        return resources.files("wisen_sparkreplay.dashboard").joinpath("static/index.html").read_text(encoding="utf-8")

    @app.get("/api/runs")
    def runs(
        pipeline: str | None = None, status: str | None = None, q: str | None = None, limit: int = 100, offset: int = 0
    ) -> Response:
        def f() -> Any:
            limit_ = max(1, min(limit, 500))
            if q:
                return [
                    h.as_dict()
                    | {
                        "kind": h.run.kind.value,
                        "branch": h.run.branch,
                        "fidelity": h.run.fidelity,
                        "validation_status": h.run.validation_status,
                    }
                    for h in replay.runs.search(q, limit=limit_, offset=offset, pipeline=pipeline, status=status)
                ]
            out = []
            for r in replay.repo.store.list_runs(pipeline=pipeline, status=status, limit=limit_, offset=offset):
                d = r.model_dump(
                    mode="json",
                    include={
                        "run_id",
                        "pipeline",
                        "kind",
                        "status",
                        "created_at",
                        "branch",
                        "fidelity",
                        "validation_status",
                        "parent_run",
                        "coverage",
                    },
                )
                d["tags"] = [t.name for t in replay.repo.store.list_refs("tag", target_id=r.run_id)]
                d["commits"] = [c.commit_id[:12] for c in replay.repo.store.list_commits(run_id=r.run_id, limit=5)]
                out.append(d)
            return out

        return guard(f)

    @app.get("/api/runs/{run}")
    def run(run: str) -> Response:
        return guard(
            lambda: (
                replay.repo.run(run).model_dump(mode="json")
                | {
                    "transitions": [
                        t.model_dump(mode="json") for t in replay.repo.store.transitions(replay.resolve(run))
                    ]
                }
            )
        )

    @app.get("/api/runs/{run}/graph")
    def graph(run: str) -> Response:
        return guard(lambda: replay.graph(run).to_dict() | {"layers": replay.graph(run).layers()})

    @app.get("/api/runs/{run}/timeline")
    def timeline(run: str, category: str | None = None) -> Response:
        return guard(lambda: [e.as_dict() for e in replay.timeline(run).entries(category=category, limit=2000)])

    @app.get("/api/runs/{run}/steps")
    def steps(run: str) -> Response:
        return guard(lambda: replay.debug(run).steps())

    @app.get("/api/runs/{run}/readiness")
    def readiness(run: str) -> Response:
        return guard(lambda: replay.readiness(run).as_dict())

    @app.get("/api/runs/{run}/determinism")
    def determinism(run: str) -> Response:
        return guard(lambda: replay.analyze_determinism(run).as_dict())

    @app.get("/api/runs/{run}/diagnostics")
    def diagnostics(run: str) -> Response:
        return guard(lambda: replay.diagnose(run).as_dict())

    @app.get("/api/runs/{run}/plan")
    def plan(run: str, mode: str | None = None, start: str | None = None, end: str | None = None) -> Response:
        return guard(
            lambda: replay.plan_replay(run, mode=mode, from_transformation=start, to_transformation=end).as_dict()
        )

    @app.get("/api/runs/{run}/snapshots")
    def snapshots(run: str) -> Response:
        return guard(
            lambda: [
                s.model_dump(mode="json", exclude={"schema_json", "statistics"})
                for s in replay.repo.store.list_snapshots(replay.resolve(run))
            ]
        )

    @app.get("/api/snapshots/{snapshot_id}/preview")
    def preview(snapshot_id: str, limit: int = 20) -> Response:
        def f() -> Any:
            s = replay.repo.store.get_snapshot(snapshot_id)
            return {
                "schema": replay.inspector.schema(s),
                "preview": replay.inspector.preview(s, limit=limit).as_dict() if s.has_rows else None,
                "kind": s.kind.value,
                "capability": s.capability.value,
            }

        return guard(f)

    @app.get("/api/compare")
    def compare(baseline: str, candidate: str) -> Response:
        return guard(lambda: replay.compare(baseline, candidate).as_dict())

    @app.get("/api/branches")
    def branches() -> Response:
        return guard(lambda: [b.describe() | {"runs": [r.run_id for r in b.history()]} for b in replay.branches.list()])

    @app.get("/api/storage")
    def storage() -> Response:
        return guard(
            lambda: (
                replay.storage_usage()
                | {"recommendations": replay.storage_recommendations(), "cleanup_candidates": replay.gc.find_orphans()}
            )
        )

    @app.get("/api/health")
    def health() -> Response:
        return j({"ok": True, "repository": replay.repo.id})

    return app


def serve(replay: SparkReplay, *, host: str = "127.0.0.1", port: int = 8765, token_env: str | None = None) -> None:
    token = os.environ.get(token_env) if token_env else None
    if token_env and not token:
        raise ConfigurationError(f"environment variable {token_env} is empty")
    if not _loopback(host) and not token:
        raise ConfigurationError(
            f"refusing to serve on {host} without an access token: pass --token-env NAME (the token is read from that variable)"
        )
    try:
        import uvicorn
    except ImportError as exc:
        raise OptionalDependencyError("The dashboard", "dashboard", "uvicorn") from exc
    uvicorn.run(create_app(replay, token=token), host=host, port=port, log_level="warning")
