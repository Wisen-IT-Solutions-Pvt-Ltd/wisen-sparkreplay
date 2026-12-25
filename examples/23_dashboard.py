"""Start the read-only dashboard on 127.0.0.1 (Ctrl+C to stop). Run 01 first."""

import sys

from _common import OUT

from wisen_sparkreplay import SparkReplay
from wisen_sparkreplay.dashboard import create_app, serve

replay = SparkReplay(repository=OUT / "01", create=False)
if "--check" in sys.argv:  # used by the docs build: exercise the API without serving
    from fastapi.testclient import TestClient

    client = TestClient(create_app(replay))
    print(client.get("/api/runs").json()[0]["run_id"], client.get("/api/runs/run_001/readiness").status_code)
else:
    serve(replay, host="127.0.0.1", port=8765)
