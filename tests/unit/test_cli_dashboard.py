import json

import pyarrow as pa
import pytest
from typer.testing import CliRunner

from helpers import make_run
from wisen_sparkreplay.cli import S, app

runner = CliRunner()


@pytest.fixture(autouse=True)
def _reset():
    S._replay = None
    yield
    if S._replay is not None:
        S._replay.close()
    S._replay = None


def cli(*args):
    return runner.invoke(app, list(args), catch_exceptions=False)


def test_init_doctor_and_offline_commands(tmp_path):
    repo = str(tmp_path / "r")
    assert cli("init", repo).exit_code == 0
    from wisen_sparkreplay import SparkReplay

    r = SparkReplay(repository=repo)
    make_run(r.repo, "run_a", tables={"out": pa.table({"id": [1, 2]})})
    make_run(r.repo, "run_b", tables={"out": pa.table({"id": [2, 1]})})
    r.close()
    res = cli("--repo", repo, "-o", "json", "doctor")
    assert res.exit_code == 0 and json.loads(res.stdout)["runs"] == 2
    res = cli("--repo", repo, "-o", "json", "history")
    assert {x["run_id"] for x in json.loads(res.stdout)} == {"run_a", "run_b"}
    assert cli("--repo", repo, "runs", "inspect", "run_a").exit_code == 0
    assert "flowchart LR" in cli("--repo", repo, "graph", "run_a", "--format", "mermaid").stdout
    assert cli("--repo", repo, "snapshots", "verify", "run_a/out").exit_code == 0
    res = cli("--repo", repo, "-o", "json", "diff", "run_a/out", "run_b/out", "--engine", "duckdb")
    assert res.exit_code == 0 and json.loads(res.stdout)["equal"] is True
    res = cli("--repo", repo, "-o", "json", "validate", "run_a", "run_b")
    assert json.loads(res.stdout)["checks"]
    assert cli("--repo", repo, "tag", "run_a", "baseline-v1").exit_code == 0
    assert cli("--repo", repo, "commit", "run_a", "-m", "ok").exit_code == 0
    res = cli("--repo", repo, "-o", "json", "gc", "plan", "--older-than", "0d")
    plan = json.loads(res.stdout)
    assert {r["run_id"] for r in plan["protected"]} >= {"run_a"}
    out = tmp_path / "b.sparkreplay"
    assert cli("--repo", repo, "bundle", "export", "run_b", "--out", str(out)).exit_code == 0
    assert cli("--repo", repo, "bundle", "verify", str(out)).exit_code == 0
    assert cli("--repo", repo, "-o", "json", "rules", "list").exit_code == 0
    assert (
        cli(
            "--repo", repo, "report", "generate", "run_a", "--format", "html", "--out", str(tmp_path / "r.html")
        ).exit_code
        == 0
    )
    html = (tmp_path / "r.html").read_text(encoding="utf-8")
    assert "Executive summary" in html and "<script" not in html and "PySpark Course" in html
    res = cli("--repo", repo, "replay", "run_a", "--dry-run")
    assert res.exit_code == 4  # the synthetic source is not replayable: unsupported
    res = runner.invoke(app, ["--repo", repo, "replay", "run_a", "--approve"])
    assert res.exit_code != 0 and "spark-master" in str(res.exception)
    assert "github" in cli("ci", "template", "github").stdout or cli("ci", "template", "github").exit_code == 0


def test_debugger_reads_commands_from_stdin(tmp_path):
    repo = str(tmp_path / "r")
    from wisen_sparkreplay import SparkReplay

    r = SparkReplay(repository=repo)
    make_run(r.repo, "run_a", tables={"out": pa.table({"id": [1, 2]})})
    r.close()
    res = runner.invoke(
        app,
        ["--repo", repo, "debug", "run_a"],
        input="steps\ngoto out\nshow 1\nprev\nschema\nquit\n",
        catch_exceptions=False,
    )
    assert res.exit_code == 0 and "captured" in res.stdout


def test_dashboard_api(tmp_path):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from wisen_sparkreplay import SparkReplay
    from wisen_sparkreplay.dashboard import create_app, serve
    from wisen_sparkreplay.exceptions import ConfigurationError

    r = SparkReplay(repository=tmp_path / "r")
    make_run(r.repo, "run_a", tables={"out": pa.table({"id": [1, 2]})})
    client = TestClient(create_app(r))
    assert "wisen-sparkreplay" in client.get("/").text
    runs = client.get("/api/runs").json()
    assert runs[0]["run_id"] == "run_a"
    assert client.get("/api/runs/run_a/graph").json()["nodes"]
    snap = client.get("/api/runs/run_a/snapshots").json()[0]
    assert client.get(f"/api/snapshots/{snap['snapshot_id']}/preview").json()["preview"]["rows"]
    assert client.get("/api/runs/run_a/plan").json()["status"] == "unsupported"
    assert client.get("/api/runs/nope").status_code == 404
    secured = TestClient(create_app(r, token="s3cret"))
    assert secured.get("/api/runs").status_code == 401
    assert secured.get("/api/runs", headers={"Authorization": "Bearer s3cret"}).status_code == 200
    with pytest.raises(ConfigurationError, match="without an access token"):
        serve(r, host="0.0.0.0")  # noqa: S104 - verifies the refusal
    r.close()
