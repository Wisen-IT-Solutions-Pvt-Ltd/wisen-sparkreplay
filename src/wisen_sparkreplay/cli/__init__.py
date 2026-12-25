"""``sparkreplay`` command-line interface.

Exit codes: 0 success / passed, 1 failed check or validation, 2 inconclusive, 3 usage or
configuration error, 4 unsupported replay, 5 approval required.

Commands that need Spark (replay execution, recovery, recompute) start a *local* Spark
session only when ``--spark-master`` is given explicitly; otherwise they stop with an error.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

import typer
import yaml
from rich.console import Console
from rich.table import Table

from .._version import __version__
from ..exceptions import ApprovalRequiredError, ConfigurationError, NotFoundError, SparkReplayError, UnsafeArchiveError
from ..utils.jsonutil import dumps
from ..utils.timeutil import parse_duration

app = typer.Typer(
    name="sparkreplay",
    help="Execution recording, time-travel debugging and replay for Apache PySpark.",
    no_args_is_help=True,
    add_completion=True,
)
runs_app = typer.Typer(help="Recorded runs.", no_args_is_help=True)
snaps_app = typer.Typer(help="Dataset snapshots.", no_args_is_help=True)
det_app = typer.Typer(help="Nondeterminism analysis.", no_args_is_help=True)
env_app = typer.Typer(help="Execution environments.", no_args_is_help=True)
branch_app = typer.Typer(help="Execution branches.", no_args_is_help=True)
storage_app = typer.Typer(help="Repository storage.", no_args_is_help=True)
gc_app = typer.Typer(help="Retention and garbage collection (dry run by default).", no_args_is_help=True)
bundle_app = typer.Typer(help="Portable execution bundles.", no_args_is_help=True)
rules_app = typer.Typer(help="Diagnostic rules.", no_args_is_help=True)
report_app = typer.Typer(help="Reports.", no_args_is_help=True)
ci_app = typer.Typer(help="CI/CD regression gates.", no_args_is_help=True)
tags_app = typer.Typer(help="Tags.", no_args_is_help=True)
commits_app = typer.Typer(help="Commits.", no_args_is_help=True)
plugins_app = typer.Typer(help="Installed plugins.", no_args_is_help=True)
for sub, name in (
    (runs_app, "runs"),
    (snaps_app, "snapshots"),
    (det_app, "determinism"),
    (env_app, "environment"),
    (branch_app, "branch"),
    (storage_app, "storage"),
    (gc_app, "gc"),
    (bundle_app, "bundle"),
    (rules_app, "rules"),
    (report_app, "report"),
    (ci_app, "ci"),
    (tags_app, "tags"),
    (commits_app, "commits"),
    (plugins_app, "plugins"),
):
    app.add_typer(sub, name=name)

console = Console()
err = Console(stderr=True)


class State:
    repo: str | None = None
    config: str | None = None
    profile: str | None = None
    overrides: list[str] = []
    output: str = "human"
    quiet: bool = False
    spark_master: str | None = None
    _replay: Any = None


S = State()


@app.callback()
def _main(
    repo: str = typer.Option(
        None, "--repo", "-r", envvar="SPARKREPLAY_REPO", help="Replay repository directory (default ./spark-replay)."
    ),
    config: str = typer.Option(None, "--config", "-c", envvar="SPARKREPLAY_CONFIG", help="Policy YAML file."),
    profile: str = typer.Option(None, "--profile", help="Policy profile."),
    set_: list[str] = typer.Option([], "--set", help="Policy override section.key=value (repeatable)."),
    output: str = typer.Option("human", "--output", "-o", help="human, json or yaml."),
    quiet: bool = typer.Option(False, "--quiet", "-q"),
    verbose: int = typer.Option(0, "--verbose", "-v", count=True),
    spark_master: str = typer.Option(
        None,
        "--spark-master",
        envvar="SPARKREPLAY_SPARK_MASTER",
        help="Start a Spark session with this master (e.g. local[4]) for commands that need Spark.",
    ),
) -> None:
    S.repo, S.config, S.profile, S.overrides, S.output, S.quiet, S.spark_master = (
        repo,
        config,
        profile,
        list(set_),
        output,
        quiet,
        spark_master,
    )
    logging.basicConfig(level=logging.WARNING - 10 * min(verbose, 2), format="%(levelname)s %(name)s: %(message)s")
    if output not in ("human", "json", "yaml"):
        raise typer.BadParameter("--output must be human, json or yaml")


def _repo_path() -> str:
    return S.repo or "./spark-replay"


def replay_obj(*, spark: bool = False) -> Any:
    from ..replay_api import SparkReplay

    if S._replay is not None and (not spark or S._replay.spark is not None):
        return S._replay
    session = None
    if spark:
        if not S.spark_master:
            raise ConfigurationError(
                "this command needs Spark: pass --spark-master local[*] (or set SPARKREPLAY_SPARK_MASTER)"
            )
        try:
            from pyspark.sql import SparkSession
        except ImportError as exc:
            raise ConfigurationError('PySpark is not installed: pip install "wisen-sparkreplay[spark]"') from exc
        session = (
            SparkSession.builder.master(S.spark_master)
            .appName("sparkreplay-cli")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    path = _repo_path()
    if not (Path(path) / "repository.json").exists():
        raise ConfigurationError(f"no replay repository at {path} (create one with `sparkreplay init {path}`)")
    S._replay = SparkReplay(
        spark=session, repository=path, config=S.config, profile=S.profile, overrides=S.overrides or None, create=False
    )
    return S._replay


def emit(data: Any, human: Any = None) -> None:
    if S.output == "json":
        sys.stdout.write(dumps(data) + "\n")
    elif S.output == "yaml":
        sys.stdout.write(yaml.safe_dump(json.loads(dumps(data)), sort_keys=False, allow_unicode=True))
    elif not S.quiet:
        if callable(human):
            human()
        elif human is not None:
            console.print(human)
        else:
            console.print_json(dumps(data))


def _print_lines(lines: list[Any]) -> None:
    for line in lines:
        console.print(line)


def _fail(code: int, message: str) -> None:
    err.print(f"[red]error:[/] {message}")
    raise typer.Exit(code)


def main() -> None:
    try:
        app()
    except ApprovalRequiredError as exc:
        err.print(f"[yellow]approval required:[/] {exc}")
        sys.exit(5)
    except (ConfigurationError, NotFoundError, UnsafeArchiveError, ValueError) as exc:
        err.print(f"[red]error:[/] {exc}")
        sys.exit(3)
    except SparkReplayError as exc:
        err.print(f"[red]error:[/] {exc}")
        sys.exit(1)


# ---------------------------------------------------------------------------- basics


@app.command()
def version() -> None:
    """Show the package version."""
    emit({"version": __version__}, f"wisen-sparkreplay {__version__}")


@app.command()
def init(path: str = typer.Argument("./spark-replay")) -> None:
    """Create a replay repository (with a commented default policy.yaml)."""
    from ..repository import Repository

    repo = Repository.init(path)
    emit({"repository": str(repo.path), "id": repo.id}, f"initialized replay repository {repo.path} ({repo.id})")


@app.command()
def doctor() -> None:
    """Check the installation, optional dependencies and the repository."""
    import importlib.util
    import platform

    checks: dict[str, Any] = {"python": platform.python_version(), "wisen-sparkreplay": __version__}
    for mod in (
        "pyspark",
        "pyarrow",
        "duckdb",
        "fastapi",
        "uvicorn",
        "fsspec",
        "delta",
        "anthropic",
        "openai",
        "zstandard",
    ):
        checks[mod] = "installed" if importlib.util.find_spec(mod) else "not installed"
    checks["JAVA_HOME"] = os.environ.get("JAVA_HOME") or "not set"
    from ..operations import catalog
    from ..rules import default_registry

    checks["replayable_operations"] = len(catalog())
    checks["diagnostic_rules"] = len(default_registry())
    path = Path(_repo_path())
    if (path / "repository.json").exists():
        r = replay_obj()
        ok, problems = r.repo.audit.verify()
        checks["repository"] = str(r.repo.path)
        checks["runs"] = r.repo.store.count_runs()
        checks["metadata_schema"] = r.repo.db.schema_version()
        checks["full_text_search"] = r.repo.db.fts
        checks["audit_chain"] = "ok" if ok else problems[:3]
    else:
        checks["repository"] = f"none at {path}"
    emit(checks, lambda: _print_lines([f"{k:24} {v}" for k, v in checks.items()]))


# ---------------------------------------------------------------------------- runs


def _runs_table(runs: list[Any]) -> Table:
    t = Table("run", "pipeline", "kind", "status", "created", "branch", "fidelity", "validation")
    for r in runs:
        info = getattr(r, "info", r)
        t.add_row(
            info.run_id,
            info.pipeline,
            info.kind.value,
            info.status.value,
            info.created_at[:19],
            info.branch or "",
            "" if info.fidelity is None else f"{info.fidelity:.0f}",
            info.validation_status or "",
        )
    return t


@app.command()
def history(
    pipeline: str = typer.Option(None, "--pipeline", "-p"),
    limit: int = typer.Option(50, "--limit", "-n"),
    status: str = typer.Option(None, "--status"),
) -> None:
    """Execution history (newest first)."""
    r = replay_obj()
    runs = r.repo.store.list_runs(pipeline=pipeline, status=status, limit=limit)
    emit([x.model_dump(mode="json") for x in runs], lambda: console.print(_runs_table(runs)))


@runs_app.command("list")
def runs_list(
    pipeline: str = typer.Option(None, "--pipeline", "-p"),
    status: str = typer.Option(None),
    branch: str = typer.Option(None),
    kind: str = typer.Option(None),
    limit: int = typer.Option(50, "-n"),
    offset: int = typer.Option(0),
) -> None:
    """List runs with filters and pagination."""
    r = replay_obj()
    runs = r.repo.store.list_runs(
        pipeline=pipeline, status=status, branch=branch, kind=kind, limit=limit, offset=offset
    )
    emit([x.model_dump(mode="json") for x in runs], lambda: console.print(_runs_table(runs)))


@runs_app.command("show")
def runs_show(run: str) -> None:
    """Run metadata, lifecycle transitions and coverage."""
    r = replay_obj()
    info = r.repo.run(run)
    data = {
        **info.model_dump(mode="json"),
        "transitions": [t.model_dump(mode="json") for t in r.repo.store.transitions(info.run_id)],
        "tags": [t.name for t in r.repo.store.list_refs("tag", target_id=info.run_id)],
    }
    emit(data)


@runs_app.command("inspect")
def runs_inspect(run: str) -> None:
    """Steps, snapshots, sources and actions of a run."""
    r = replay_obj()
    rid = r.resolve(run)
    g = r.graph(rid).to_dict()
    data = {
        "run": rid,
        "graph": g,
        "sources": [s.model_dump(mode="json", exclude={"files"}) for s in r.repo.store.list_sources(rid)],
        "actions": [a.model_dump(mode="json") for a in r.repo.store.list_actions(rid)],
    }

    def human() -> None:
        t = Table("step", "op", "kind", "replayable", "snapshots", "detail")
        for n in g["nodes"]:
            t.add_row(
                n["name"],
                n["op"],
                n["kind"],
                "yes" if n["replayable"] else "no",
                ", ".join(s["name"] for s in n["snapshots"]),
                (n["display"] or "")[:60],
            )
        console.print(t)

    emit(data, human)


@runs_app.command("search")
def runs_search(
    query: str,
    pipeline: str = typer.Option(None),
    status: str = typer.Option(None),
    limit: int = typer.Option(50, "-n"),
) -> None:
    """Full-text search over run metadata (step names, sources, tags, failures)."""
    r = replay_obj()
    hits = r.runs.search(query, pipeline=pipeline, status=status, limit=limit)
    emit([h.as_dict() for h in hits], lambda: console.print(_runs_table([h.run for h in hits])))


@app.command()
def graph(run: str, format: str = typer.Option("table", "--format", "-f", help="table, json, dot or mermaid")) -> None:
    """The recorded transformation graph."""
    r = replay_obj()
    g = r.graph(run)
    if format == "dot":
        sys.stdout.write(g.to_dot() + "\n")
    elif format == "mermaid":
        sys.stdout.write(g.to_mermaid() + "\n")
    elif format == "json" or S.output != "human":
        emit(g.to_dict())
    else:
        for layer, ids in enumerate(g.layers()):
            console.print(
                f"[bold]{layer}[/]  "
                + "   ".join(
                    f"{g.nodes[i].name}({g.nodes[i].op})" + (" [green]\u25cf[/]" if g.exact_snapshot(i) else "")
                    for i in ids
                )
            )
        console.print("[green]\u25cf[/] = complete full snapshot")


@app.command()
def timeline(
    run: str,
    kind: list[str] = typer.Option([], "--kind"),
    category: str = typer.Option(None, help="transformation, failure, snapshot, action, breakpoint"),
    step: str = typer.Option(None),
    text: str = typer.Option(None, "--search"),
    import_event_log: str = typer.Option(None, "--import-event-log", help="Import a Spark event log first."),
) -> None:
    """Chronological events (driver order) with their origins."""
    r = replay_obj()
    if import_event_log:
        counts = r.import_event_log(run, import_event_log)
        err.print(f"imported {counts}")
    entries = r.timeline(run).entries(kinds=kind or None, category=category, node=step, text=text)

    def human() -> None:
        t = Table("#", "time", "origin", "event", "step", "summary")
        for e in entries:
            t.add_row(str(e.seq), e.ts[11:23], e.origin, e.kind, e.node or "", e.summary[:80])
        console.print(t)

    emit([e.as_dict() for e in entries], human)


# ---------------------------------------------------------------------------- snapshots


@snaps_app.command("list")
def snapshots_list(run: str) -> None:
    r = replay_obj()
    snaps = r.repo.store.list_snapshots(r.resolve(run))

    def human() -> None:
        t = Table("id", "name", "kind", "status", "capability", "rows", "bytes", "role")
        for s in snaps:
            t.add_row(
                s.snapshot_id,
                s.name,
                s.kind.value,
                s.status.value,
                s.capability.value,
                str(s.row_count),
                str(s.bytes),
                s.role.value,
            )
        console.print(t)

    emit([s.model_dump(mode="json", exclude={"schema_json"}) for s in snaps], human)


@snaps_app.command("inspect")
def snapshots_inspect(
    snapshot: str,
    rows: int = typer.Option(10, "--rows", "-n"),
    profile: bool = typer.Option(False, help="Column profile from Parquet footers."),
    scan: bool = typer.Option(False, help="Full-scan profile with DuckDB."),
) -> None:
    """Schema, bounded preview (sensitive columns masked) and optional profile, offline."""
    r = replay_obj()
    s = r._snapshot_ref(snapshot)
    data: dict[str, Any] = {
        "snapshot": s.model_dump(mode="json", exclude={"schema_json"}),
        "schema": r.inspector.schema(s),
    }
    pv = None
    if s.has_rows:
        pv = r.inspector.preview(s, limit=rows)
        data["preview"] = pv.as_dict()
        if profile or scan:
            data["profile"] = r.inspector.profile_scan(s) if scan else r.inspector.profile_metadata(s)

    def human() -> None:
        console.print(
            f"[bold]{s.run_id}/{s.name}[/] {s.kind.value} {s.status.value} capability={s.capability.value} rows={s.row_count}"
        )
        for f in data["schema"]:
            console.print(f"  {f['name']}: {f['type']}")
        if pv:
            pv.show(console)
        if "profile" in data:
            console.print_json(dumps(data["profile"]))

    emit(data, human)


@snaps_app.command("verify")
def snapshots_verify(snapshot: str) -> None:
    """Re-hash the snapshot's files and compare them with its manifest."""
    r = replay_obj()
    rep = r.snapshots.verify(r._snapshot_ref(snapshot))
    emit(
        rep.as_dict(),
        lambda: console.print(
            ("[green]ok[/]" if rep.ok else "[red]FAILED[/]")
            + f" {rep.checked_files} file(s) "
            + "; ".join(rep.problems)
        ),
    )
    if not rep.ok:
        raise typer.Exit(1)


# ---------------------------------------------------------------------------- debugging


def _lines() -> Any:
    if not sys.stdin.isatty():
        yield from sys.stdin
        return
    while True:
        try:
            yield input("(sparkreplay) ")
        except EOFError:
            return


@app.command()
def debug(run: str) -> None:
    """Interactive time-travel debugger (commands: steps, goto NAME, next, prev, back, forward, where, schema, show [N], stats, compare-next, compare-prev, events, errors, quit)."""
    r = replay_obj()
    d = r.debug(run)
    d.where()
    for line in _lines():
        cmd, _, arg = line.strip().partition(" ")
        try:
            if cmd in ("q", "quit", "exit"):
                break
            if cmd == "steps":
                for s in d.steps():
                    console.print(f"{s['position']:3} {s['step']:30} {s['op']:12} {s['kind']}")
            elif cmd == "goto":
                d.goto(arg)
                d.where()
            elif cmd in ("next", "n"):
                d.next()
                d.where()
            elif cmd in ("prev", "previous", "p"):
                d.previous()
                d.where()
            elif cmd == "back":
                d.back()
                d.where()
            elif cmd == "forward":
                d.forward()
                d.where()
            elif cmd == "where":
                d.where()
            elif cmd == "schema":
                d.schema()
            elif cmd == "show":
                d.show(int(arg) if arg else 10)
            elif cmd == "stats":
                console.print_json(dumps(d.statistics()))
            elif cmd == "compare-next":
                d.compare_next()
            elif cmd == "compare-prev":
                d.compare_previous()
            elif cmd == "events":
                for e in d.events():
                    console.print(f"{e['seq']} {e['kind']} {e['summary']}")
            elif cmd == "errors":
                for e in d.exceptions():
                    console.print(f"{e['seq']} {e['kind']} {e['summary']}")
            elif cmd:
                console.print(f"unknown command {cmd!r}")
        except SparkReplayError as exc:
            console.print(f"[red]{exc}[/]")


# ---------------------------------------------------------------------------- replay & recovery


@app.command("replay")
def replay_cmd(
    run: str,
    mode: str = typer.Option(None, "--mode", help="strict, compatible, best_effort, snapshot_only, metadata_only"),
    from_: str = typer.Option(None, "--from", help="Replay from this step."),
    to: str = typer.Option(None, "--to", help="Replay up to this step."),
    target: list[str] = typer.Option([], "--target"),
    no_reuse: bool = typer.Option(False, "--no-reuse", help="Recompute instead of reusing snapshots."),
    allow_source_reread: bool = typer.Option(False, "--allow-source-reread"),
    validate: bool = typer.Option(True, "--validate/--no-validate"),
    dry_run: bool = typer.Option(False, "--dry-run"),
    approve: bool = typer.Option(False, "--approve", help="Execute the replay (without it only the plan is shown)."),
    register: list[str] = typer.Option(
        [], "--register", help="Import a module that registers functions/UDFs (trusted local code)."
    ),
) -> None:
    """Plan (default) or execute (--approve) a replay."""
    import importlib

    for mod in register:
        importlib.import_module(mod)
    execute = approve and not dry_run
    r = replay_obj(spark=execute)
    kw = {
        "mode": mode,
        "from_transformation": from_,
        "to_transformation": to,
        "targets": target or None,
        "reuse_snapshots": not no_reuse,
        "allow_source_reread": allow_source_reread,
    }
    if not execute:
        plan = r.plan_replay(run, **kw)
        emit(plan.as_dict(), lambda: plan.preview(console))
        if plan.status == "unsupported":
            raise typer.Exit(4)
        return
    res = r.replay(run, validate=validate, approved=True, **kw)
    emit(res.as_dict(), lambda: res.summary(console))
    if res.status == "unsupported":
        raise typer.Exit(4)
    if res.status != "completed":
        raise typer.Exit(1)
    if res.validation is not None and res.validation.outcome.value != "passed":
        raise typer.Exit(1 if res.validation.outcome.value == "failed" else 2)


@app.command()
def recover(
    run: str,
    dry_run: bool = typer.Option(True, "--dry-run/--execute"),
    approve: bool = typer.Option(False, "--approve"),
    register: list[str] = typer.Option([], "--register"),
) -> None:
    """Recovery plan from persisted boundaries (execution needs --execute --approve)."""
    import importlib

    for mod in register:
        importlib.import_module(mod)
    execute = not dry_run and approve
    r = replay_obj(spark=execute)
    plan = r.create_recovery_plan(run)
    if not execute:
        emit(plan.as_dict(), lambda: plan.preview(console))
        return
    res = r.recover(plan, approved=True)
    emit(res.as_dict(), lambda: res.summary(console))
    if res.status != "completed":
        raise typer.Exit(1)


# ---------------------------------------------------------------------------- comparison & validation


@app.command()
def compare(
    baseline: str,
    candidate: str,
    data: bool = typer.Option(False, "--data", help="Also compare captured outputs row by row."),
    key: list[str] = typer.Option([], "--key"),
) -> None:
    """Compare two runs (structure, outputs, environment, performance)."""
    r = replay_obj()
    cmp = r.compare(baseline, candidate)
    out = cmp.as_dict()
    if data:
        out["data"] = cmp.show_data_differences(
            keys=key or None, console=Console(quiet=True) if S.output != "human" else console
        )
    emit(out, lambda: cmp.show_changes(console))


@app.command()
def diff(
    left: str,
    right: str,
    key: list[str] = typer.Option([], "--key", "-k"),
    tolerance: float = typer.Option(0.0, "--tolerance"),
    engine: str = typer.Option("auto"),
    limit: int = typer.Option(20, "--limit"),
    mode: str = typer.Option("rows", help="rows, count or fingerprint"),
) -> None:
    """Compare two snapshots (snapshot ids or RUN/NAME); offline with DuckDB unless --spark-master is set."""
    r = replay_obj(spark=bool(S.spark_master) and engine != "duckdb")
    res = r.diff(
        left,
        right,
        keys=key or None,
        numeric_tolerance=tolerance,
        engine=engine if engine != "auto" or r.spark else "duckdb",
        sample_limit=limit,
        mode=mode,
    )

    def human() -> None:
        res.summary(console)
        res.show_differences(limit, console)

    emit(res.as_dict(), human)
    if res.equal is False:
        raise typer.Exit(1)


@app.command()
def validate(
    original: str,
    replayed: str,
    rows: str = typer.Option(None, "--rows"),
    key: list[str] = typer.Option([], "--key"),
    tolerance: float = typer.Option(None, "--tolerance"),
    junit: str = typer.Option(None, "--junit"),
    engine: str = typer.Option(None),
) -> None:
    """Validate a replay (or second run) against an original under the configured policy."""
    r = replay_obj(spark=bool(S.spark_master))
    pol: dict[str, Any] = {}
    if rows:
        pol["rows"] = rows
    if key:
        pol["keys"] = key
    if tolerance is not None:
        pol["numeric_tolerance"] = tolerance
    if engine:
        pol["engine"] = engine
    elif r.spark is None:
        pol["engine"] = "duckdb"
    v = r.validate(original, replayed, policy=pol)
    if junit:
        Path(junit).write_text(v.junit_xml(), encoding="utf-8")
    emit(v.as_dict(), lambda: v.summary(console))
    raise typer.Exit({"passed": 0, "failed": 1}.get(v.outcome.value, 2))


@det_app.command("analyze")
def determinism_analyze(run: str) -> None:
    r = replay_obj()
    rep = r.analyze_determinism(run)
    emit(rep.as_dict(), lambda: rep.show_findings(console))


@app.command()
def readiness(run: str) -> None:
    """Explainable replay readiness and observed fidelity scores."""
    r = replay_obj()
    rep = r.readiness(run)
    emit(rep.as_dict(), lambda: rep.show(console))


# ---------------------------------------------------------------------------- environment


@env_app.command("inspect")
def environment_inspect(run: str) -> None:
    r = replay_obj()
    ev = r.environment(run)
    if ev.manifest is None:
        _fail(1, "no environment manifest recorded")
    m = ev.manifest
    assert m is not None
    emit(
        m.model_dump(mode="json"),
        lambda: _print_lines([f"{k:22} {v.value!s:30} [{v.provenance.value}]" for k, v in m.values.items()]),
    )


@env_app.command("compare")
def environment_compare(
    run_a: str, run_b: str = typer.Argument(None, help="Second run (default: the current environment).")
) -> None:
    r = replay_obj()
    ev = r.environment(run_a)
    cmp = ev.compare(run_b) if run_b else ev.compare_current()

    def human() -> None:
        t = Table("category", "key", "recorded", "other", "severity", "impact")
        for d in cmp.differences:
            t.add_row(d.category, d.key, str(d.before), str(d.after), d.severity.value, d.impact[:60])
        console.print(t if cmp.differences else "no differences")

    emit(cmp.as_dict(), human)


@env_app.command("export")
def environment_export(
    run: str,
    out: str = typer.Option("environment.json", "--out"),
    requirements: str = typer.Option(None, "--requirements"),
    dockerfile: str = typer.Option(None, "--dockerfile"),
) -> None:
    """Export the environment manifest and reproduction candidates (nothing is installed)."""
    r = replay_obj()
    ev = r.environment(run)
    ev.export(out)
    if requirements:
        Path(requirements).write_text(ev.requirements(), encoding="utf-8")
    if dockerfile:
        Path(dockerfile).write_text(ev.dockerfile(), encoding="utf-8")
    emit({"environment": out, "requirements": requirements, "dockerfile": dockerfile}, f"wrote {out}")


# ---------------------------------------------------------------------------- branches, commits, tags


@branch_app.command("create")
def branch_create(
    name: str,
    from_: str = typer.Option(..., "--from"),
    step: str = typer.Option(None, "--step"),
    parent: str = typer.Option(None),
    description: str = typer.Option(None),
) -> None:
    r = replay_obj()
    b = r.branch(name, from_run=from_, from_transformation=step, parent=parent, description=description)
    emit(b.describe(), f"created branch {name} from {b.base_run}" + (f" at {step}" if step else ""))


@branch_app.command("list")
def branch_list() -> None:
    r = replay_obj()
    bs = r.branches.list()
    emit(
        [b.describe() for b in bs],
        lambda: _print_lines(
            [f"{b.name:30} base={b.base_run} step={b.base_step or '-'} head={b.head_run or '-'}" for b in bs]
        ),
    )


@branch_app.command("delete")
def branch_delete(name: str, force: bool = typer.Option(False, "--force")) -> None:
    r = replay_obj()
    r.branches.delete(name, force=force)
    emit({"deleted": name}, f"deleted branch {name} (runs kept)")


@app.command()
def commit(run: str, message: str = typer.Option(..., "--message", "-m"), author: str = typer.Option(None)) -> None:
    """Create an immutable, content-addressed commit of a run."""
    r = replay_obj()
    c = r.commit(run, message, author=author)
    emit(c.model_dump(mode="json"), f"commit {c.commit_id[:12]} ({c.run_id})")


@commits_app.command("log")
def commits_log(ref: str) -> None:
    r = replay_obj()
    log = r.commits.log(ref)
    emit(
        [c.model_dump(mode="json") for c in log],
        lambda: _print_lines([f"{c.commit_id[:12]} {c.created_at[:19]} {c.run_id} {c.message}" for c in log]),
    )


@commits_app.command("verify")
def commits_verify(ref: str, deep: bool = typer.Option(False, "--deep")) -> None:
    r = replay_obj()
    ok, problems = r.commits.verify(ref, deep=deep)
    emit({"ok": ok, "problems": problems}, "[green]ok[/]" if ok else "[red]FAILED[/] " + "; ".join(problems))
    if not ok:
        raise typer.Exit(1)


@app.command()
def tag(run: str, name: str, kind: str = typer.Option("named"), force: bool = typer.Option(False, "--force")) -> None:
    """Tag a run (tags are protected; moving one needs --force)."""
    r = replay_obj()
    t = r.tag(run_id=run, name=name, kind=kind, force=force)
    emit(t.model_dump(mode="json"), f"tag {name} -> {t.target_id}")


@tags_app.command("list")
def tags_list(kind: str = typer.Option(None)) -> None:
    r = replay_obj()
    ts = r.tags.list(kind=kind)
    emit(
        [t.model_dump(mode="json") for t in ts],
        lambda: _print_lines([f"{t.name:30} {t.meta.get('kind', ''):10} {t.target_kind} {t.target_id}" for t in ts]),
    )


@tags_app.command("history")
def tags_history(name: str = typer.Argument(None)) -> None:
    r = replay_obj()
    emit(r.tags.history(name))


# ---------------------------------------------------------------------------- storage & gc


@storage_app.command("usage")
def storage_usage_cmd() -> None:
    r = replay_obj()
    u = r.storage_usage()
    u["recommendations"] = r.storage_recommendations()
    emit(u)


def _days(text: str | None) -> float | None:
    if text is None:
        return None
    return parse_duration(text).total_seconds() / 86400


@gc_app.command("plan")
def gc_plan(
    older_than: str = typer.Option(None, "--older-than", help="e.g. 30d"),
    pipeline: str = typer.Option(None),
    keep_last: int = typer.Option(None),
    no_orphans: bool = typer.Option(False),
) -> None:
    """Plan a garbage collection (dry run: nothing is deleted)."""
    r = replay_obj()
    plan = r.gc.plan(
        older_than_days=_days(older_than), pipeline=pipeline, keep_last=keep_last, include_orphans=not no_orphans
    )
    emit(plan.as_dict(), lambda: plan.preview(console))


@gc_app.command("apply")
def gc_apply(
    plan_id: str, approve: bool = typer.Option(False, "--approve"), purge_metadata: bool = typer.Option(False)
) -> None:
    """Apply a saved plan (requires --approve; protections are re-checked)."""
    r = replay_obj()
    result = r.gc.apply(plan_id, approved=approve, purge_metadata=purge_metadata)
    emit(
        result,
        f"archived {len(result['archived_runs'])} run(s), freed {result['freed_bytes']} bytes, skipped {len(result['skipped'])}",
    )


# ---------------------------------------------------------------------------- bundles


@bundle_app.command("export")
def bundle_export(
    run: str,
    out: str = typer.Option(None, "--out"),
    include_snapshots: bool = typer.Option(False, "--include-snapshots"),
    no_redact: bool = typer.Option(False, "--no-redact"),
) -> None:
    r = replay_obj()
    rid = r.resolve(run)
    path = out or f"{rid}.sparkreplay"
    info = r.export_bundle(rid, path, include_snapshots=include_snapshots, redact_sensitive=not no_redact)
    emit(info.as_dict(), f"wrote {path} (replayable: {info.replayable})")


@bundle_app.command("inspect")
def bundle_inspect(path: str) -> None:
    from ..bundles import inspect_bundle

    info = inspect_bundle(path)
    emit(info.as_dict())


@bundle_app.command("verify")
def bundle_verify(path: str) -> None:
    from ..bundles import verify_bundle

    info = verify_bundle(path)
    emit(
        info.as_dict(),
        lambda: console.print("[green]ok[/]" if info.ok else "[red]FAILED[/] " + "; ".join(info.problems[:10])),
    )
    if not info.ok:
        raise typer.Exit(1)


@bundle_app.command("import")
def bundle_import(path: str, run_id: str = typer.Option(None, "--run-id")) -> None:
    r = replay_obj()
    rid = r.import_bundle(path, run_id=run_id)
    emit({"run_id": rid}, f"imported as {rid}")


# ---------------------------------------------------------------------------- rules, reports, ci, plugins


@rules_app.command("list")
def rules_list(category: str = typer.Option(None)) -> None:
    from ..rules import default_registry

    reg = default_registry()
    rules = [x.describe() for x in reg if not category or x.category == category]
    emit(rules, lambda: _print_lines([f"{x['id']:7} {x['severity']:8} {x['category']:16} {x['name']}" for x in rules]))


@rules_app.command("run")
def rules_run(
    run: str,
    baseline: str = typer.Option(None),
    verify: bool = typer.Option(False, "--verify"),
    current: bool = typer.Option(False, "--current-environment"),
) -> None:
    """Run the diagnostics on a run."""
    r = replay_obj(spark=current and bool(S.spark_master))
    rep = r.diagnose(run, baseline=baseline, verify_integrity=verify, compare_current=current)

    def human() -> None:
        for f in rep.findings:
            console.print(f"[{f.severity.value}] {f.rule_id} {f.title}: {f.message}")
        console.print(
            f"{len(rep.evaluated)} rule(s) evaluated, {len(rep.not_evaluated)} not evaluated (missing evidence), {len(rep.errors)} error(s)"
        )

    emit(rep.as_dict(), human)


@report_app.command("generate")
def report_generate(
    run: str,
    format: str = typer.Option("html", "--format", "-f"),
    out: str = typer.Option(None, "--out"),
    baseline: str = typer.Option(None),
    verify: bool = typer.Option(False, "--verify"),
) -> None:
    r = replay_obj()
    ext = {"markdown": "md", "text": "txt", "junit": "xml"}.get(format, format)
    path = out or f"{r.resolve(run)}-report.{ext}"
    r.report(run, format=format, path=path, baseline=baseline, verify_integrity=verify)
    emit({"report": path}, f"wrote {path}")


@ci_app.command("check")
def ci_check(
    baseline: str = typer.Option(..., "--baseline"),
    candidate: str = typer.Option(..., "--candidate"),
    rows: str = typer.Option(None, "--rows"),
    key: list[str] = typer.Option([], "--key"),
    tolerance: float = typer.Option(None, "--tolerance"),
    fail_on: str = typer.Option("high", "--fail-on"),
    max_env: str = typer.Option(None, "--max-env-severity"),
    same_graph: bool = typer.Option(False, "--require-same-graph"),
    allow_inconclusive: bool = typer.Option(False, "--allow-inconclusive"),
    junit: str = typer.Option(None, "--junit"),
    json_out: str = typer.Option(None, "--json"),
) -> None:
    """Regression gate: exit 0 passed, 1 failed, 2 inconclusive."""
    from ..cicd import run_gate

    r = replay_obj(spark=bool(S.spark_master))
    pol: dict[str, Any] = {}
    if rows:
        pol["rows"] = rows
    if key:
        pol["keys"] = key
    if tolerance is not None:
        pol["numeric_tolerance"] = tolerance
    if r.spark is None:
        pol["engine"] = "duckdb"
    g = run_gate(
        r,
        baseline=baseline,
        candidate=candidate,
        policy=pol,
        fail_on_severity=fail_on,
        max_env_severity=max_env,
        require_same_graph=same_graph,
        allow_inconclusive=allow_inconclusive,
    )
    if junit:
        Path(junit).write_text(g.junit_xml(), encoding="utf-8")
    if json_out:
        Path(json_out).write_text(dumps(g.as_dict()), encoding="utf-8")
    emit(
        g.as_dict(),
        lambda: console.print(
            ("[green]PASSED[/]" if g.passed else "[red]NOT PASSED[/]")
            + (": " + "; ".join(g.reasons) if g.reasons else "")
        ),
    )
    raise typer.Exit(g.exit_code)


@ci_app.command("template")
def ci_template(system: str = typer.Argument("github", help="github, gitlab, jenkins, azure or generic")) -> None:
    from ..cicd import CI_TEMPLATES

    if system not in CI_TEMPLATES:
        _fail(3, f"unknown CI system {system}")
    sys.stdout.write(CI_TEMPLATES[system])


@plugins_app.command("list")
def plugins_list() -> None:
    from ..plugins import discover

    ps = discover()
    emit(
        [p.as_dict() for p in ps],
        lambda: console.print(
            "\n".join(f"{p.group}:{p.name} {'ok' if p.loaded else p.error}" for p in ps) or "no plugins installed"
        ),
    )


@app.command()
def dashboard(
    host: str = typer.Option(None),
    port: int = typer.Option(None),
    token_env: str = typer.Option(
        None, "--token-env", help="Environment variable holding the access token (required off localhost)."
    ),
) -> None:
    """Start the read-only time-travel dashboard (binds 127.0.0.1 by default)."""
    from ..dashboard import serve

    r = replay_obj()
    serve(
        r,
        host=host or r.policy.dashboard.host,
        port=port or r.policy.dashboard.port,
        token_env=token_env or r.policy.dashboard.auth_token_env,
    )
