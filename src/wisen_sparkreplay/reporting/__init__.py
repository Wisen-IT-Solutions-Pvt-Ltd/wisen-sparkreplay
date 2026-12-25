"""Report generation (HTML, JSON, YAML, Markdown, CSV, text, JUnit XML).

Reports contain recorded metadata, findings and verdicts. They never contain dataset rows,
and SQL literals are redacted when ``privacy.redact_sql_literals`` is on. HTML is a single
self-contained file with autoescaped content and no external resources or scripts.
PDF: print the HTML report from a browser (no PDF renderer is bundled).
"""

from __future__ import annotations

import csv
import html
import io
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml
from jinja2 import Environment, select_autoescape

from .._version import __version__
from ..security.redaction import redact_sql_literals
from ..utils.jsonutil import dumps
from ..utils.timeutil import now_iso

if TYPE_CHECKING:
    from ..replay_api import SparkReplay

FORMATS = ("html", "json", "yaml", "markdown", "csv", "text", "junit")

SECTIONS = [
    ("executive_summary", "Executive summary"),
    ("execution", "Execution information"),
    ("pipeline", "Pipeline overview"),
    ("graph", "Transformation graph"),
    ("coverage", "Recording coverage"),
    ("snapshots", "Snapshot inventory"),
    ("checkpoints", "Checkpoint inventory"),
    ("timeline", "Execution timeline"),
    ("sources", "Input source reproducibility"),
    ("environment", "Environment manifest"),
    ("dependencies", "Dependency compatibility"),
    ("determinism", "Nondeterminism findings"),
    ("readiness", "Replay readiness"),
    ("replays", "Replay execution results"),
    ("deviations", "Replay deviations"),
    ("comparisons", "Dataset comparisons"),
    ("validations", "Validation outcomes"),
    ("fidelity", "Replay fidelity assessment"),
    ("storage", "Storage usage"),
    ("integrity", "Artifact integrity"),
    ("recovery", "Recovery recommendations"),
    ("recommendations", "Reproducibility recommendations"),
    ("limitations", "Known limitations"),
    ("appendix", "Technical appendix"),
]

LIMITATIONS = [
    "Replay reproduces recorded steps from structured descriptors; arbitrary uninstrumented Python code is not recorded.",
    "Column objects have no lossless serialization in PySpark; steps using them need expr(), names or registered functions to be recomputed.",
    "Mutable sources are never silently re-read; reproducibility of external data depends on captures or pinned versions.",
    "Matching versions do not guarantee identical behavior; bitwise reproducibility across hardware, partitioning or Spark versions is not claimed.",
    "Runtime durations are measured per action, not per transformation.",
    "Validation verdicts apply only to the declared policy and the artifacts that were compared.",
    "Stateful Structured Streaming state is not restored by batch replay.",
]


def build_report(
    replay: SparkReplay, run_id: str, *, baseline: str | None = None, verify_integrity: bool = False
) -> dict[str, Any]:
    repo = replay.repo
    run = repo.run(run_id)
    rid = run.run_id
    graph = replay.graph(rid)
    gd = graph.to_dict()
    readiness = replay.readiness(rid)
    diag = replay.diagnose(rid, baseline=baseline, verify_integrity=verify_integrity)
    det = replay.analyze_determinism(rid)
    snaps = repo.store.list_snapshots(rid)
    sources = repo.store.list_sources(rid)
    tl = replay.timeline(rid).entries(limit=500)
    replays = repo.store.list_runs(parent_run=rid, limit=50)
    validations = repo.store.list_validations(rid)
    env = replay.environment(rid)
    integrity = []
    if verify_integrity:
        for s in snaps:
            if s.status.value == "complete" and s.kind.value in ("full", "sample"):
                integrity.append(replay.snapshots.verify(s).as_dict())
    redact = replay.policy.privacy.redact_sql_literals
    nodes = []
    for n in gd["nodes"]:
        disp = n["display"] or ""
        nodes.append({**n, "display": redact_sql_literals(disp) if redact and n["op"] == "sql" else disp})
    comparison = replay.compare(baseline=baseline, candidate=rid).as_dict() if baseline else None
    deviations = []
    for r in replays:
        for e in repo.store.list_events(r.run_id, kinds=["run.failed"]):
            deviations.append({"replay": r.run_id, "message": e.data.get("message")})
    summary = {
        "run_id": rid,
        "pipeline": run.pipeline,
        "status": run.status.value,
        "replay_readiness": readiness.as_dict()["replay_readiness"],
        "observed_fidelity": readiness.as_dict()["observed_replay_fidelity"],
        "findings": {
            sev: sum(1 for f in diag.findings if f.severity.value == sev)
            for sev in ("critical", "high", "medium", "low", "info")
        },
        "snapshots": len(snaps),
        "steps": len(gd["nodes"]),
        "validations": [v["outcome"] for v in validations],
    }
    report = {
        "title": f"wisen-sparkreplay report: {run.pipeline} / {rid}",
        "generated_at": now_iso(),
        "generator": f"wisen-sparkreplay {__version__}",
        "executive_summary": summary,
        "execution": run.model_dump(mode="json", exclude={"coverage", "params"})
        | {"transitions": [t.model_dump(mode="json") for t in repo.store.transitions(rid)]},
        "pipeline": {
            "pipeline": run.pipeline,
            "parameters": {k: v for k, v in run.params.items() if not isinstance(v, dict)},
            "stages": sorted({n["stage"] for n in nodes if n["stage"]}),
        },
        "graph": {
            "fingerprint": gd["fingerprint"],
            "nodes": nodes,
            "edges": gd["edges"],
            "mermaid": graph.to_mermaid(),
        },
        "coverage": run.coverage,
        "snapshots": [s.model_dump(mode="json", exclude={"schema_json", "statistics", "fingerprint"}) for s in snaps],
        "checkpoints": [
            s.model_dump(mode="json", include={"snapshot_id", "name", "status", "row_count", "bytes"})
            for s in snaps
            if s.role.value == "checkpoint"
        ],
        "timeline": [e.as_dict() for e in tl],
        "sources": [s.model_dump(mode="json", exclude={"files"}) | {"files": len(s.files)} for s in sources],
        "environment": {k: v.model_dump(mode="json") for k, v in env.manifest.values.items()} if env.manifest else {},
        "dependencies": env.compare_current().as_dict()
        if env.manifest
        else {"differences": [], "missing": ["no environment manifest"]},
        "determinism": det.as_dict(),
        "readiness": readiness.as_dict(),
        "replays": [
            {
                "run_id": r.run_id,
                "kind": r.kind.value,
                "status": r.status.value,
                "validation": r.validation_status,
                "created_at": r.created_at,
            }
            for r in replays
        ],
        "deviations": deviations,
        "comparisons": comparison,
        "validations": validations,
        "fidelity": {
            "replay_readiness": readiness.readiness,
            "observed": readiness.observed,
            "basis": readiness.observed_basis,
            "confidence": readiness.confidence,
        },
        "storage": {
            "run_bytes": sum((s.bytes or 0) for s in snaps if s.data_ref in (None, s.snapshot_id)),
            "deduplicated": sum(1 for s in snaps if s.data_ref not in (None, s.snapshot_id)),
        },
        "integrity": integrity or {"note": "pass verify_integrity=True (CLI --verify) to re-hash snapshot files"},
        "recovery": _recovery(replay, rid)
        if run.status.value in ("failed", "interrupted", "partially_recorded")
        else {"note": "run did not fail"},
        "recommendations": list(
            dict.fromkeys(
                [f.remediation for f in diag.findings if f.severity.rank >= 2]
                + [r for c in readiness.categories.values() for r in c.recommendations]
            )
        )[:40],
        "findings": [f.model_dump(mode="json") for f in diag.findings],
        "rules": {"evaluated": len(diag.evaluated), "not_evaluated": len(diag.not_evaluated), "errors": diag.errors},
        "limitations": LIMITATIONS,
        "appendix": {
            "policy_hash": run.policy_hash,
            "manifest_hash": run.manifest_hash,
            "environment_hash": run.environment_hash,
            "graph_fingerprint": run.graph_fingerprint,
            "repository": repo.id,
        },
    }
    return report


def _recovery(replay: SparkReplay, run_id: str) -> dict[str, Any]:
    try:
        return replay.create_recovery_plan(run_id).as_dict()
    except Exception as exc:  # noqa: BLE001 - reported in the section
        return {"error": str(exc)}


_HTML = """<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{ r.title }}</title>
<style>
body{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;margin:0;color:#1d2433;background:#f6f7f9}
header{background:#1f3a5f;color:#fff;padding:20px 32px}header h1{margin:0;font-size:20px}header p{margin:4px 0 0;opacity:.8;font-size:13px}
main{max-width:1200px;margin:0 auto;padding:16px 32px}section{background:#fff;border:1px solid #e1e4ea;border-radius:8px;margin:14px 0;padding:14px 18px}
h2{font-size:16px;margin:0 0 10px}table{border-collapse:collapse;width:100%;font-size:12.5px}th,td{border-bottom:1px solid #eceef2;padding:5px 7px;text-align:left;vertical-align:top}
th{background:#f2f4f7}code,pre{font-family:ui-monospace,Consolas,monospace;font-size:12px}pre{background:#f2f4f7;padding:8px;overflow:auto;max-height:420px}
.kpi{display:inline-block;margin:0 18px 8px 0}.kpi b{display:block;font-size:22px}.critical,.high{color:#b42318}.medium{color:#b54708}.low{color:#175cd3}.info{color:#667085}
nav a{margin-right:10px;font-size:12px;color:#1f3a5f}
</style></head><body>
<header><h1>{{ r.title }}</h1><p>{{ r.generator }} - generated {{ r.generated_at }}</p></header>
<main>
<nav>{% for key, title in sections %}<a href="#{{ key }}">{{ title }}</a>{% endfor %}</nav>
{% for key, title in sections %}
<section id="{{ key }}"><h2>{{ loop.index }}. {{ title }}</h2>
{% if key == 'executive_summary' %}
 {% set s = r.executive_summary %}
 <div class="kpi"><b>{{ s.status }}</b>status</div>
 <div class="kpi"><b>{{ s.replay_readiness if s.replay_readiness is not none else 'n/a' }}</b>replay readiness</div>
 <div class="kpi"><b>{{ s.observed_fidelity if s.observed_fidelity is not none else 'not measured' }}</b>observed fidelity</div>
 <div class="kpi"><b>{{ s.steps }}</b>steps</div><div class="kpi"><b>{{ s.snapshots }}</b>snapshots</div>
 <p>Findings: {% for sev, n in s.findings.items() %}<span class="{{ sev }}">{{ sev }} {{ n }}</span> {% endfor %}</p>
 <p>Scores are explainable heuristics, not probabilities. Verdicts apply only to their declared policies.</p>
{% elif key == 'graph' %}
 <table><tr><th>step</th><th>op</th><th>kind</th><th>replayable</th><th>snapshots</th><th>detail</th></tr>
 {% for n in r.graph.nodes %}<tr><td>{{ n.name }}</td><td>{{ n.op }}</td><td>{{ n.kind }}</td><td>{{ 'yes' if n.replayable else 'no' }}</td><td>{{ n.snapshots|map(attribute='name')|join(', ') }}</td><td><code>{{ n.display }}</code></td></tr>{% endfor %}</table>
 <details><summary>Mermaid source</summary><pre>{{ r.graph.mermaid }}</pre></details>
{% elif key == 'snapshots' %}
 <table><tr><th>name</th><th>kind</th><th>status</th><th>capability</th><th>rows</th><th>bytes</th><th>role</th></tr>
 {% for s in r.snapshots %}<tr><td>{{ s.name }}</td><td>{{ s.kind }}</td><td>{{ s.status }}</td><td>{{ s.capability }}</td><td>{{ s.row_count }}</td><td>{{ s.bytes }}</td><td>{{ s.role }}</td></tr>{% endfor %}</table>
{% elif key == 'timeline' %}
 <table><tr><th>#</th><th>time</th><th>origin</th><th>event</th><th>summary</th></tr>
 {% for e in r.timeline %}<tr><td>{{ e.seq }}</td><td>{{ e.ts }}</td><td>{{ e.origin }}</td><td>{{ e.kind }}</td><td>{{ e.summary }}</td></tr>{% endfor %}</table>
{% elif key == 'sources' %}
 <table><tr><th>source</th><th>format</th><th>location</th><th>reproducibility</th><th>version</th></tr>
 {% for s in r.sources %}<tr><td>{{ s.name }}</td><td>{{ s.format }}</td><td>{{ s.location }}</td><td>{{ s.reproducibility }}</td><td>{{ s.version }}</td></tr>{% endfor %}</table>
{% elif key == 'readiness' %}
 <table><tr><th>category</th><th>score</th><th>methodology</th><th>factors</th><th>missing</th></tr>
 {% for name, c in r.readiness.categories.items() %}<tr><td>{{ name }}</td><td>{{ c.score if c.score is not none else 'n/a' }}</td><td>{{ c.methodology }}</td><td>{{ c.factors|join('; ') }}</td><td>{{ c.missing|join('; ') }}</td></tr>{% endfor %}</table>
{% elif key == 'recommendations' or key == 'limitations' %}
 <ul>{% for x in r[key] %}<li>{{ x }}</li>{% endfor %}</ul>
{% elif key == 'determinism' %}
 <table><tr><th>class</th><th>id</th><th>step</th><th>explanation</th><th>affects</th></tr>
 {% for f in r.determinism.findings %}<tr><td>{{ f.classification }}</td><td>{{ f.id }}</td><td>{{ f.step }}</td><td>{{ f.explanation }}</td><td>{{ f.affects_outputs|join(', ') }}</td></tr>{% endfor %}</table>
{% else %}
 <pre>{{ dumps(r[key]) }}</pre>
{% endif %}
{% if key == 'recommendations' %}
 <h2>Findings</h2><table><tr><th>severity</th><th>rule</th><th>finding</th><th>step</th><th>remediation</th></tr>
 {% for f in r.findings %}<tr><td class="{{ f.severity }}">{{ f.severity }}</td><td>{{ f.rule_id }}</td><td>{{ f.title }}: {{ f.message }}</td><td>{{ f.node or '' }}</td><td>{{ f.remediation }}</td></tr>{% endfor %}</table>
{% endif %}
</section>
{% endfor %}
<p style="font-size:12px;color:#667085">Learn Spark debugging and data engineering:
<a href="https://pythontrainingcourses.com/data-engineering/pyspark-training/" title="PySpark Course">PySpark Course</a> ·
<a href="https://pythontrainingcourses.com/data-engineering-training/" title="Data Engineering Course">Data Engineering Course</a> ·
<a href="https://pythontrainingcourses.com" title="Python training courses by Wisen IT Solutions">Homepage</a></p>
</main></body></html>
"""


def render(report: dict[str, Any], fmt: str) -> str:
    if fmt == "json":
        return dumps(report)
    if fmt == "yaml":
        return yaml.safe_dump(_plain(report), sort_keys=False, allow_unicode=True, width=120)
    if fmt == "html":
        env = Environment(autoescape=select_autoescape(default=True, default_for_string=True))
        return env.from_string(_HTML).render(r=report, sections=SECTIONS, dumps=lambda v: dumps(v))
    if fmt == "markdown":
        return _markdown(report)
    if fmt == "csv":
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["severity", "rule_id", "title", "category", "step", "message", "remediation"])
        for f in report["findings"]:
            w.writerow(
                [
                    f["severity"],
                    f["rule_id"],
                    f["title"],
                    f["category"],
                    f.get("node") or "",
                    f["message"],
                    f["remediation"],
                ]
            )
        return buf.getvalue()
    if fmt == "text":
        s = report["executive_summary"]
        lines = [
            report["title"],
            f"status {s['status']}, readiness {s['replay_readiness']}, observed fidelity {s['observed_fidelity']}",
            "",
        ]
        lines += [f"[{f['severity']}] {f['rule_id']} {f['title']}: {f['message']}" for f in report["findings"]]
        lines += ["", "Recommendations:"] + [f"- {x}" for x in report["recommendations"]]
        return "\n".join(lines) + "\n"
    if fmt == "junit":
        return findings_junit(report["findings"], suite=f"sparkreplay.{report['executive_summary']['pipeline']}")
    from ..plugins import exporters

    custom = exporters()
    if fmt in custom:
        return str(custom[fmt](report))
    raise ValueError(f"unknown report format {fmt!r}; choose one of {', '.join(FORMATS)}")


def _plain(v: Any) -> Any:
    import json

    return json.loads(dumps(v))


def _markdown(r: dict[str, Any]) -> str:
    s = r["executive_summary"]
    out = [f"# {r['title']}", "", f"_{r['generator']}, {r['generated_at']}_", ""]
    out += [
        "## 1. Executive summary",
        "",
        f"- status: **{s['status']}**",
        f"- replay readiness: **{s['replay_readiness']}** (heuristic, not a probability)",
        f"- observed fidelity: **{s['observed_fidelity']}**",
        f"- findings: {s['findings']}",
        "",
    ]
    for i, (key, title) in enumerate(SECTIONS[1:], start=2):
        out += [f"## {i}. {title}", ""]
        val: Any = r.get(key) or {}
        if key == "graph":
            out += ["| step | op | replayable | snapshots |", "|---|---|---|---|"]
            out += [
                f"| {n['name']} | {n['op']} | {'yes' if n['replayable'] else 'no'} | {', '.join(x['name'] for x in n['snapshots'])} |"
                for n in val["nodes"]
            ]
            out += ["", "```mermaid", val["mermaid"], "```"]
        elif key in ("recommendations", "limitations"):
            out += [f"- {x}" for x in val]
        elif key == "snapshots":
            out += ["| name | kind | status | rows | bytes |", "|---|---|---|---|---|"] + [
                f"| {x['name']} | {x['kind']} | {x['status']} | {x['row_count']} | {x['bytes']} |" for x in val
            ]
        else:
            out += ["```json", dumps(val)[:20000], "```"]
        out.append("")
    out += ["## Findings", "", "| severity | rule | finding | remediation |", "|---|---|---|---|"]
    out += [
        f"| {f['severity']} | {f['rule_id']} | {f['title']}: {f['message']} | {f['remediation']} |"
        for f in r["findings"]
    ]
    return "\n".join(out) + "\n"


def findings_junit(findings: list[dict[str, Any]], *, suite: str, fail_on: str = "high") -> str:
    order = ["info", "low", "medium", "high", "critical"]
    cases = []
    failures = 0
    for f in findings:
        name = html.escape(f"{f['rule_id']} {f.get('node') or ''}".strip(), quote=True)
        msg = html.escape(f"{f['title']}: {f['message']}", quote=True)
        if order.index(f["severity"]) >= order.index(fail_on):
            failures += 1
            cases.append(
                f'  <testcase classname="{html.escape(suite)}" name="{name}"><failure message="{msg}" type="{f["severity"]}"/></testcase>'
            )
        else:
            cases.append(
                f'  <testcase classname="{html.escape(suite)}" name="{name}"><system-out>{msg}</system-out></testcase>'
            )
    return (
        f'<?xml version="1.0" encoding="UTF-8"?>\n<testsuite name="{html.escape(suite)}" tests="{len(findings)}" failures="{failures}">\n'
        + "\n".join(cases)
        + "\n</testsuite>\n"
    )


def write_report(report: dict[str, Any], fmt: str, path: str | Path) -> Path:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(render(report, fmt), encoding="utf-8")
    return p
