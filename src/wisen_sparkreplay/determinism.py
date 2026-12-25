"""Nondeterminism detection from recorded evidence.

Findings are classified as ``detected`` (the recording shows a nondeterministic construct),
``potential`` (results *may* vary, e.g. order-sensitive aggregates, partition-dependent ids),
``controlled`` (nondeterminism with a recorded seed or a recorded time substitution),
``unresolved`` (cannot be analyzed: opaque or unregistered code) and ``unsupported``.

Using ``rand``, ``current_timestamp`` or ``limit`` is not an error. Each finding lists the
outputs (snapshots) it can affect and whether it matters for an *unordered* row comparison,
so a validation can tell a relevant risk from an irrelevant one.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from rich.console import Console
from rich.table import Table

from .graph import ExecutionGraph
from .models import Determinism, EnvironmentManifest, NodeKind, SourceReproducibility
from .recording.params import iter_texts
from .utils.jsonutil import safe_loads

if TYPE_CHECKING:
    from .repository import Repository

DETECTED, POTENTIAL, CONTROLLED, UNRESOLVED, UNSUPPORTED = (
    "detected",
    "potential",
    "controlled",
    "unresolved",
    "unsupported",
)


@dataclass
class DeterminismFinding:
    id: str
    classification: str
    category: str
    step: str
    evidence: str
    explanation: str
    remediation: str
    affects_outputs: list[str] = field(default_factory=list)
    affects_unordered_comparison: bool = True

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


@dataclass
class DeterminismReport:
    run_id: str
    findings: list[DeterminismFinding]
    analyzed_steps: int
    unanalyzable_steps: list[str]

    def counts(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for f in self.findings:
            out[f.classification] = out.get(f.classification, 0) + 1
        return out

    def relevant(self, *, unordered: bool = True) -> list[DeterminismFinding]:
        return [
            f
            for f in self.findings
            if f.classification in (DETECTED, POTENTIAL) and (f.affects_unordered_comparison or not unordered)
        ]

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "analyzed_steps": self.analyzed_steps,
            "unanalyzable_steps": self.unanalyzable_steps,
            "counts": self.counts(),
            "findings": [f.as_dict() for f in self.findings],
        }

    def show_findings(self, console: Console | None = None) -> None:
        c = console or Console()
        c.print(
            f"[bold]Determinism analysis of {self.run_id}[/]: {self.counts() or 'no findings'} ({self.analyzed_steps} steps analyzed)"
        )
        if self.findings:
            t = Table("class", "step", "finding", "affects", "evidence")
            for f in self.findings:
                t.add_row(
                    f.classification, f.step, f.explanation[:70], ", ".join(f.affects_outputs)[:40], f.evidence[:60]
                )
            c.print(t)
        if self.unanalyzable_steps:
            c.print("not analyzable (opaque code): " + ", ".join(self.unanalyzable_steps))


# (regex, id, classification-when-matched, category, explanation, remediation, affects_unordered)
_FUNCTION_PATTERNS: list[tuple[re.Pattern[str], str, str, str, str, str, bool]] = [
    (
        re.compile(r"\brand\s*\(\s*\)", re.I),
        "DET-RAND-UNSEEDED",
        DETECTED,
        "random",
        "rand() without a seed draws different numbers on every run",
        "pass a seed: rand(42), or record one with run.seed()",
        True,
    ),
    (
        re.compile(r"\brandn\s*\(\s*\)", re.I),
        "DET-RANDN-UNSEEDED",
        DETECTED,
        "random",
        "randn() without a seed draws different numbers on every run",
        "pass a seed: randn(42), or record one with run.seed()",
        True,
    ),
    (
        re.compile(r"\brandn?\s*\(\s*-?\d+L?\s*\)", re.I),
        "DET-RAND-SEEDED",
        CONTROLLED,
        "random",
        "seeded random numbers are reproducible only with identical partitioning and row order within partitions",
        "keep partitioning identical or derive values from stable keys (e.g. hash(key))",
        True,
    ),
    (
        re.compile(r"\b(uuid|random_uuid)\s*\(", re.I),
        "DET-UUID",
        DETECTED,
        "random",
        "uuid() produces new values on every run",
        "derive identifiers from stable keys (sha2 of the business key)",
        True,
    ),
    (
        re.compile(r"\bshuffle\s*\(", re.I),
        "DET-SHUFFLE",
        DETECTED,
        "random",
        "shuffle() permutes arrays randomly",
        "sort arrays (array_sort) or drop the shuffle",
        True,
    ),
    (
        re.compile(r"\b(current_timestamp|now|localtimestamp|current_timezone)\s*\(", re.I),
        "DET-CURRENT-TIME",
        DETECTED,
        "time",
        "current time is evaluated at execution time",
        "record the time with run.now() and pass it as a literal or parameter",
        True,
    ),
    (
        re.compile(r"\b(current_date|curdate)\s*\(", re.I),
        "DET-CURRENT-DATE",
        DETECTED,
        "time",
        "current date changes between runs",
        "record the processing date as a pipeline parameter (run.param)",
        True,
    ),
    (
        re.compile(r"\bunix_timestamp\s*\(\s*\)", re.I),
        "DET-UNIX-NOW",
        DETECTED,
        "time",
        "unix_timestamp() without arguments is the current time",
        "record the time with run.now()",
        True,
    ),
    (
        re.compile(r"\bmonotonically_increasing_id\s*\(", re.I),
        "DET-MONO-ID",
        POTENTIAL,
        "partitioning",
        "monotonically_increasing_id() depends on partition ids and row positions",
        "use row_number() over a total ordering or a hash of stable keys",
        True,
    ),
    (
        re.compile(r"\bspark_partition_id\s*\(", re.I),
        "DET-PARTITION-ID",
        POTENTIAL,
        "partitioning",
        "spark_partition_id() depends on physical partitioning",
        "avoid using partition ids in results",
        True,
    ),
    (
        re.compile(r"\binput_file_(name|block_start|block_length)\s*\(", re.I),
        "DET-INPUT-FILE",
        POTENTIAL,
        "partitioning",
        "input file names and offsets depend on the physical file layout",
        "carry the needed metadata as data columns",
        True,
    ),
    (
        re.compile(r"\b(first|last|first_value|last_value|any_value)\s*\(", re.I),
        "DET-FIRST-LAST",
        POTENTIAL,
        "ordering",
        "first()/last() in an aggregation return an arbitrary row unless the input order is total",
        "use min_by/max_by with a total ordering, or aggregate deterministically",
        True,
    ),
    (
        re.compile(r"\b(collect_list|collect_set|array_agg)\s*\(", re.I),
        "DET-COLLECT-ORDER",
        POTENTIAL,
        "ordering",
        "collect_list/collect_set element order depends on partitioning",
        "wrap in array_sort() when order is not meaningful",
        True,
    ),
    (
        re.compile(r"\b(row_number|rank|dense_rank|ntile|lag|lead)\s*\(.*\bover\b", re.I | re.S),
        "DET-WINDOW-ORDER",
        POTENTIAL,
        "ordering",
        "window ranking is nondeterministic when the ORDER BY keys are not unique within a partition",
        "add a unique tie-breaker column to the window ORDER BY",
        True,
    ),
    (
        re.compile(r"\b(sum|avg|mean|stddev|variance|var_samp|var_pop|stddev_samp)\s*\(", re.I),
        "DET-FLOAT-REDUCTION",
        POTENTIAL,
        "floating_point",
        "floating-point aggregation results can differ in the last bits with a different reduction order",
        "compare with a numeric tolerance or aggregate decimals",
        True,
    ),
]
_TIME_ZONE_FUNCS = re.compile(
    r"\b(from_unixtime|date_format|to_timestamp|to_date|from_utc_timestamp|to_utc_timestamp|hour|dayofweek)\s*\(", re.I
)


def _texts(node: Any) -> list[str]:
    texts = iter_texts(node.params)
    if node.display:
        texts.append(node.display)
    return texts


def _structured_texts(value: Any) -> list[str]:
    """Texts the user wrote (strings, expr(), SQL); excludes Column display texts."""
    out: list[str] = []
    if isinstance(value, str):
        out.append(value)
    elif isinstance(value, list):
        for v in value:
            out.extend(_structured_texts(v))
    elif isinstance(value, dict):
        for k, v in value.items():
            if k == "$column":
                continue
            if k == "$expr" and isinstance(v, str):
                out.append(v)
            else:
                out.extend(_structured_texts(v))
    return out


def _schema_has_float(schema_json: str | None) -> bool:
    if not schema_json:
        return False
    try:
        data = safe_loads(schema_json)
    except Exception:  # noqa: BLE001
        return False
    return any(isinstance(f.get("type"), str) and f["type"] in ("double", "float") for f in data.get("fields", []))


def analyze_run(repo: Repository, run_id: str) -> DeterminismReport:
    graph = ExecutionGraph.from_repo(repo, run_id)
    run = repo.store.get_run(run_id)
    findings: list[DeterminismFinding] = []
    unanalyzable: list[str] = []
    snap_by_node: dict[str, list[str]] = {}
    for s in graph.snapshots:
        snap_by_node.setdefault(s.node_id, []).append(s.name)

    def affects(nid: str) -> list[str]:
        out = list(snap_by_node.get(nid, []))
        for d in sorted(graph.descendants(nid)):
            out.extend(snap_by_node.get(d, []))
        return sorted(set(out))

    def add(fid: str, cls: str, cat: str, nid: str, evidence: str, expl: str, rem: str, unordered: bool = True) -> None:
        findings.append(
            DeterminismFinding(fid, cls, cat, graph.nodes[nid].name, evidence[:300], expl, rem, affects(nid), unordered)
        )

    functions_used = {}
    if run.manifest_hash:
        try:
            for f in repo.objects.get_json(run.manifest_hash).get("functions_used", []):
                functions_used[f["name"]] = f
        except Exception:  # noqa: BLE001
            pass
    order = graph.topological()
    for nid in order:
        node = graph.nodes[nid]
        if node.op.startswith("untracked:"):
            unanalyzable.append(node.name)
            continue
        texts = _texts(node)
        joined = "\n".join(texts)
        structured = "\n".join(_structured_texts(node.params))
        for pattern, fid, cls, cat, expl, rem, unordered in _FUNCTION_PATTERNS:
            m = pattern.search(joined)
            if not m:
                continue
            if fid == "DET-FLOAT-REDUCTION":
                parent_float = any(
                    _schema_has_float(graph.nodes[p].schema_json) for p in node.parents if p in graph.nodes
                )
                if node.op not in ("grouped", "sql") or not parent_float:
                    continue
            cls_eff = cls
            if fid in ("DET-RAND-UNSEEDED", "DET-RANDN-UNSEEDED", "DET-RAND-SEEDED") and not pattern.search(structured):
                # Column display text cannot show whether the seed was given or generated by PySpark
                cls_eff = POTENTIAL
                expl = expl + " (seen in Column text: whether a seed was given cannot be told)"
            add(fid, cls_eff, cat, nid, m.group(0), expl, rem, unordered)
        tz_match = _TIME_ZONE_FUNCS.search(joined)
        if tz_match:
            add(
                "DET-TIMEZONE",
                CONTROLLED,
                "time",
                nid,
                tz_match.group(0),
                "result depends on spark.sql.session.timeZone (recorded and re-applied on replay)",
                "keep the recorded session time zone; replays apply it automatically",
                True,
            )
        if node.op == "sample":
            if node.determinism == Determinism.NONDETERMINISTIC:
                add(
                    "DET-SAMPLE-UNSEEDED",
                    DETECTED,
                    "random",
                    nid,
                    node.display or "sample",
                    "sample() without a seed selects different rows on every run",
                    "pass seed= to sample()",
                )
            else:
                add(
                    "DET-SAMPLE-SEEDED",
                    CONTROLLED,
                    "random",
                    nid,
                    node.display or "sample",
                    "seeded sampling is reproducible only with identical partitioning",
                    "keep input partitioning identical",
                )
        if node.op in ("limit", "offset", "tail"):
            ordered = any(graph.nodes[a].op in ("orderBy", "sort") for a in graph.ancestors(nid))
            if ordered:
                add(
                    "DET-LIMIT-ORDERED",
                    POTENTIAL,
                    "ordering",
                    nid,
                    node.display or node.op,
                    "limit after a sort is deterministic only if the sort keys are unique",
                    "sort by a unique key combination",
                )
            else:
                add(
                    "DET-LIMIT-UNORDERED",
                    DETECTED,
                    "ordering",
                    nid,
                    node.display or node.op,
                    "limit without a preceding total ordering keeps arbitrary rows",
                    "orderBy unique keys before limit",
                )
        if node.op in ("dropDuplicates", "drop_duplicates") and node.params.get("args"):
            add(
                "DET-DEDUP-SUBSET",
                POTENTIAL,
                "ordering",
                nid,
                node.display or node.op,
                "dropDuplicates(subset) keeps an arbitrary row among duplicates",
                "deduplicate with row_number() over a total ordering",
            )
        if node.op == "repartition" and not any(
            isinstance(a, str) or (isinstance(a, dict) and "$expr" in a) for a in node.params.get("args", [])[1:]
        ):
            downstream = [graph.nodes[d] for d in graph.descendants(nid)]
            if any(
                d.op in ("limit", "tail")
                or re.search(r"monotonically_increasing_id|spark_partition_id|first\(|last\(", "\n".join(_texts(d)))
                for d in downstream
            ):
                add(
                    "DET-ROUND-ROBIN",
                    POTENTIAL,
                    "partitioning",
                    nid,
                    node.display or "repartition",
                    "round-robin repartition feeds partition-dependent steps",
                    "repartition by key columns instead",
                )
        if node.op == "function":
            fn = node.params.get("function") or {}
            if not fn.get("registered"):
                unanalyzable.append(node.name)
                add(
                    "DET-UNREGISTERED-FUNCTION",
                    UNRESOLVED,
                    "code",
                    nid,
                    str(fn.get("qualname")),
                    "the function is not registered, so its determinism is unknown",
                    "register it with @replay.register_function(deterministic=...)",
                )
            elif node.determinism == Determinism.NONDETERMINISTIC:
                add(
                    "DET-FUNCTION-NONDET",
                    DETECTED,
                    "code",
                    nid,
                    str(fn.get("name")),
                    "the registered function is declared nondeterministic",
                    "make it deterministic or record its random inputs",
                )
            elif node.determinism == Determinism.UNKNOWN:
                add(
                    "DET-FUNCTION-UNDECLARED",
                    POTENTIAL,
                    "code",
                    nid,
                    str(fn.get("name")),
                    "the registered function does not declare whether it is deterministic",
                    "register it with deterministic=True or False",
                )
        for ref in node.labels.get("udfs", []):
            info = functions_used.get(ref["name"], {})
            if info.get("deterministic") is False:
                add(
                    "DET-UDF-NONDET",
                    DETECTED,
                    "code",
                    nid,
                    ref["name"],
                    "the UDF is registered as nondeterministic",
                    "make the UDF deterministic or capture its output",
                )
        if node.kind == NodeKind.SOURCE:
            for src in repo.store.list_sources(run_id):
                if src.node_id == nid and src.reproducibility in (
                    SourceReproducibility.MUTABLE,
                    SourceReproducibility.UNKNOWN,
                ):
                    add(
                        "DET-MUTABLE-INPUT",
                        DETECTED,
                        "inputs",
                        nid,
                        src.location or src.name,
                        f"input is a {src.reproducibility.value.replace('_', ' ')}: re-reading it can return different data",
                        "capture it (run.track(..., snapshot=True)) or pin a table version",
                    )
    for p, v in run.params.items():
        if p.startswith(("time:", "seed:")):
            findings.append(
                DeterminismFinding(
                    "DET-RECORDED-PARAMETER",
                    CONTROLLED,
                    "parameters",
                    "<run>",
                    f"{p}={v}",
                    "time or seed recorded; replays substitute the recorded value",
                    "none",
                )
            )
    if run.environment_hash:
        try:
            env = EnvironmentManifest.model_validate(repo.objects.get_json(run.environment_hash))
            if str(env.spark_conf.get("spark.speculation", "false")).lower() == "true":
                findings.append(
                    DeterminismFinding(
                        "DET-SPECULATION",
                        POTENTIAL,
                        "execution",
                        "<run>",
                        "spark.speculation=true",
                        "speculative task copies run user code twice; non-idempotent side effects can duplicate",
                        "keep foreach/UDF side effects idempotent or disable speculation",
                    )
                )
        except Exception:  # noqa: BLE001
            pass
    retries = [a for a in graph.actions if (a.stage_summary or {}).get("failed_tasks")]
    for a in retries:
        nid = a.node_id
        if nid in graph.nodes:
            add(
                "DET-TASK-RETRIES",
                POTENTIAL,
                "execution",
                nid,
                f"{a.stage_summary.get('failed_tasks')} failed task attempt(s) in {a.op}",
                "task retries re-run nondeterministic expressions and UDFs",
                "make UDFs deterministic; compare with tolerance if needed",
            )
    return DeterminismReport(run_id, findings, len(order) - len(unanalyzable), sorted(set(unanalyzable)))
