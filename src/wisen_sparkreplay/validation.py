"""Replay validation: does a replayed (or second) run reproduce the original, under a declared policy?

Rules that keep the verdict honest:

* every check has an outcome (passed, failed, inconclusive, unsupported, not_executed) and the
  evidence behind it;
* a missing artifact is never a pass: a snapshot present on one side only is ``not_executed``
  and makes the overall verdict inconclusive when the policy requires all snapshots;
* a replay target that was *reused* from historical data (not recomputed) is ``not_executed``:
  comparing data with itself is not evidence of reproduction;
* the verdict and the reproducibility classification apply only to the checks that ran, the
  declared policy and the artifacts listed in ``scope``. Environment differences are reported
  but are not part of the verdict.
"""

from __future__ import annotations

import html
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from rich.console import Console
from rich.table import Table

from .config import ValidationSettings
from .diff import diff_snapshots, schema_diff
from .environment import compare_environments
from .exceptions import ValidationFailedError
from .graph import ExecutionGraph, compare_graphs
from .ids import new_short_id
from .models import (
    EnvironmentManifest,
    Outcome,
    Severity,
    SideEffect,
    SnapshotInfo,
    SnapshotKind,
    SnapshotRole,
    SnapshotStatus,
)
from .utils.timeutil import now_iso

if TYPE_CHECKING:
    from .repository import Repository
    from .snapshots.engine import SnapshotEngine

CLASSIFICATIONS = (
    "exact match under the declared comparison policy",
    "equivalent within tolerance",
    "statistically consistent",
    "partially reproduced",
    "not reproduced",
    "inconclusive",
    "not evaluated",
)
INFORMATIONAL = {"environment"}
DATA_CATEGORIES = {"rows"}


@dataclass
class Check:
    name: str
    category: str
    outcome: Outcome
    evidence: list[str] = field(default_factory=list)
    target: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "category": self.category,
            "outcome": self.outcome.value,
            "target": self.target,
            "evidence": self.evidence,
            "details": self.details,
        }


@dataclass
class ValidationResult:
    validation_id: str
    original: str
    replayed: str
    policy: dict[str, Any]
    checks: list[Check]
    outcome: Outcome
    classification: str
    scope: list[str]
    created_at: str
    result_hash: str | None = None

    @property
    def passed(self) -> bool:
        return self.outcome == Outcome.PASSED

    def assert_equivalent(self) -> ValidationResult:
        """Raise ``ValidationFailedError`` unless the declared policy passed for the evaluated artifacts."""
        if self.outcome != Outcome.PASSED:
            problems = [
                f"{c.name}: {c.outcome.value} ({'; '.join(c.evidence[:2])})"
                for c in self.checks
                if c.outcome != Outcome.PASSED and c.category not in INFORMATIONAL
            ]
            raise ValidationFailedError(
                f"validation {self.validation_id} of {self.replayed} against {self.original}: {self.outcome.value} "
                f"({self.classification}). " + " | ".join(problems[:8])
            )
        return self

    def as_dict(self) -> dict[str, Any]:
        return {
            "validation_id": self.validation_id,
            "original": self.original,
            "replayed": self.replayed,
            "outcome": self.outcome.value,
            "classification": self.classification,
            "scope": self.scope,
            "policy": self.policy,
            "checks": [c.as_dict() for c in self.checks],
            "created_at": self.created_at,
        }

    def summary(self, console: Console | None = None) -> None:
        c = console or Console()
        color = {"passed": "green", "failed": "red"}.get(self.outcome.value, "yellow")
        c.print(
            f"[bold]Validation {self.validation_id}[/]: {self.replayed} vs {self.original}: [{color}]{self.outcome.value}[/] - {self.classification}"
        )
        t = Table("check", "target", "outcome", "evidence")
        for ch in self.checks:
            t.add_row(ch.name, ch.target or "", ch.outcome.value, "; ".join(ch.evidence)[:160])
        c.print(t)
        c.print("scope: " + "; ".join(self.scope))

    def junit_xml(self, suite: str = "sparkreplay.validation") -> str:
        cases = []
        failures = skipped = 0
        for ch in self.checks:
            name = html.escape(f"{ch.name}{'[' + ch.target + ']' if ch.target else ''}", quote=True)
            body = html.escape("; ".join(ch.evidence), quote=True)
            if ch.outcome == Outcome.FAILED:
                failures += 1
                cases.append(f'  <testcase classname="{suite}" name="{name}"><failure message="{body}"/></testcase>')
            elif ch.outcome == Outcome.PASSED:
                cases.append(f'  <testcase classname="{suite}" name="{name}"/>')
            else:
                skipped += 1
                cases.append(
                    f'  <testcase classname="{suite}" name="{name}"><skipped message="{html.escape(ch.outcome.value)}: {body}"/></testcase>'
                )
        return (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            f'<testsuite name="{suite}" tests="{len(self.checks)}" failures="{failures}" skipped="{skipped}">\n'
            + "\n".join(cases)
            + "\n</testsuite>\n"
        )


def build_policy(base: ValidationSettings, overrides: dict[str, Any] | None) -> dict[str, Any]:
    p = base.model_dump(mode="json")
    p["require_all_snapshots"] = True
    p["strict_nullability"] = False
    p["snapshots"] = None
    for k, v in (overrides or {}).items():
        if k == "schema":
            p["schema_mode"] = v
        else:
            p[k] = v
    if isinstance(p.get("keys"), list):
        p["keys"] = {"*": p["keys"]}
    return p


def _comparable(s: SnapshotInfo) -> bool:
    return s.status == SnapshotStatus.COMPLETE and s.kind in (
        SnapshotKind.FULL,
        SnapshotKind.FINGERPRINT,
        SnapshotKind.STATISTICS,
    )


def validate_runs(
    repo: Repository,
    snapshots: SnapshotEngine,
    original: str,
    replayed: str,
    *,
    policy: dict[str, Any],
    spark: Any = None,
    sensitive_columns: set[str] | None = None,
    persist: bool = True,
) -> ValidationResult:
    store = repo.store
    orig_run, rep_run = store.get_run(original), store.get_run(replayed)
    checks: list[Check] = []
    scope: list[str] = [
        f"rows policy: {policy['rows']}",
        f"schema policy: {policy['schema_mode']}",
        f"numeric tolerance: {policy['numeric_tolerance']}",
    ]

    # ------------------------------------------------------------ graph
    g_orig, g_rep = ExecutionGraph.from_repo(repo, original), ExecutionGraph.from_repo(repo, replayed)
    replay_nodes = [n for n in g_rep.nodes.values() if n.labels.get("provenance")]
    if replay_nodes:
        mismatches = []
        recomputed = 0
        for n in replay_nodes:
            if n.labels.get("provenance") != "recomputed":
                continue
            recomputed += 1
            src = g_orig.nodes.get(n.labels.get("replayed_from", ""))
            if src is None or src.op != n.op or src.params != n.params:
                mismatches.append(n.name)
        overrides = [n.name for n in replay_nodes if n.labels.get("provenance") == "override"]
        ev = [f"{recomputed} step(s) recomputed from recorded descriptors"]
        if overrides:
            ev.append(f"overridden steps (intentional changes): {', '.join(overrides)}")
        if mismatches:
            checks.append(
                Check(
                    "transformation graph",
                    "graph",
                    Outcome.FAILED,
                    [*ev, f"recomputed steps differ from the recording: {', '.join(mismatches)}"],
                )
            )
        else:
            checks.append(Check("transformation graph", "graph", Outcome.PASSED, ev))
    else:
        gd = compare_graphs(g_orig, g_rep)
        if gd.identical:
            checks.append(
                Check(
                    "transformation graph",
                    "graph",
                    Outcome.PASSED,
                    ["step names, operations, parameters and parents are identical"],
                )
            )
        else:
            ev = []
            if gd.added:
                ev.append(f"added: {', '.join(gd.added[:10])}")
            if gd.removed:
                ev.append(f"removed: {', '.join(gd.removed[:10])}")
            if gd.changed:
                ev.append(f"changed: {', '.join(c['step'] for c in gd.changed[:10])}")
            if gd.schema_changed:
                ev.append(f"schema changed at: {', '.join(c['step'] for c in gd.schema_changed[:10])}")
            checks.append(
                Check(
                    "transformation graph",
                    "graph",
                    Outcome.FAILED if (gd.changed or gd.removed) else Outcome.INCONCLUSIVE,
                    ev,
                    details=gd.as_dict(),
                )
            )

    # ------------------------------------------------------------ inputs
    deviations = [
        f"{n.name}: {n.labels['provenance']}"
        for n in replay_nodes
        if n.labels.get("provenance") in ("replacement_input", "reread_source")
    ]
    if replay_nodes:
        if deviations:
            checks.append(
                Check(
                    "input references",
                    "inputs",
                    Outcome.INCONCLUSIVE,
                    ["inputs were not the recorded data: " + ", ".join(deviations)],
                )
            )
        else:
            checks.append(
                Check(
                    "input references",
                    "inputs",
                    Outcome.PASSED,
                    ["every input came from a captured snapshot or a pinned immutable version"],
                )
            )
    else:
        src_o = {s.name: s for s in store.list_sources(original)}
        src_r = {s.name: s for s in store.list_sources(replayed)}
        same = []
        unproven = []
        for name in sorted(set(src_o) & set(src_r)):
            so, sr = store.find_snapshot(original, name), store.find_snapshot(replayed, name)
            if so and sr and so.content_hash and so.content_hash == sr.content_hash:
                same.append(name)
            elif so and sr and so.row_count == sr.row_count and so.schema_fingerprint == sr.schema_fingerprint:
                unproven.append(f"{name} (same count and schema, contents not proven identical)")
            else:
                unproven.append(name)
        if unproven or set(src_o) ^ set(src_r):
            checks.append(
                Check(
                    "input references",
                    "inputs",
                    Outcome.INCONCLUSIVE,
                    [f"inputs not proven identical: {', '.join(unproven) or 'source sets differ'}"],
                )
            )
        else:
            checks.append(
                Check(
                    "input references",
                    "inputs",
                    Outcome.PASSED,
                    [f"byte-identical captured inputs: {', '.join(same)}" if same else "no inputs"],
                )
            )

    # ------------------------------------------------------------ snapshots
    so_map = {
        s.name: s for s in store.list_snapshots(original) if _comparable(s) and s.role not in (SnapshotRole.BREAKPOINT,)
    }
    sr_map = {
        s.name: s
        for s in store.list_snapshots(replayed)
        if (_comparable(s) or s.role == SnapshotRole.REUSED) and s.role not in (SnapshotRole.BREAKPOINT,)
    }
    replay_targets = rep_run.params.get("targets") if rep_run.params.get("replay_of") == original else None
    if replay_targets is not None and not policy.get("snapshots"):
        target_nodes = {n.node_id for n in g_orig.nodes.values() if n.name in set(replay_targets)}
        out_of_scope = sorted(n for n, s in so_map.items() if s.node_id not in target_nodes)
        so_map = {n: s for n, s in so_map.items() if s.node_id in target_nodes}
        if out_of_scope:
            scope.append("not targets of this replay (not compared): " + ", ".join(out_of_scope))
    names = policy.get("snapshots") or sorted(
        n
        for n in set(so_map) | set(sr_map)
        if not (so_map.get(n) and so_map[n].role == SnapshotRole.SOURCE and n not in sr_map)
    )
    engine = policy.get("engine", "auto")
    compared = []
    for name in names:
        a, b = so_map.get(name), sr_map.get(name)
        if a is None or b is None:
            checks.append(
                Check(
                    "dataset",
                    "rows",
                    Outcome.NOT_EXECUTED,
                    [f"snapshot missing in the {'original' if a is None else 'replayed'} run"],
                    target=name,
                )
            )
            continue
        if b.role == SnapshotRole.REUSED:
            checks.append(
                Check(
                    "dataset",
                    "rows",
                    Outcome.NOT_EXECUTED,
                    ["reused historical data in the replay (not recomputed): not evidence of reproduction"],
                    target=name,
                )
            )
            continue
        # schema
        sd = schema_diff(a.schema_json, b.schema_json)
        nullab = [c for c in sd if c["change"] == "nullability_changed"]
        hard = [
            c
            for c in sd
            if c["change"] not in ("nullability_changed",)
            and not (policy["schema_mode"] == "compatible" and c["change"] in ("column_order_changed",))
        ]
        if policy["compare_schema"] and policy["schema_mode"] != "ignore":
            failed = hard or (policy.get("strict_nullability") and nullab)
            ev = [f"{c['change']} {c['path']}" for c in (hard + nullab)[:10]] or ["identical schemas"]
            if nullab and not policy.get("strict_nullability"):
                ev.append(
                    "nullability differences are reported, not failed (snapshots read back from Parquet are nullable)"
                )
            checks.append(Check("schema", "schema", Outcome.FAILED if failed else Outcome.PASSED, ev, target=name))
        # rows
        rows_mode = policy["rows"] if policy["compare_rows"] else "none"
        keys = (policy.get("keys") or {}).get(name) or (policy.get("keys") or {}).get("*")
        if rows_mode == "none":
            checks.append(
                Check("dataset", "rows", Outcome.NOT_EXECUTED, ["row comparison disabled by policy"], target=name)
            )
            continue
        try:
            if rows_mode == "count":
                if a.row_count is None or b.row_count is None:
                    checks.append(
                        Check(
                            "row count",
                            "rows",
                            Outcome.INCONCLUSIVE,
                            ["row count not recorded on both sides"],
                            target=name,
                        )
                    )
                else:
                    ok = a.row_count == b.row_count
                    checks.append(
                        Check(
                            "row count",
                            "rows",
                            Outcome.PASSED if ok else Outcome.FAILED,
                            [f"{a.row_count} vs {b.row_count} rows (Parquet footers)"],
                            target=name,
                            details={"mode": "count"},
                        )
                    )
                compared.append(name)
                continue
            if rows_mode == "fingerprint":
                res = diff_snapshots(repo, snapshots, a, b, mode="fingerprint")
                if res.fingerprint_match is None:
                    checks.append(
                        Check(
                            "fingerprint",
                            "rows",
                            Outcome.INCONCLUSIVE,
                            res.notes or ["fingerprints unavailable"],
                            target=name,
                        )
                    )
                else:
                    checks.append(
                        Check(
                            "fingerprint",
                            "rows",
                            Outcome.PASSED if res.fingerprint_match else Outcome.FAILED,
                            [
                                "probabilistic content fingerprint "
                                + ("matches" if res.fingerprint_match else "differs")
                            ],
                            target=name,
                            details={"mode": "fingerprint"},
                        )
                    )
                compared.append(name)
                continue
            if a.kind != SnapshotKind.FULL or b.kind != SnapshotKind.FULL:
                checks.append(
                    Check(
                        "dataset",
                        "rows",
                        Outcome.UNSUPPORTED,
                        [f"row comparison needs full snapshots ({a.kind.value} vs {b.kind.value})"],
                        target=name,
                    )
                )
                continue
            if rows_mode == "keyed" and not keys:
                checks.append(
                    Check(
                        "dataset",
                        "rows",
                        Outcome.UNSUPPORTED,
                        ["rows=keyed but no keys declared for this snapshot"],
                        target=name,
                    )
                )
                continue
            res = diff_snapshots(
                repo,
                snapshots,
                a,
                b,
                engine=engine,
                spark=spark,
                keys=keys if rows_mode in ("keyed", "unordered_exact") else None,
                numeric_tolerance=float(policy["numeric_tolerance"] or 0),
                timestamp_tolerance_us=int(policy.get("timestamp_tolerance_us") or 0),
                sample_limit=int(policy.get("max_difference_samples", 20)),
                sensitive_columns=sensitive_columns,
                statistics=rows_mode == "statistical",
            )
        except Exception as exc:  # noqa: BLE001 - a comparison that could not run is inconclusive, never a pass
            checks.append(
                Check(
                    "dataset",
                    "rows",
                    Outcome.INCONCLUSIVE,
                    [f"comparison could not run: {type(exc).__name__}: {exc}"[:500]],
                    target=name,
                )
            )
            continue
        compared.append(name)
        ev = [f"{res.left_rows} vs {res.right_rows} rows", f"engine {res.engine}, {res.mode}, {res.exactness}"]
        if rows_mode == "statistical":
            ok = res.left_rows == res.right_rows and not res.distribution_changes
            ev += [f"{d['column']}.{d['metric']}: {d['left']} vs {d['right']}" for d in res.distribution_changes[:5]]
            checks.append(
                Check(
                    "distribution",
                    "rows",
                    Outcome.PASSED if ok else Outcome.FAILED,
                    ev,
                    target=name,
                    details={"mode": "statistical", **res.as_dict()},
                )
            )
            continue
        if res.ambiguous_keys:
            ev.append(f"ambiguous keys {res.ambiguous_keys} (duplicate-aware multiset decides equality)")
        if res.data_equal:
            checks.append(
                Check(
                    "dataset",
                    "rows",
                    Outcome.PASSED,
                    [*ev, "no missing, extra or modified rows"],
                    target=name,
                    details={"mode": res.mode, "exactness": res.exactness},
                )
            )
        else:
            ev.append(
                f"only original: {res.only_left}, only replay: {res.only_right}"
                + (f", modified: {res.modified}" if res.modified is not None else "")
            )
            if res.duplicate_count_changes:
                ev.append(f"duplicate counts changed for {res.duplicate_count_changes} distinct rows")
            checks.append(
                Check(
                    "dataset",
                    "rows",
                    Outcome.FAILED,
                    ev,
                    target=name,
                    details={"mode": res.mode, "diff": res.as_dict()},
                )
            )
    scope.append("compared datasets: " + (", ".join(compared) or "none"))

    # ------------------------------------------------------------ exceptions
    ok_status = {"completed", "replay_completed", "partially_recorded"}
    o_ok, r_ok = orig_run.status.value in ok_status, rep_run.status.value in ok_status
    if o_ok and r_ok:
        checks.append(
            Check("exception behavior", "exceptions", Outcome.PASSED, ["both runs finished without an exception"])
        )
    elif not o_ok and not r_ok:
        same_failure = bool(orig_run.failure_signature) and orig_run.failure_signature == rep_run.failure_signature
        checks.append(
            Check(
                "exception behavior",
                "exceptions",
                Outcome.PASSED if same_failure else Outcome.FAILED,
                [
                    "both runs failed "
                    + ("with the same failure signature" if same_failure else "with different failures")
                ],
            )
        )
    else:
        checks.append(
            Check(
                "exception behavior",
                "exceptions",
                Outcome.FAILED,
                [f"original {orig_run.status.value}, replay {rep_run.status.value}"],
            )
        )

    # ------------------------------------------------------------ side effects of the replay
    writes = [
        a
        for a in store.list_actions(replayed)
        if a.side_effect in (SideEffect.EXTERNAL_WRITE, SideEffect.CATALOG_WRITE)
    ]
    if replay_nodes:
        checks.append(
            Check(
                "side-effect policy",
                "side_effects",
                Outcome.FAILED if writes else Outcome.PASSED,
                [f"{len(writes)} external write(s) by the replay"]
                if writes
                else ["the replay wrote only into the replay repository"],
            )
        )

    # ------------------------------------------------------------ environment (informational)
    if orig_run.environment_hash and rep_run.environment_hash:
        ea = EnvironmentManifest.model_validate(repo.objects.get_json(orig_run.environment_hash))
        eb = EnvironmentManifest.model_validate(repo.objects.get_json(rep_run.environment_hash))
        cmp = compare_environments(ea, eb)
        notable = cmp.by_severity(Severity.MEDIUM)
        checks.append(
            Check(
                "environment compatibility",
                "environment",
                Outcome.PASSED if not notable else Outcome.INCONCLUSIVE,
                [f"{d.key}: {d.before} -> {d.after}" for d in notable[:10]] or ["no medium or high environment drift"],
                details=cmp.as_dict(),
            )
        )
    else:
        checks.append(
            Check(
                "environment compatibility",
                "environment",
                Outcome.NOT_EXECUTED,
                ["environment manifest missing on one side"],
            )
        )
    scope.append("environment differences are reported but are not part of the verdict")

    outcome, classification = _verdict(checks, policy)
    result = ValidationResult(
        new_short_id("val", 5), original, replayed, policy, checks, outcome, classification, scope, now_iso()
    )
    if persist:
        result.result_hash = repo.objects.put_json(result.as_dict())
        store.insert_validation(
            result.validation_id, original, replayed, outcome.value, classification, result.result_hash
        )
        store.update_run(replayed, validation_status=outcome.value)
        repo.audit.append(
            "validation.recorded",
            target_kind="run",
            target_id=replayed,
            details={"original": original, "outcome": outcome.value, "validation_id": result.validation_id},
        )
    return result


def _verdict(checks: list[Check], policy: dict[str, Any]) -> tuple[Outcome, str]:
    relevant = [c for c in checks if c.category not in INFORMATIONAL]
    data = [c for c in relevant if c.category in DATA_CATEGORIES]
    data_passed = [c for c in data if c.outcome == Outcome.PASSED]
    if any(c.outcome == Outcome.FAILED for c in relevant):
        return Outcome.FAILED, "partially reproduced" if data_passed else "not reproduced"
    if not data_passed:
        if not [c for c in data if c.outcome not in (Outcome.NOT_EXECUTED,)]:
            return Outcome.INCONCLUSIVE, "not evaluated"
        return Outcome.INCONCLUSIVE, "inconclusive"
    missing = [c for c in data if c.outcome in (Outcome.NOT_EXECUTED, Outcome.INCONCLUSIVE, Outcome.UNSUPPORTED)]
    other_open = [c for c in relevant if c.category not in DATA_CATEGORIES and c.outcome != Outcome.PASSED]
    if (missing and policy.get("require_all_snapshots", True)) or other_open:
        return Outcome.INCONCLUSIVE, "partially reproduced"
    modes = {c.details.get("mode") for c in data_passed}
    if modes & {"statistical", "count"}:
        return Outcome.PASSED, "statistically consistent"
    if policy.get("numeric_tolerance") or policy.get("timestamp_tolerance_us"):
        return Outcome.PASSED, "equivalent within tolerance"
    return Outcome.PASSED, "exact match under the declared comparison policy"
