"""Execution timelines built from recorded evidence.

Ordering: events of one run are ordered by their per-run sequence number, which is the order
in which the driver-side recorder observed them. Timestamps are wall-clock readings and carry
their origin: ``driver`` (this package, Python driver clock), ``spark_status`` (read from the
status tracker after an action, so the time is the observation time, not the job time),
``spark_event_log`` (Spark's own timestamps, from the JVM driver clock) or ``inferred``.
Clocks of different hosts (Spark Connect clients, JVM drivers, executors) can differ, so the
timeline never re-orders events by timestamp across origins and never invents missing ones.
"""

from __future__ import annotations

import io
import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .exceptions import OptionalDependencyError, RepositoryError
from .models import Event, EventOrigin

if TYPE_CHECKING:
    from .repository import Repository

MAX_EVENT_LOG_LINES = 5_000_000
NAVIGATION_KINDS = {
    "transformation": ("transformation.defined", "transformation.named", "source.tracked"),
    "failure": (
        "action.failed",
        "run.failed",
        "snapshot.failed",
        "spark.task_failed",
        "spark.stage_failed",
        "spark.job_failed",
        "run.interrupted",
    ),
    "snapshot": ("snapshot.started", "snapshot.completed", "snapshot.failed"),
    "action": ("action.started", "action.finished", "action.failed"),
    "breakpoint": ("breakpoint.hit",),
}


@dataclass
class TimelineEntry:
    seq: int
    ts: str
    kind: str
    origin: str
    node: str | None
    action: str | None
    summary: str
    data: dict[str, Any]

    def as_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "ts": self.ts,
            "kind": self.kind,
            "origin": self.origin,
            "node": self.node,
            "action": self.action,
            "summary": self.summary,
            "data": self.data,
        }


def _summary(e: Event, names: dict[str, str]) -> str:
    d = e.data
    node = names.get(e.node_id or "", e.node_id or "")
    k = e.kind
    if k == "transformation.defined":
        return f"defined {d.get('name')} ({d.get('op')})"
    if k == "transformation.named":
        return f"renamed {d.get('from')} -> {d.get('to')}"
    if k == "source.tracked":
        return f"input {d.get('name')}"
    if k.startswith("action."):
        extra = f" in {d.get('ms')} ms" if d.get("ms") is not None else ""
        return f"{k.split('.', 1)[1]} {d.get('op')} on {node}{extra}" + (
            f": {d.get('error')}" if d.get("error") else ""
        )
    if k.startswith("snapshot."):
        return f"snapshot {d.get('name')} {k.split('.', 1)[1]}" + (
            f" ({d.get('rows')} rows)" if d.get("rows") is not None else ""
        )
    if k.startswith("spark."):
        return (
            " ".join(f"{a}={b}" for a, b in d.items() if a in ("job_id", "stage_id", "result", "reason", "tasks"))[:200]
            or k
        )
    if k == "run.failed":
        return f"run failed: {d.get('message', '')[:200]}"
    if k == "breakpoint.hit":
        return f"breakpoint {d.get('breakpoint_id')}: {d.get('reason')}"
    return ", ".join(f"{a}={b}" for a, b in list(d.items())[:4])[:200]


class Timeline:
    def __init__(self, repo: Repository, run_id: str) -> None:
        self.repo = repo
        self.run_id = run_id
        self.names = {n.node_id: n.name for n in repo.store.get_nodes(run_id)}
        self.events = repo.store.list_events(run_id)

    def entries(
        self,
        *,
        kinds: list[str] | None = None,
        category: str | None = None,
        node: str | None = None,
        origin: str | None = None,
        text: str | None = None,
        since_seq: int | None = None,
        limit: int | None = None,
    ) -> list[TimelineEntry]:
        wanted = set(kinds or [])
        if category:
            wanted |= set(NAVIGATION_KINDS.get(category, ()))
        node_id = None
        if node:
            node_id = node if node in self.names else next((i for i, n in self.names.items() if n == node), node)
        out = []
        for e in self.events:
            if (
                wanted
                and e.kind not in wanted
                and not any(e.kind.startswith(w.rstrip("*")) for w in wanted if w.endswith("*"))
            ):
                continue
            if node_id and e.node_id != node_id:
                continue
            if origin and e.origin.value != origin:
                continue
            if since_seq is not None and e.seq <= since_seq:
                continue
            entry = TimelineEntry(
                e.seq,
                e.ts,
                e.kind,
                e.origin.value,
                self.names.get(e.node_id or "", e.node_id),
                e.action_id,
                _summary(e, self.names),
                e.data,
            )
            if (
                text
                and text.lower() not in (entry.summary + " " + e.kind + " " + json.dumps(e.data, default=str)).lower()
            ):
                continue
            out.append(entry)
            if limit and len(out) >= limit:
                break
        return out

    def failures(self) -> list[TimelineEntry]:
        return self.entries(category="failure")

    def snapshots(self) -> list[TimelineEntry]:
        return self.entries(category="snapshot")

    def first_failure(self) -> TimelineEntry | None:
        f = self.failures()
        return f[0] if f else None

    def compare(self, other: Timeline) -> dict[str, Any]:
        """Compare event sequences by kind and step name (ids and timestamps are ignored)."""

        def signature(t: Timeline) -> list[str]:
            return [
                f"{e.kind}:{t.names.get(e.node_id or '', '')}"
                for e in t.events
                if e.origin == EventOrigin.DRIVER and not e.kind.startswith("parameter.")
            ]

        a, b = signature(self), signature(other)
        counts_a: dict[str, int] = {}
        counts_b: dict[str, int] = {}
        for e in self.events:
            counts_a[e.kind] = counts_a.get(e.kind, 0) + 1
        for e in other.events:
            counts_b[e.kind] = counts_b.get(e.kind, 0) + 1
        prefix = 0
        for x, y in zip(a, b, strict=False):
            if x != y:
                break
            prefix += 1
        return {
            "identical_sequence": a == b,
            "common_prefix": prefix,
            "first_divergence": {
                "baseline": a[prefix] if prefix < len(a) else None,
                "candidate": b[prefix] if prefix < len(b) else None,
            },
            "kind_counts": {
                k: [counts_a.get(k, 0), counts_b.get(k, 0)]
                for k in sorted(set(counts_a) | set(counts_b))
                if counts_a.get(k, 0) != counts_b.get(k, 0)
            },
            "duration_ms": [_duration_ms(self.events), _duration_ms(other.events)],
        }


def _duration_ms(events: list[Event]) -> float | None:
    drv = [e for e in events if e.origin == EventOrigin.DRIVER and e.mono_ns is not None]
    if len(drv) < 2:
        return None
    return round(((drv[-1].mono_ns or 0) - (drv[0].mono_ns or 0)) / 1e6, 3)


# ---------------------------------------------------------------------- Spark event logs


def _open_event_log(path: Path) -> Iterator[str]:
    name = path.name.lower()
    if name.endswith((".lz4", ".snappy", ".lzf")):
        raise RepositoryError(f"event log codec of {path.name} is not supported; use an uncompressed or zstd event log")
    if name.endswith((".zstd", ".zst")):
        try:
            import zstandard
        except ImportError as exc:  # pragma: no cover
            raise OptionalDependencyError("Reading zstd event logs", "all", "zstandard") from exc
        with open(path, "rb") as raw:
            reader = zstandard.ZstdDecompressor().stream_reader(raw)
            yield from io.TextIOWrapper(reader, encoding="utf-8", errors="replace")
        return
    with open(path, encoding="utf-8", errors="replace") as f:
        yield from f


def _ms(value: Any) -> str | None:
    if not isinstance(value, (int, float)) or value <= 0:
        return None
    return datetime.fromtimestamp(value / 1000.0, tz=timezone.utc).isoformat(timespec="milliseconds")


def import_event_log(repo: Repository, run_id: str, path: str | Path, *, all_jobs: bool = False) -> dict[str, int]:
    """Import job, stage and failed-task events of a Spark event log into a run's timeline.

    Jobs are matched to the run through the job group the recorder sets for each action
    (``wsr:<run_id>:<action_id>``); pass ``all_jobs=True`` to import every job. Timestamps are
    Spark's own (JVM driver clock).
    """
    p = Path(path)
    if p.is_dir():
        files = sorted(x for x in p.iterdir() if x.is_file() and not x.name.startswith("."))
    else:
        files = [p]
    prefix = f"wsr:{run_id}:"
    jobs: dict[int, str | None] = {}
    stages: dict[int, int] = {}
    counts = {"jobs": 0, "stages": 0, "failed_tasks": 0, "lines": 0}
    store = repo.store
    for f in files:
        for line in _open_event_log(f):
            counts["lines"] += 1
            if counts["lines"] > MAX_EVENT_LOG_LINES:
                raise RepositoryError(
                    f"event log has more than {MAX_EVENT_LOG_LINES} lines; import a single application log"
                )
            if '"Event"' not in line:
                continue
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            kind = ev.get("Event")
            if kind == "SparkListenerJobStart":
                props = ev.get("Properties") or {}
                group = props.get("spark.jobGroup.id")
                if not all_jobs and not (isinstance(group, str) and group.startswith(prefix)):
                    continue
                jid = int(ev.get("Job ID", -1))
                action = group[len(prefix) :] if isinstance(group, str) and group.startswith(prefix) else None
                jobs[jid] = action
                for sid in ev.get("Stage IDs") or []:
                    stages[int(sid)] = jid
                store.add_event(
                    run_id,
                    "spark.job_started",
                    action_id=action,
                    origin=EventOrigin.SPARK_EVENT_LOG,
                    ts=_ms(ev.get("Submission Time")),
                    data={"job_id": jid, "stages": len(ev.get("Stage IDs") or [])},
                )
                counts["jobs"] += 1
            elif kind == "SparkListenerJobEnd":
                jid = int(ev.get("Job ID", -1))
                if jid not in jobs:
                    continue
                result = (ev.get("Job Result") or {}).get("Result")
                store.add_event(
                    run_id,
                    "spark.job_failed" if result != "JobSucceeded" else "spark.job_finished",
                    action_id=jobs[jid],
                    origin=EventOrigin.SPARK_EVENT_LOG,
                    ts=_ms(ev.get("Completion Time")),
                    data={"job_id": jid, "result": result},
                )
            elif kind == "SparkListenerStageCompleted":
                info = ev.get("Stage Info") or {}
                sid = int(info.get("Stage ID", -1))
                if sid not in stages:
                    continue
                failure = info.get("Failure Reason")
                store.add_event(
                    run_id,
                    "spark.stage_failed" if failure else "spark.stage_finished",
                    action_id=jobs.get(stages[sid]),
                    origin=EventOrigin.SPARK_EVENT_LOG,
                    ts=_ms(info.get("Completion Time")),
                    data={
                        "stage_id": sid,
                        "job_id": stages[sid],
                        "tasks": info.get("Number of Tasks"),
                        "reason": (failure or "")[:500],
                    },
                )
                counts["stages"] += 1
            elif kind == "SparkListenerTaskEnd":
                sid = int(ev.get("Stage ID", -1))
                reason = (ev.get("Task End Reason") or {}).get("Reason")
                if sid not in stages or reason in (None, "Success"):
                    continue
                tinfo = ev.get("Task Info") or {}
                store.add_event(
                    run_id,
                    "spark.task_failed",
                    action_id=jobs.get(stages[sid]),
                    origin=EventOrigin.SPARK_EVENT_LOG,
                    ts=_ms(tinfo.get("Finish Time")),
                    data={
                        "stage_id": sid,
                        "task_id": tinfo.get("Task ID"),
                        "attempt": tinfo.get("Attempt"),
                        "speculative": tinfo.get("Speculative"),
                        "reason": reason,
                        "executor": tinfo.get("Executor ID"),
                    },
                )
                counts["failed_tasks"] += 1
    repo.audit.append("timeline.event_log_imported", target_kind="run", target_id=run_id, details=dict(counts.items()))
    return counts
