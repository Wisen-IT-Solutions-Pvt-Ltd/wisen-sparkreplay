"""Logical pipeline breakpoints.

Breakpoints fire in the *driver* when the recorder sees a matching event: a named
transformation is defined (``before``: its inputs; ``after``: its result), an action starts or
finishes, a registered function is applied, a checkpoint is taken, a registered predicate
returns the configured value, or a step's schema differs from a baseline run.

A breakpoint handler runs synchronously in the driver thread that triggered it. That pauses
Python-side orchestration only: Spark jobs already submitted keep running, and no executor
thread is ever blocked. Handlers and predicates are user code; a predicate that calls an
action (``count()``, ``isEmpty()``) starts a Spark job each time it is evaluated, so none are
evaluated unless configured.
"""

from __future__ import annotations

import builtins
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from ..ids import new_short_id
from ..models import SnapshotInfo
from ..utils.timeutil import now_iso

log = logging.getLogger("wisen_sparkreplay.breakpoints")


@dataclass
class Breakpoint:
    id: str
    position: str = "after"  # before | after
    transformation: str | None = None
    action: str | None = None
    function: str | None = None
    checkpoint: str | None = None
    pipeline: str | None = None
    snapshot: bool | str = False  # True/"full", "sample", "schema", "statistics"
    condition: str | None = None  # name of a registered predicate
    fire_when: bool = True
    on_schema_change: bool = False
    baseline_run: str | None = None
    handler: Callable[[BreakpointHit], None] | None = None
    enabled: bool = True
    max_hits: int | None = None
    hits: int = 0

    def describe(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "position": self.position,
            "transformation": self.transformation,
            "action": self.action,
            "function": self.function,
            "checkpoint": self.checkpoint,
            "pipeline": self.pipeline,
            "snapshot": self.snapshot,
            "condition": self.condition,
            "fire_when": self.fire_when,
            "on_schema_change": self.on_schema_change,
            "baseline_run": self.baseline_run,
            "enabled": self.enabled,
            "hits": self.hits,
        }


@dataclass
class BreakpointHit:
    breakpoint_id: str
    run_id: str
    node_id: str | None
    node_name: str | None
    position: str
    reason: str
    at: str
    frames: builtins.list[Any] = field(default_factory=list)
    snapshot: SnapshotInfo | None = None

    @property
    def df(self) -> Any:
        """The DataFrame at the breakpoint (the first input for ``before`` breakpoints)."""
        return self.frames[0] if self.frames else None

    def schema(self) -> Any:
        return self.df.schema if self.df is not None else None

    def preview(self, n: int = 10) -> builtins.list[Any]:
        """Bounded preview. Starts a Spark job (``take``)."""
        return list(self.df.take(n)) if self.df is not None else []

    def describe(self) -> dict[str, Any]:
        return {
            "breakpoint_id": self.breakpoint_id,
            "run_id": self.run_id,
            "node_id": self.node_id,
            "node_name": self.node_name,
            "position": self.position,
            "reason": self.reason,
            "at": self.at,
            "snapshot_id": self.snapshot.snapshot_id if self.snapshot else None,
        }


class BreakpointManager:
    def __init__(self) -> None:
        self._items: dict[str, Breakpoint] = {}
        self.history: builtins.list[BreakpointHit] = []

    def add(self, **kwargs: Any) -> Breakpoint:
        position = kwargs.get("position", "after")
        if position not in ("before", "after"):
            raise ValueError("position must be 'before' or 'after'")
        targets = [kwargs.get(k) for k in ("transformation", "action", "function", "checkpoint")]
        if not any(targets) and not kwargs.get("on_schema_change") and not kwargs.get("condition"):
            raise ValueError(
                "a breakpoint needs a transformation, action, function, checkpoint, condition or on_schema_change"
            )
        bp = Breakpoint(id=new_short_id("bp", 4), **kwargs)
        self._items[bp.id] = bp
        return bp

    def remove(self, bp_id: str) -> None:
        self._items.pop(bp_id, None)

    def clear(self) -> None:
        self._items.clear()

    def list(self) -> builtins.list[Breakpoint]:
        return list(self._items.values())

    def __bool__(self) -> bool:
        return bool(self._items)

    def candidates(self, *, pipeline: str, kind: str, name: str | None, position: str) -> builtins.list[Breakpoint]:
        out = []
        for bp in self._items.values():
            if not bp.enabled or (bp.max_hits is not None and bp.hits >= bp.max_hits):
                continue
            if bp.pipeline and bp.pipeline != pipeline:
                continue
            if bp.position != position and kind in ("transformation", "action", "function"):
                continue
            target = getattr(bp, kind, None) if kind in ("transformation", "action", "function", "checkpoint") else None
            if target is not None:
                if target == name:
                    out.append(bp)
                continue
            if (
                kind == "transformation"
                and position == "after"
                and (bp.on_schema_change or bp.condition)
                and not any((bp.transformation, bp.action, bp.function, bp.checkpoint))
            ):
                out.append(bp)  # pipeline-wide schema-change / condition breakpoints
        return out

    def record(self, hit: BreakpointHit, bp: Breakpoint) -> None:
        bp.hits += 1
        self.history.append(hit)
        if bp.handler is not None:
            try:
                bp.handler(hit)
            except Exception:
                log.exception("breakpoint handler %s raised; continuing the pipeline", bp.id)
                raise


def make_hit(
    bp: Breakpoint,
    run_id: str,
    node_id: str | None,
    node_name: str | None,
    position: str,
    reason: str,
    frames: builtins.list[Any],
) -> BreakpointHit:
    return BreakpointHit(bp.id, run_id, node_id, node_name, position, reason, now_iso(), frames)
