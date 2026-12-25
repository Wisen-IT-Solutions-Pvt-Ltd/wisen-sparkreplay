"""Replayable operation catalog (the intermediate replay representation).

Every recorded transformation is a descriptor ``(op, op_version, inputs, params)``. ``op`` is
either a public DataFrame/GroupedData method from the allowlist below, ``function`` (a
registered Python callable), ``sql`` (a Spark SQL query over recorded temporary views) or
``input`` (a source). Replay looks the op up here and calls the same public method by name
with the decoded structured arguments. Nothing is ever evaluated from text, and an op that is
not in this catalog cannot be replayed (it is recorded as ``untracked:<method>``).

Each spec declares a category, side-effect class, determinism class and notes; the
determinism analyzer and the rule catalog read them.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from .models import Determinism, SideEffect

OP_VERSION = "1"


@dataclass(frozen=True)
class OperationSpec:
    name: str
    category: str
    determinism: Determinism = Determinism.DETERMINISTIC
    multi_input: bool = False
    identity_on_replay: bool = False  # caching hints: replay applies nothing
    notes: str = ""
    version: str = OP_VERSION


def _spec(name: str, category: str, **kw: Any) -> OperationSpec:
    return OperationSpec(name, category, **kw)


TRANSFORMATIONS: dict[str, OperationSpec] = {
    s.name: s
    for s in [
        _spec("select", "projection"),
        _spec("selectExpr", "projection"),
        _spec("filter", "filter"),
        _spec("where", "filter"),
        _spec("withColumn", "projection"),
        _spec("withColumns", "projection"),
        _spec("withColumnRenamed", "projection"),
        _spec("withColumnsRenamed", "projection"),
        _spec("withMetadata", "projection"),
        _spec("drop", "projection"),
        _spec("toDF", "projection"),
        _spec("alias", "projection"),
        _spec("hint", "planning"),
        _spec("distinct", "deduplication"),
        _spec(
            "dropDuplicates",
            "deduplication",
            determinism=Determinism.DEPENDS,
            notes="with a column subset, which duplicate survives depends on partitioning and ordering",
        ),
        _spec("drop_duplicates", "deduplication", determinism=Determinism.DEPENDS),
        _spec("dropDuplicatesWithinWatermark", "deduplication", determinism=Determinism.DEPENDS),
        _spec("join", "join", multi_input=True),
        _spec("crossJoin", "join", multi_input=True),
        _spec("union", "set", multi_input=True),
        _spec("unionAll", "set", multi_input=True),
        _spec("unionByName", "set", multi_input=True),
        _spec("intersect", "set", multi_input=True),
        _spec("intersectAll", "set", multi_input=True),
        _spec("exceptAll", "set", multi_input=True),
        _spec("subtract", "set", multi_input=True),
        _spec("orderBy", "ordering"),
        _spec("sort", "ordering"),
        _spec("sortWithinPartitions", "ordering", determinism=Determinism.ORDER_DEPENDENT),
        _spec(
            "limit",
            "limit",
            determinism=Determinism.ORDER_DEPENDENT,
            notes="which rows are kept is defined only under a total ordering",
        ),
        _spec("offset", "limit", determinism=Determinism.ORDER_DEPENDENT),
        _spec(
            "repartition",
            "partitioning",
            determinism=Determinism.DEPENDS,
            notes="round-robin repartition(n) assigns rows to partitions nondeterministically",
        ),
        _spec("repartitionByRange", "partitioning", determinism=Determinism.DEPENDS),
        _spec("coalesce", "partitioning"),
        _spec(
            "sample",
            "sampling",
            determinism=Determinism.DEPENDS,
            notes="deterministic only with a seed and identical partitioning",
        ),
        _spec("sampleBy", "sampling", determinism=Determinism.DEPENDS),
        _spec("fillna", "cleanup"),
        _spec("dropna", "cleanup"),
        _spec("replace", "cleanup"),
        _spec("unpivot", "reshape"),
        _spec("melt", "reshape"),
        _spec("withWatermark", "streaming"),
        _spec("describe", "statistics"),
        _spec("summary", "statistics"),
        _spec("cache", "caching", identity_on_replay=True),
        _spec("persist", "caching", identity_on_replay=True),
    ]
}

GROUPING_METHODS = {"groupBy", "groupby", "rollup", "cube"}
GROUPED_METHODS = {"agg", "count", "sum", "avg", "mean", "min", "max", "applyInPandas", "applyInArrow"}
JOIN_OPS = {"join", "crossJoin"}
AGGREGATE_OPS = {"grouped", "distinct", "dropDuplicates", "drop_duplicates"}


@dataclass(frozen=True)
class ActionSpec:
    name: str
    side_effect: SideEffect
    returns_dataframe: bool = False
    notes: str = ""


ACTIONS: dict[str, ActionSpec] = {
    s.name: s
    for s in [
        ActionSpec("count", SideEffect.NONE),
        ActionSpec("isEmpty", SideEffect.NONE),
        ActionSpec("collect", SideEffect.DRIVER_COLLECT),
        ActionSpec("take", SideEffect.DRIVER_COLLECT),
        ActionSpec("head", SideEffect.DRIVER_COLLECT),
        ActionSpec("first", SideEffect.DRIVER_COLLECT),
        ActionSpec("tail", SideEffect.DRIVER_COLLECT),
        ActionSpec("show", SideEffect.DRIVER_COLLECT),
        ActionSpec("toPandas", SideEffect.DRIVER_COLLECT),
        ActionSpec("toArrow", SideEffect.DRIVER_COLLECT),
        ActionSpec("toLocalIterator", SideEffect.DRIVER_COLLECT),
        ActionSpec("foreach", SideEffect.USER_CODE, notes="runs user code on executors"),
        ActionSpec("foreachPartition", SideEffect.USER_CODE, notes="runs user code on executors"),
        ActionSpec(
            "checkpoint",
            SideEffect.NONE,
            returns_dataframe=True,
            notes="Spark native checkpoint: truncates lineage; not a durable replay artifact",
        ),
        ActionSpec(
            "localCheckpoint", SideEffect.NONE, returns_dataframe=True, notes="executor-local, lost with executors"
        ),
    ]
}

WRITER_CONFIG_METHODS = {"mode", "format", "option", "options", "partitionBy", "bucketBy", "sortBy", "clusterBy"}
WRITER_TERMINALS: dict[str, SideEffect] = {
    "save": SideEffect.EXTERNAL_WRITE,
    "parquet": SideEffect.EXTERNAL_WRITE,
    "csv": SideEffect.EXTERNAL_WRITE,
    "json": SideEffect.EXTERNAL_WRITE,
    "orc": SideEffect.EXTERNAL_WRITE,
    "text": SideEffect.EXTERNAL_WRITE,
    "jdbc": SideEffect.EXTERNAL_WRITE,
    "saveAsTable": SideEffect.CATALOG_WRITE,
    "insertInto": SideEffect.CATALOG_WRITE,
}


@dataclass
class ReplayContext:
    """What an operation needs at replay time."""

    spark: Any
    registry: Any
    overrides: dict[str, Callable[..., Any]] = field(default_factory=dict)
    temp_view_prefix: str = ""


def apply_method(df: Any, method: str, args: list[Any], kwargs: dict[str, Any]) -> Any:
    if method not in TRANSFORMATIONS:
        raise KeyError(method)
    if TRANSFORMATIONS[method].identity_on_replay:
        return df
    return getattr(df, method)(*args, **kwargs)


def apply_grouped(df: Any, params: dict[str, Any], decode: Callable[[Any], Any]) -> Any:
    group = params["group"]
    if group["method"] not in GROUPING_METHODS:
        raise KeyError(group["method"])
    gd = getattr(df, group["method"])(*decode(group["args"]), **{k: decode(v) for k, v in group["kwargs"].items()})
    pivot = params.get("pivot")
    if pivot:
        gd = gd.pivot(*decode(pivot["args"]), **{k: decode(v) for k, v in pivot["kwargs"].items()})
    agg = params["agg"]
    if agg["method"] not in GROUPED_METHODS:
        raise KeyError(agg["method"])
    return getattr(gd, agg["method"])(*decode(agg["args"]), **{k: decode(v) for k, v in agg["kwargs"].items()})


def catalog() -> list[dict[str, Any]]:
    """The operation catalog as plain data (for documentation and ``sparkreplay doctor``)."""
    rows = [
        {
            "op": s.name,
            "category": s.category,
            "determinism": s.determinism.value,
            "multi_input": s.multi_input,
            "version": s.version,
            "notes": s.notes,
        }
        for s in TRANSFORMATIONS.values()
    ]
    rows.append(
        {
            "op": "grouped",
            "category": "aggregation",
            "determinism": "depends",
            "multi_input": False,
            "version": OP_VERSION,
            "notes": f"{'/'.join(sorted(GROUPING_METHODS))} + optional pivot + {'/'.join(sorted(GROUPED_METHODS))}",
        }
    )
    for name, notes in (
        ("function", "registered Python function (trusted callable registry)"),
        ("sql", "Spark SQL query over recorded temporary views; read-only by default"),
        ("input", "source dataset: captured snapshot, immutable version or re-readable descriptor"),
    ):
        rows.append(
            {
                "op": name,
                "category": name,
                "determinism": "depends",
                "multi_input": True,
                "version": OP_VERSION,
                "notes": notes,
            }
        )
    return rows
