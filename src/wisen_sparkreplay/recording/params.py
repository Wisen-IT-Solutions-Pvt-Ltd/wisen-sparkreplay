"""Structured encoding of DataFrame method arguments.

Arguments are stored as JSON with explicit type tags, so a replay can rebuild the exact call
without evaluating code. Values that have no lossless, portable representation are recorded
for display but make the operation non-replayable from its descriptor:

* ``pyspark.sql.Column`` objects. PySpark offers no public, lossless serialization of a
  Column (Spark 4 renders ``str(col)`` in an internal prefix form such as
  ``and(>(id, 1), ...)`` that is not valid SQL), so the recorder keeps the display text only.
  Use :func:`expr` (a Spark SQL expression string) or a registered function instead.
* window specifications, storage levels, arbitrary Python objects;
* unregistered callables (lambdas, local functions).

Tags: ``$expr``, ``$input``, ``$tuple``, ``$dict``, ``$type``, ``$datetime``, ``$date``,
``$decimal``, ``$float``, ``$callable``, ``$column``, ``$opaque``.
"""

from __future__ import annotations

import math
from datetime import date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from ..exceptions import ReplayError

if TYPE_CHECKING:
    from ..functions import FunctionRegistry

MAX_EXPR_CHARS = 100_000
MAX_STRING_CHARS = 1_000_000


class ReplayExpr:
    """A Spark SQL expression string that is recorded verbatim and replayed with ``F.expr``.

    >>> from wisen_sparkreplay import expr
    >>> df.withColumn("name", expr("lower(trim(name))"))       # doctest: +SKIP
    """

    __slots__ = ("sql",)

    def __init__(self, sql: str) -> None:
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("expr() needs a non-empty Spark SQL expression string")
        if len(sql) > MAX_EXPR_CHARS:
            raise ValueError(f"expression longer than {MAX_EXPR_CHARS} characters")
        self.sql = sql

    def to_column(self) -> Any:
        from pyspark.sql import functions as F

        return F.expr(self.sql)

    def __repr__(self) -> str:
        return f"expr({self.sql!r})"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ReplayExpr) and other.sql == self.sql

    def __hash__(self) -> int:
        return hash(("ReplayExpr", self.sql))


def expr(sql: str) -> ReplayExpr:
    """Mark a Spark SQL expression so that it is recorded losslessly and is replayable."""
    return ReplayExpr(sql)


def is_spark_column(value: Any) -> bool:
    t = type(value)
    return t.__name__ == "Column" and t.__module__.startswith("pyspark")


def is_spark_dataframe(value: Any) -> bool:
    t = type(value)
    return t.__name__ == "DataFrame" and t.__module__.startswith("pyspark")


def is_spark_datatype(value: Any) -> bool:
    return type(value).__module__.startswith("pyspark.sql.types") and hasattr(value, "jsonValue")


def column_text(col: Any) -> str:
    text = str(col)
    if text.startswith("Column<'") and text.endswith("'>"):
        return text[8:-2]
    return text


class Encoder:
    """Encodes one call's arguments; collects DataFrame inputs and replay issues."""

    def __init__(self, input_resolver: Any, registry: FunctionRegistry | None = None) -> None:
        # input_resolver(value) -> index into the operation's input list for DataFrame-like values
        self.input_resolver = input_resolver
        self.registry = registry
        self.issues: list[str] = []
        self.needs_registered = False

    def encode(self, value: Any) -> Any:
        from .tracked import TrackedDataFrame  # local import: avoids a cycle

        if value is None or isinstance(value, (bool, int, str)):
            if isinstance(value, str) and len(value) > MAX_STRING_CHARS:
                self.issues.append("string argument longer than the recording limit")
                return {"$opaque": "long string"}
            return value
        if isinstance(value, float):
            if math.isnan(value) or math.isinf(value):
                return {"$float": repr(value)}
            return value
        if isinstance(value, ReplayExpr):
            return {"$expr": value.sql}
        if isinstance(value, TrackedDataFrame) or is_spark_dataframe(value):
            return {"$input": self.input_resolver(value)}
        if isinstance(value, tuple):
            return {"$tuple": [self.encode(v) for v in value]}
        if isinstance(value, list):
            return [self.encode(v) for v in value]
        if isinstance(value, dict):
            if not all(isinstance(k, str) for k in value):
                self.issues.append("dictionary with non-string keys")
                return {"$opaque": "dict with non-string keys"}
            return {"$dict": {k: self.encode(v) for k, v in value.items()}}
        if is_spark_column(value):
            self.issues.append(
                f"Column object `{column_text(value)[:120]}` has no lossless serialization; "
                "use expr('...') or a registered function to make this step replayable"
            )
            return {"$column": column_text(value)[:2000]}
        if is_spark_datatype(value):
            return {"$type": value.json()}
        if isinstance(value, datetime):
            return {"$datetime": value.isoformat()}
        if isinstance(value, date):
            return {"$date": value.isoformat()}
        if isinstance(value, Decimal):
            return {"$decimal": str(value)}
        if callable(value):
            entry = self.registry.lookup_callable(value) if self.registry else None
            if entry is None:
                name = getattr(value, "__qualname__", type(value).__name__)
                self.issues.append(f"callable {name} is not registered (register it with @replay.register_function)")
                return {"$callable": name, "registered": None}
            self.needs_registered = True
            return {"$callable": entry.qualname, "registered": {"name": entry.name, "version": entry.version}}
        self.issues.append(f"argument of type {type(value).__name__} cannot be recorded structurally")
        return {"$opaque": type(value).__name__}


def encode_call(
    args: tuple[Any, ...], kwargs: dict[str, Any], input_resolver: Any, registry: FunctionRegistry | None = None
) -> tuple[dict[str, Any], list[str], bool]:
    enc = Encoder(input_resolver, registry)
    encoded = {"args": [enc.encode(a) for a in args], "kwargs": {k: enc.encode(v) for k, v in kwargs.items()}}
    return encoded, enc.issues, enc.needs_registered


def decode(value: Any, inputs: list[Any], registry: FunctionRegistry | None = None, *, keep_expr: bool = False) -> Any:
    """Rebuild a recorded argument. Never evaluates code: only tagged, structured values.

    ``keep_expr=True`` returns :class:`ReplayExpr` objects instead of Columns, so that a replay
    through the tracked API records the expression losslessly again.
    """
    if isinstance(value, list):
        return [decode(v, inputs, registry, keep_expr=keep_expr) for v in value]
    if not isinstance(value, dict):
        return value
    if len(value) not in (1, 2):
        raise ReplayError(f"unrecognized encoded argument {sorted(value)}")
    if "$expr" in value:
        e = ReplayExpr(str(value["$expr"]))
        return e if keep_expr else e.to_column()
    if "$input" in value:
        idx = int(value["$input"])
        if idx < 0 or idx >= len(inputs):
            raise ReplayError(f"encoded input reference {idx} out of range")
        return inputs[idx]
    if "$tuple" in value:
        return tuple(decode(v, inputs, registry, keep_expr=keep_expr) for v in value["$tuple"])
    if "$dict" in value:
        return {k: decode(v, inputs, registry, keep_expr=keep_expr) for k, v in value["$dict"].items()}
    if "$type" in value:
        from pyspark.sql.types import _parse_datatype_json_string

        return _parse_datatype_json_string(str(value["$type"]))
    if "$datetime" in value:
        return datetime.fromisoformat(str(value["$datetime"]))
    if "$date" in value:
        return date.fromisoformat(str(value["$date"]))
    if "$decimal" in value:
        return Decimal(str(value["$decimal"]))
    if "$float" in value:
        return float(str(value["$float"]))
    if "$callable" in value:
        reg = value.get("registered")
        if not reg or registry is None:
            raise ReplayError(f"callable {value['$callable']} was not registered when it was recorded")
        return registry.require(str(reg["name"]), str(reg["version"])).func
    if "$column" in value:
        raise ReplayError(f"Column object `{value['$column'][:80]}` cannot be rebuilt from its recorded text")
    if "$opaque" in value:
        raise ReplayError(f"argument of type {value['$opaque']} was not recorded structurally")
    raise ReplayError(f"unrecognized encoded argument {sorted(value)}")


def iter_texts(value: Any) -> list[str]:
    """All human-readable texts inside encoded parameters (for determinism and search analysis)."""
    out: list[str] = []
    if isinstance(value, str):
        out.append(value)
    elif isinstance(value, list):
        for v in value:
            out.extend(iter_texts(v))
    elif isinstance(value, dict):
        for k, v in value.items():
            if k in ("$expr", "$column", "$callable") and isinstance(v, str):
                out.append(v)
            else:
                out.extend(iter_texts(v))
    return out


def display_call(method: str, encoded: dict[str, Any]) -> str:
    def show(v: Any) -> str:
        if isinstance(v, dict):
            if "$expr" in v:
                return f"expr({v['$expr']!r})"
            if "$column" in v:
                return f"Column<{v['$column']}>"
            if "$input" in v:
                return f"<input {v['$input']}>"
            if "$tuple" in v:
                return "(" + ", ".join(show(x) for x in v["$tuple"]) + ")"
            if "$dict" in v:
                return "{" + ", ".join(f"{k!r}: {show(x)}" for k, x in v["$dict"].items()) + "}"
            if "$callable" in v:
                return str(v["$callable"])
            if "$type" in v:
                return "<type>"
            for tag in ("$datetime", "$date", "$decimal", "$float"):
                if tag in v:
                    return str(v[tag])
            return "<opaque>"
        if isinstance(v, list):
            return "[" + ", ".join(show(x) for x in v) + "]"
        return repr(v)

    parts = [show(a) for a in encoded.get("args", [])]
    parts += [f"{k}={show(v)}" for k, v in encoded.get("kwargs", {}).items()]
    text = f"{method}({', '.join(parts)})"
    return text if len(text) <= 500 else text[:497] + "..."
