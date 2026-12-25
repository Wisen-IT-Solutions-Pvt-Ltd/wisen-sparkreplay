"""Explicit DataFrame wrappers that record transformations and actions.

``TrackedDataFrame`` wraps (does not subclass, does not monkey-patch) a PySpark DataFrame.
Allowlisted transformations return new tracked frames and add a node to the execution graph;
actions run through the recorder so their timing, Spark job ids and failures are captured.
Any other attribute is passed through to the underlying DataFrame; if it returns a DataFrame
the result is still tracked, but as an ``untracked:<method>`` step that cannot be replayed.

Known limitations:

* ``isinstance(tracked, DataFrame)`` is False; pass ``tracked.df`` (or ``tracked.unwrap()``)
  to third-party code that checks the type. Such code is outside the recording.
* ``F.broadcast(tracked)`` and other functions that take a DataFrame need ``tracked.df``;
  prefer ``tracked.hint("broadcast")``, which is recorded.
* Column objects are recorded as display text only (see :mod:`.params`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ..operations import (
    ACTIONS,
    GROUPED_METHODS,
    GROUPING_METHODS,
    TRANSFORMATIONS,
    WRITER_CONFIG_METHODS,
    WRITER_TERMINALS,
)
from ..security.redaction import REDACTED, is_sensitive_key
from .params import ReplayExpr, is_spark_dataframe

if TYPE_CHECKING:
    from ..models import Node
    from .session import RecordingSession


def unwrap(value: Any) -> Any:
    """Recursively replace tracked frames with DataFrames and ``expr()`` with Columns."""
    if isinstance(value, TrackedDataFrame):
        return value.df
    if isinstance(value, ReplayExpr):
        return value.to_column()
    if isinstance(value, list):
        return [unwrap(v) for v in value]
    if isinstance(value, tuple):
        return tuple(unwrap(v) for v in value)
    if isinstance(value, dict):
        return {k: unwrap(v) for k, v in value.items()}
    return value


class TrackedDataFrame:
    __slots__ = ("__weakref__", "_df", "_node_id", "_session")
    _df: Any
    _node_id: str
    _session: RecordingSession

    def __init__(self, df: Any, session: RecordingSession, node_id: str) -> None:
        object.__setattr__(self, "_df", df)
        object.__setattr__(self, "_session", session)
        object.__setattr__(self, "_node_id", node_id)

    # ------------------------------------------------------------------ identity
    @property
    def df(self) -> Any:
        """The wrapped PySpark DataFrame."""
        return self._df

    def unwrap(self) -> Any:
        return self._df

    @property
    def node_id(self) -> str:
        return self._node_id

    @property
    def node(self) -> Node:
        return self._session.node(self._node_id)

    @property
    def name(self) -> str:
        return self._session.node(self._node_id).name

    @property
    def session(self) -> RecordingSession:
        return self._session

    def named(self, name: str) -> TrackedDataFrame:
        """Give this step a stable name (used for replay boundaries, debugging and comparison)."""
        self._session._rename(self, name)
        return self

    # ------------------------------------------------------------------ dispatch
    def __getattr__(self, item: str) -> Any:
        if item.startswith("__"):
            raise AttributeError(item)
        session = self._session
        if item in TRANSFORMATIONS:
            return lambda *a, **k: session._transform(self, item, a, k)
        if item in GROUPING_METHODS:
            return lambda *a, **k: session._group(self, item, a, k)
        if item in ACTIONS:
            return lambda *a, **k: session._action(self, item, a, k)
        if item in (
            "createOrReplaceTempView",
            "createTempView",
            "createGlobalTempView",
            "createOrReplaceGlobalTempView",
        ):
            return lambda name: session._register_view(self, item, name)
        attr = getattr(self._df, item)
        if callable(attr):
            return session._passthrough(self, item, attr)
        return attr

    def __setattr__(self, key: str, value: Any) -> None:
        raise AttributeError("TrackedDataFrame is immutable")

    def __getitem__(self, item: Any) -> Any:
        result = self._df[unwrap(item)]
        if is_spark_dataframe(result):
            return self._session._untracked_result(self, "__getitem__", result, (item,), {})
        return result

    def __dir__(self) -> list[str]:
        return sorted(set(dir(type(self))) | set(dir(self._df)))

    def __repr__(self) -> str:
        try:
            name = self.name
        except Exception:  # noqa: BLE001
            name = self._node_id
        return f"TrackedDataFrame[{name}]<{self._df!r}>"

    def _repr_html_(self) -> Any:
        fn = getattr(self._df, "_repr_html_", None)
        return fn() if fn else None

    # ------------------------------------------------------------------ special members
    @property
    def write(self) -> TrackedWriter:
        return TrackedWriter(self._session, self, self._df.write)

    @property
    def na(self) -> _NaProxy:
        return _NaProxy(self)

    def transform(self, func: Any, *args: Any, **kwargs: Any) -> TrackedDataFrame:
        """``DataFrame.transform`` through the recorder: replayable when ``func`` is registered."""
        return self._session._apply_function(func, [self], args, kwargs, name=None)

    def cache(self) -> TrackedDataFrame:
        out: TrackedDataFrame = self._session._transform(self, "cache", (), {})
        return out

    def persist(self, *args: Any, **kwargs: Any) -> TrackedDataFrame:
        out: TrackedDataFrame = self._session._transform(self, "persist", args, kwargs)
        return out

    def unpersist(self, blocking: bool = False) -> TrackedDataFrame:
        self._df.unpersist(blocking)
        return self


class _NaProxy:
    __slots__ = ("_t",)

    def __init__(self, tracked: TrackedDataFrame) -> None:
        self._t = tracked

    def fill(self, *a: Any, **k: Any) -> TrackedDataFrame:
        out: TrackedDataFrame = self._t._session._transform(self._t, "fillna", a, k)
        return out

    def drop(self, *a: Any, **k: Any) -> TrackedDataFrame:
        out: TrackedDataFrame = self._t._session._transform(self._t, "dropna", a, k)
        return out

    def replace(self, *a: Any, **k: Any) -> TrackedDataFrame:
        out: TrackedDataFrame = self._t._session._transform(self._t, "replace", a, k)
        return out


class TrackedGroupedData:
    """Wrapper for ``GroupedData``: the aggregation becomes one ``grouped`` node."""

    def __init__(
        self,
        session: RecordingSession,
        parent: TrackedDataFrame,
        gd: Any,
        group: dict[str, Any],
        issues: list[str],
        pivot: dict[str, Any] | None = None,
    ) -> None:
        self._session = session
        self._parent = parent
        self._gd = gd
        self._group = group
        self._issues = issues
        self._pivot = pivot

    def pivot(self, *args: Any, **kwargs: Any) -> TrackedGroupedData:
        enc, issues, _ = self._session._encode_only(args, kwargs, [self._parent])
        gd = self._gd.pivot(*unwrap(args), **unwrap(kwargs))
        return TrackedGroupedData(
            self._session, self._parent, gd, self._group, self._issues + issues, {"method": "pivot", **enc}
        )

    def __getattr__(self, item: str) -> Any:
        if item.startswith("__"):
            raise AttributeError(item)
        if item in GROUPED_METHODS:
            return lambda *a, **k: self._session._aggregate(self, item, a, k)
        attr = getattr(self._gd, item)
        if callable(attr):
            return self._session._passthrough(self._parent, f"groupBy.{item}", attr)
        return attr


class TrackedWriter:
    """Wrapper for ``DataFrameWriter``: terminal calls are recorded as side-effecting actions."""

    def __init__(self, session: RecordingSession, tracked: TrackedDataFrame, writer: Any) -> None:
        self._session = session
        self._tracked = tracked
        self._writer = writer
        self.config: list[dict[str, Any]] = []
        self.write_format: str | None = None
        self.write_mode: str | None = None

    def __getattr__(self, item: str) -> Any:
        if item.startswith("__"):
            raise AttributeError(item)
        if item in WRITER_CONFIG_METHODS:

            def configure(*args: Any, **kwargs: Any) -> TrackedWriter:
                self._writer = getattr(self._writer, item)(*args, **kwargs)
                self.config.append(
                    {"method": item, "args": _redact_writer_args(item, args), "kwargs": _redact_kwargs(kwargs)}
                )
                if item == "format" and args:
                    self.write_format = str(args[0])
                if item == "mode" and args:
                    self.write_mode = str(args[0])
                return self

            return configure
        if item in WRITER_TERMINALS:
            return lambda *a, **k: self._session._write(self, item, a, k)
        return getattr(self._writer, item)


def _redact_kwargs(kwargs: dict[str, Any]) -> dict[str, Any]:
    return {
        k: (
            REDACTED
            if is_sensitive_key(k)
            else (v if isinstance(v, (str, int, float, bool, type(None))) else repr(v)[:200])
        )
        for k, v in kwargs.items()
    }


def _redact_writer_args(method: str, args: tuple[Any, ...]) -> list[Any]:
    if method == "option" and len(args) == 2 and is_sensitive_key(str(args[0])):
        return [args[0], REDACTED]
    if method == "options":
        return []
    return [a if isinstance(a, (str, int, float, bool, type(None))) else repr(a)[:200] for a in args]
