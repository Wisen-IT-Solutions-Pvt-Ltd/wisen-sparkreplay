"""Trusted callable registry: pipeline functions, UDFs and breakpoint predicates.

Code trust policy:

* recordings store *references* to registered callables (name, version, module, qualified
  name, source fingerprint), never code or pickles;
* at replay time the callable must be registered again in the replaying process, by
  importing the user's own code. A missing name or version makes the step non-replayable;
* if the registered function's source fingerprint differs from the recorded one, strict
  replay refuses and compatible replay reports a deviation;
* nothing is ever deserialized from pickle/cloudpickle and no code from a manifest is run.
"""

from __future__ import annotations

import inspect
import textwrap
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from packaging.version import InvalidVersion, Version

from .exceptions import NotFoundError, ReplayError
from .ids import validate_name
from .models import SideEffect
from .utils.hashing import sha256_text


def source_fingerprint(func: Callable[..., Any]) -> str | None:
    """SHA-256 of the function's normalized source text, or None if the source is unavailable."""
    target = inspect.unwrap(func)
    try:
        src = inspect.getsource(target)
    except (OSError, TypeError):
        return None
    lines = [line.rstrip() for line in textwrap.dedent(src).strip().splitlines()]
    # drop decorator lines so re-registering through a different decorator keeps the fingerprint
    while lines and lines[0].lstrip().startswith("@"):
        lines.pop(0)
    return sha256_text("\n".join(lines))


@dataclass
class RegisteredFunction:
    name: str
    version: str
    func: Callable[..., Any]
    kind: str = "function"  # function | udf | pandas_udf | predicate
    module: str | None = None
    qualname: str | None = None
    fingerprint: str | None = None
    deterministic: bool | None = None
    side_effects: SideEffect = SideEffect.NONE
    description: str = ""
    return_type: str | None = None
    spark_udf: Any = None
    dependencies: dict[str, str] = field(default_factory=dict)

    def describe(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "version": self.version,
            "kind": self.kind,
            "module": self.module,
            "qualname": self.qualname,
            "fingerprint": self.fingerprint,
            "deterministic": self.deterministic,
            "side_effects": self.side_effects.value,
            "description": self.description,
            "return_type": self.return_type,
            "dependencies": self.dependencies,
        }


def _version_key(v: str) -> tuple[int, Any]:
    try:
        return (1, Version(v))
    except InvalidVersion:
        return (0, v)


class FunctionRegistry:
    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], RegisteredFunction] = {}
        self._by_id: dict[int, RegisteredFunction] = {}

    # ------------------------------------------------------------------ registration
    def register(
        self,
        func: Callable[..., Any],
        *,
        name: str | None = None,
        version: str = "1.0.0",
        kind: str = "function",
        deterministic: bool | None = None,
        side_effects: SideEffect | str = SideEffect.NONE,
        description: str = "",
        return_type: str | None = None,
        spark_udf: Any = None,
        dependencies: dict[str, str] | None = None,
    ) -> RegisteredFunction:
        if not callable(func):
            raise TypeError("only callables can be registered")
        fname = validate_name(name or getattr(func, "__name__", ""), "function name")
        target = inspect.unwrap(func)
        entry = RegisteredFunction(
            name=fname,
            version=str(version),
            func=func,
            kind=kind,
            module=getattr(target, "__module__", None),
            qualname=getattr(target, "__qualname__", None),
            fingerprint=source_fingerprint(func),
            deterministic=deterministic,
            side_effects=SideEffect(side_effects),
            description=description,
            return_type=return_type,
            spark_udf=spark_udf,
            dependencies=dict(dependencies or {}),
        )
        key = (fname, entry.version)
        existing = self._entries.get(key)
        if existing is not None and existing.fingerprint != entry.fingerprint and existing.func is not func:
            raise ReplayError(
                f"function {fname} version {entry.version} is already registered with different source code; "
                "bump the version when the code changes"
            )
        self._entries[key] = entry
        self._by_id[id(func)] = entry
        if spark_udf is not None:
            self._by_id[id(spark_udf)] = entry
        return entry

    def decorator(
        self, name: str | None = None, version: str = "1.0.0", **kw: Any
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        def wrap(func: Callable[..., Any]) -> Callable[..., Any]:
            self.register(func, name=name, version=version, **kw)
            return func

        return wrap

    def register_udf(
        self,
        func: Callable[..., Any],
        *,
        name: str,
        return_type: Any = "string",
        version: str = "1.0.0",
        kind: str = "python",
        deterministic: bool = True,
        description: str = "",
    ) -> Any:
        """Create a Spark UDF from ``func`` and register it for recording, SQL use and replay."""
        from pyspark.sql import functions as F

        if kind == "pandas":
            udf = F.pandas_udf(func, returnType=return_type)  # type: ignore[call-overload]
            entry_kind = "pandas_udf"
        else:
            udf = F.udf(func, returnType=return_type)
            entry_kind = "udf"
        if not deterministic:
            udf = udf.asNondeterministic()
        rt = (
            return_type
            if isinstance(return_type, str)
            else getattr(return_type, "simpleString", lambda: str(return_type))()
        )
        self.register(
            func,
            name=name,
            version=version,
            kind=entry_kind,
            deterministic=deterministic,
            description=description,
            return_type=rt,
            spark_udf=udf,
        )
        return udf

    def install(self, spark: Any) -> list[str]:
        """Register every UDF of this registry in ``spark`` (needed before SQL replay)."""
        installed = []
        for entry in self._entries.values():
            if entry.spark_udf is not None:
                spark.udf.register(entry.name, entry.spark_udf)
                installed.append(entry.name)
        return installed

    # ------------------------------------------------------------------ lookup
    def lookup_callable(self, func: Any) -> RegisteredFunction | None:
        entry = self._by_id.get(id(func))
        if entry is None:
            unwrapped = inspect.unwrap(func) if callable(func) else func
            entry = self._by_id.get(id(unwrapped))
        return entry

    def get(self, name: str, version: str | None = None) -> RegisteredFunction:
        if version is not None:
            entry = self._entries.get((name, version))
            if entry is None:
                raise NotFoundError(f"function {name} version {version} is not registered")
            return entry
        versions = [e for (n, _), e in self._entries.items() if n == name]
        if not versions:
            raise NotFoundError(f"function {name} is not registered")
        return max(versions, key=lambda e: _version_key(e.version))

    def require(self, name: str, version: str) -> RegisteredFunction:
        return self.get(name, version)

    def check(self, name: str, version: str, fingerprint: str | None) -> tuple[str, RegisteredFunction | None]:
        """Compatibility of a recorded reference with this registry.

        Returns one of ``available``, ``missing``, ``version_missing``, ``fingerprint_changed``,
        ``fingerprint_unknown``.
        """
        if not any(n == name for n, _ in self._entries):
            return "missing", None
        entry = self._entries.get((name, version))
        if entry is None:
            return "version_missing", None
        if fingerprint and entry.fingerprint and fingerprint != entry.fingerprint:
            return "fingerprint_changed", entry
        if not fingerprint or not entry.fingerprint:
            return "fingerprint_unknown", entry
        return "available", entry

    def names(self) -> set[str]:
        return {n for n, _ in self._entries}

    def udf_names(self) -> set[str]:
        return {e.name for e in self._entries.values() if e.spark_udf is not None}

    def entries(self) -> list[RegisteredFunction]:
        return sorted(self._entries.values(), key=lambda e: (e.name, _version_key(e.version)))

    def __len__(self) -> int:
        return len(self._entries)
