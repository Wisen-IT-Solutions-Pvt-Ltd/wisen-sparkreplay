"""Canonical JSON (stable hashes) and bounded, safe JSON parsing."""

from __future__ import annotations

import json
import math
from datetime import date, datetime
from enum import Enum
from pathlib import Path
from typing import Any

from ..exceptions import RepositoryError

MAX_JSON_BYTES = 256 * 1024 * 1024  # a manifest larger than this is refused
MAX_DEPTH = 200


def _default(obj: Any) -> Any:
    if hasattr(obj, "model_dump"):
        return obj.model_dump(mode="json")
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, Path):
        return str(obj)
    if isinstance(obj, (set, frozenset)):
        return sorted(obj, key=str)
    if isinstance(obj, bytes):
        return obj.hex()
    raise TypeError(f"not JSON serializable: {type(obj).__name__}")


def _clean_floats(value: Any) -> Any:
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return value
    if isinstance(value, dict):
        return {k: _clean_floats(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_clean_floats(v) for v in value]
    return value


def canonical_dumps(value: Any) -> str:
    """Deterministic JSON: sorted keys, no whitespace, NaN/Infinity encoded as strings."""
    prepared = json.loads(json.dumps(value, default=_default))
    return json.dumps(
        _clean_floats(prepared), sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def canonical_bytes(value: Any) -> bytes:
    return canonical_dumps(value).encode("utf-8")


def dumps(value: Any, *, indent: int | None = 2) -> str:
    return json.dumps(_clean_floats(json.loads(json.dumps(value, default=_default))), indent=indent, ensure_ascii=False)


def _check_depth(value: Any, depth: int = 0) -> None:
    if depth > MAX_DEPTH:
        raise RepositoryError(f"JSON nesting deeper than {MAX_DEPTH} levels")
    if isinstance(value, dict):
        for v in value.values():
            _check_depth(v, depth + 1)
    elif isinstance(value, list):
        for v in value:
            _check_depth(v, depth + 1)


def safe_loads(data: bytes | str, *, max_bytes: int = MAX_JSON_BYTES) -> Any:
    """Parse untrusted JSON with a size and depth limit (no object hooks, no custom types)."""
    raw = data.encode("utf-8") if isinstance(data, str) else data
    if len(raw) > max_bytes:
        raise RepositoryError(f"JSON document of {len(raw)} bytes exceeds the {max_bytes}-byte limit")
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise RepositoryError(f"invalid JSON: {exc}") from exc
    _check_depth(value)
    return value
