"""Plugin discovery through Python entry points.

Groups (each entry point loads an object; see the plugin guide for the expected shapes):

``wisen_sparkreplay.storage``     callable(root, *, spark_uri, options) -> StorageBackend
``wisen_sparkreplay.rules``       callable(registry: RuleRegistry) -> None (adds rules)
``wisen_sparkreplay.exporters``   callable(report: dict) -> str   (report formats)
``wisen_sparkreplay.providers``   class implementing the AI provider protocol
``wisen_sparkreplay.validators``  callable(...) -> list[Check]
``wisen_sparkreplay.sources``     callable(source_info) -> dict  (extra source evidence)

A plugin may define ``PLUGIN_API = "1"`` next to the object; other values are rejected.
Installed plugins are trusted local code: they are not sandboxed. Nothing is downloaded or
installed automatically; a plugin that fails to load is reported and skipped.
"""

from __future__ import annotations

import importlib.metadata
import inspect
import logging
from dataclasses import dataclass, field
from typing import Any

from .exceptions import PluginError

log = logging.getLogger("wisen_sparkreplay.plugins")
PLUGIN_API = "1"
GROUPS = ("storage", "rules", "exporters", "providers", "validators", "sources")


@dataclass
class PluginInfo:
    group: str
    name: str
    value: str
    distribution: str | None
    loaded: bool = False
    error: str | None = None
    capabilities: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


_loaded: dict[tuple[str, str], Any] = {}
_errors: dict[tuple[str, str], str] = {}
_rules_applied: set[int] = set()


def _entry_points(group: str) -> list[Any]:
    try:
        return list(importlib.metadata.entry_points(group=f"wisen_sparkreplay.{group}"))
    except Exception:  # noqa: BLE001 - broken metadata must not break the package
        return []


def load(group: str, name: str) -> Any:
    key = (group, name)
    if key in _loaded:
        return _loaded[key]
    for ep in _entry_points(group):
        if ep.name != name:
            continue
        try:
            obj = ep.load()
        except Exception as exc:
            _errors[key] = f"{type(exc).__name__}: {exc}"
            raise PluginError(f"plugin {group}:{name} failed to load: {exc}") from exc
        module = inspect.getmodule(obj)
        api = getattr(obj, "PLUGIN_API", getattr(module, "PLUGIN_API", PLUGIN_API))
        if str(api) != PLUGIN_API:
            _errors[key] = f"plugin API {api} is not supported (expected {PLUGIN_API})"
            raise PluginError(f"plugin {group}:{name}: {_errors[key]}")
        _loaded[key] = obj
        return obj
    raise PluginError(f"no plugin {name!r} in group wisen_sparkreplay.{group}")


def discover() -> list[PluginInfo]:
    out = []
    for group in GROUPS:
        for ep in _entry_points(group):
            dist = getattr(getattr(ep, "dist", None), "name", None)
            info = PluginInfo(group, ep.name, ep.value, dist)
            try:
                obj = load(group, ep.name)
                info.loaded = True
                info.capabilities = list(getattr(obj, "CAPABILITIES", []))
            except PluginError as exc:
                info.error = str(exc)
            out.append(info)
    return out


def load_storage_backend(kind: str, root: str, *, spark_uri: str | None, options: dict[str, Any]) -> Any:
    factory = load("storage", kind)
    return factory(root, spark_uri=spark_uri, options=options)


def load_rule_plugins(registry: Any) -> list[str]:
    """Let rule plugins add rules to ``registry`` (once per registry)."""
    if id(registry) in _rules_applied:
        return []
    _rules_applied.add(id(registry))
    added = []
    for ep in _entry_points("rules"):
        try:
            load("rules", ep.name)(registry)
            added.append(ep.name)
        except Exception as exc:  # noqa: BLE001 - one broken rule pack must not break diagnostics
            log.warning("rule plugin %s failed: %s", ep.name, exc)
            _errors[("rules", ep.name)] = str(exc)
    return added


def exporters() -> dict[str, Any]:
    out = {}
    for ep in _entry_points("exporters"):
        try:
            out[ep.name] = load("exporters", ep.name)
        except PluginError as exc:
            log.warning("%s", exc)
    return out
