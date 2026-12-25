"""External data source tracking and reproducibility classification.

A source is only as reproducible as the evidence recorded for it:

* ``immutable_captured_snapshot``: the rows were captured into the repository;
* ``verified_immutable_version``: a table version (Delta version, Iceberg snapshot id,
  bounded Kafka offsets) was pinned. Still subject to the external system's retention
  (VACUUM, snapshot expiry, topic retention);
* ``mutable_source``: files or tables that can change; recorded file sizes and modification
  times let a later replay *detect* some changes, but unchanged metadata is not proof of
  unchanged content;
* ``partially_reproducible_source``, ``unavailable_source``, ``unknown_source_state``.

Credentials in reader options are never stored: they are removed and listed in
``redacted_options`` so a re-read can ask for them again.
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from .models import SourceInfo, SourceReproducibility
from .security.redaction import is_sensitive_key, redact_text

MUTABLE_FORMATS = {"jdbc", "hive", "table", "rest", "mongodb", "cassandra", "elasticsearch"}
FILE_FORMATS = {"parquet", "orc", "csv", "json", "text", "avro", "binaryFile", "xml"}


def _local_path(uri: str) -> Path | None:
    if uri.startswith("file:"):
        parsed = urlparse(uri)
        path = unquote(parsed.path)
        if os.name == "nt" and re.match(r"^/[A-Za-z]:", path):
            path = path[1:]
        return Path(path)
    if "://" not in uri:
        return Path(uri)
    return None


def stat_files(uris: list[str], *, limit: int) -> tuple[list[dict[str, Any]], bool]:
    """Size and modification time of local files (remote files are listed without stats)."""
    out = []
    for uri in uris[:limit]:
        entry: dict[str, Any] = {"uri": redact_text(uri)}
        p = _local_path(uri)
        if p is not None:
            try:
                st = p.stat()
                entry["size"] = st.st_size
                entry["mtime"] = st.st_mtime
            except OSError:
                entry["missing"] = True
        out.append(entry)
    return out, len(uris) > limit


def split_options(options: dict[str, Any] | None) -> tuple[dict[str, Any], list[str]]:
    safe: dict[str, Any] = {}
    removed: list[str] = []
    for k, v in (options or {}).items():
        if is_sensitive_key(k):
            removed.append(k)
            continue
        if isinstance(v, str):
            cleaned = redact_text(v)
            if cleaned != v:
                removed.append(k)
                continue
        safe[k] = v
    return safe, removed


def latest_delta_version(path: str, *, lister: Callable[[str], list[str]] | None = None) -> int | None:
    """Latest committed Delta version, read from the ``_delta_log`` listing (no Delta library needed)."""
    names: list[str]
    if lister is not None:
        names = lister(path)
    else:
        local = _local_path(path)
        if local is None:
            try:
                import fsspec

                fs, root = fsspec.core.url_to_fs(path)
                names = [Path(p).name for p in fs.ls(f"{root}/_delta_log", detail=False)]
            except Exception:  # noqa: BLE001 - optional evidence
                return None
        else:
            log = local / "_delta_log"
            if not log.is_dir():
                return None
            names = [p.name for p in log.iterdir()]
    versions = [int(n[:20]) for n in names if re.fullmatch(r"\d{20}\.json", n)]
    return max(versions) if versions else None


def delta_version_available(path: str, version: int) -> bool | None:
    local = _local_path(path)
    if local is None:
        return None
    return (local / "_delta_log" / f"{version:020d}.json").exists()


def describe_dataframe(
    df: Any, *, capture_files: bool, max_files: int
) -> tuple[list[dict[str, Any]], bool, str | None]:
    """File evidence for an arbitrary DataFrame via the public ``inputFiles()`` (no Spark job)."""
    if not capture_files:
        return [], False, None
    try:
        files = list(df.inputFiles())
    except Exception:  # noqa: BLE001 - in-memory or non-file relations
        return [], False, None
    if not files:
        return [], False, None
    stats, truncated = stat_files(files, limit=max_files)
    common = os.path.commonprefix(files) if len(files) > 1 else files[0]
    return stats, truncated, redact_text(common)


def classify_reader(fmt: str | None, options: dict[str, Any], version: dict[str, Any] | None) -> SourceReproducibility:
    f = (fmt or "").lower()
    if version:
        if f == "kafka":
            return SourceReproducibility.PARTIAL  # offsets pinned, but retention may delete them
        return SourceReproducibility.VERIFIED_VERSION
    if f == "kafka":
        return SourceReproducibility.UNKNOWN
    if f in MUTABLE_FORMATS or f in FILE_FORMATS or f == "delta":
        return SourceReproducibility.MUTABLE
    return SourceReproducibility.UNKNOWN


def verify_files_unchanged(source: SourceInfo) -> tuple[str, list[str]]:
    """Compare recorded file sizes/mtimes with the current state.

    Returns ``unchanged``, ``changed``, ``missing`` or ``unverifiable`` plus details. A file
    whose size and mtime are unchanged may still have different content.
    """
    if not source.files:
        return "unverifiable", ["no file evidence was recorded"]
    details: list[str] = []
    status = "unchanged"
    checked = 0
    for f in source.files:
        if "size" not in f:
            continue
        p = _local_path(f["uri"])
        if p is None:
            continue
        checked += 1
        try:
            st = p.stat()
        except OSError:
            details.append(f"missing: {f['uri']}")
            status = "missing"
            continue
        if st.st_size != f.get("size") or abs(st.st_mtime - float(f.get("mtime") or 0)) > 1e-3:
            details.append(f"changed: {f['uri']}")
            if status == "unchanged":
                status = "changed"
    if checked == 0:
        return "unverifiable", ["recorded files are remote; their metadata was not checked"]
    path = (source.reader or {}).get("path")
    base = _local_path(str(path)) if path else None
    if base is not None and base.is_dir() and not source.files_truncated:
        recorded = {str(p) for p in (_local_path(f["uri"]) for f in source.files) if p is not None}
        current = {str(p) for p in base.rglob("*") if p.is_file() and not p.name.startswith((".", "_"))}
        added = sorted(current - recorded)
        if added:
            details.extend(f"new file: {a}" for a in added[:20])
            if status == "unchanged":
                status = "changed"
    if source.files_truncated:
        details.append("only the first recorded files were checked (listing was truncated at recording time)")
    return status, details
