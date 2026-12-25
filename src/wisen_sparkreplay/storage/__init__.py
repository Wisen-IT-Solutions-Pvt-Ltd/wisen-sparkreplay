"""Snapshot and artifact storage backends."""

from typing import Any

from .base import FileInfo, StorageBackend
from .local import LocalBackend

__all__ = ["FileInfo", "LocalBackend", "StorageBackend", "create_backend"]


def create_backend(
    kind: str, root: str, *, spark_uri: str | None = None, options: dict[str, Any] | None = None
) -> StorageBackend:
    if kind == "local":
        return LocalBackend(root)
    if kind == "fsspec":
        from .fsspec_backend import FsspecBackend

        return FsspecBackend(root, spark_uri=spark_uri, options=options or {})
    from ..plugins import load_storage_backend

    backend: StorageBackend = load_storage_backend(kind, root, spark_uri=spark_uri, options=options or {})
    return backend
