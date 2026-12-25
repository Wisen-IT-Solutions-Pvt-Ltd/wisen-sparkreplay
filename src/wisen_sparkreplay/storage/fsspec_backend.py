"""fsspec backend for object stores (S3, GCS, Azure Blob/ADLS, any fsspec filesystem).

Credentials come from the usual provider chains (environment, instance profiles, CLI login)
or from ``storage_options`` given at runtime; they are never written to the repository.
Object stores give atomic single-object PUTs but no atomic directory rename: snapshots are
published by writing their manifest last. Concurrent writers on different machines need
separate repositories or external coordination (the metadata index is a local SQLite file).
"""

from __future__ import annotations

import io
from collections.abc import Iterator
from typing import Any, BinaryIO

from ..exceptions import NotFoundError, OptionalDependencyError, RepositoryError
from ..security.paths import safe_relpath
from .base import FileInfo


class FsspecBackend:
    name = "fsspec"
    atomic_single_object_writes = True
    atomic_directory_rename = False

    def __init__(self, root: str, *, spark_uri: str | None = None, options: dict[str, Any] | None = None) -> None:
        try:
            import fsspec
        except ImportError as exc:
            raise OptionalDependencyError("Object-store snapshot storage", "s3", "fsspec") from exc
        self.root = root.rstrip("/")
        self.fs, self._root_path = fsspec.core.url_to_fs(self.root, **(options or {}))
        self._root_path = str(self._root_path).rstrip("/")
        self.spark_root = (spark_uri or self.root).rstrip("/")
        protocol = self.fs.protocol[0] if isinstance(self.fs.protocol, (list, tuple)) else self.fs.protocol
        self.atomic_directory_rename = protocol in ("file", "local", "hdfs")

    def describe(self) -> str:
        return f"fsspec:{self.root}"

    def _p(self, rel: str) -> str:
        return f"{self._root_path}/{safe_relpath(rel)}"

    def uri_for(self, rel: str) -> str:
        return f"{self.spark_root}/{safe_relpath(rel)}"

    def local_path(self, rel: str) -> str | None:
        return None

    def exists(self, rel: str) -> bool:
        return bool(self.fs.exists(self._p(rel)))

    def read_bytes(self, rel: str, *, max_bytes: int | None = None) -> bytes:
        p = self._p(rel)
        if not self.fs.exists(p):
            raise NotFoundError(f"artifact not found: {rel}")
        if max_bytes is not None and int(self.fs.size(p) or 0) > max_bytes:
            raise RepositoryError(f"artifact {rel} is larger than {max_bytes} bytes")
        return bytes(self.fs.cat_file(p))

    def write_bytes(self, rel: str, data: bytes, *, overwrite: bool = False) -> None:
        p = self._p(rel)
        if not overwrite and self.fs.exists(p):
            raise RepositoryError(f"refusing to overwrite existing artifact {rel}")
        self.fs.pipe_file(p, data)

    def open_read(self, rel: str) -> BinaryIO:
        f = self.fs.open(self._p(rel), "rb")
        return f if hasattr(f, "read") else io.BytesIO(f)  # type: ignore[no-any-return]

    def list_files(self, rel: str) -> list[FileInfo]:
        base = self._p(rel)
        if not self.fs.exists(base):
            return []
        out = []
        for path, info in self.fs.find(base, detail=True).items():
            if info.get("type") == "directory":
                continue
            relpath = str(path)[len(self._root_path) + 1 :]
            mtime = info.get("mtime") or info.get("LastModified") or info.get("last_modified")
            out.append(
                FileInfo(
                    relpath, int(info.get("size") or 0), mtime.timestamp() if hasattr(mtime, "timestamp") else None
                )
            )
        out.sort(key=lambda f: f.path)
        return out

    def iter_dirs(self, rel: str) -> Iterator[str]:
        base = self._p(rel)
        if not self.fs.exists(base):
            return
        for info in self.fs.ls(base, detail=True):
            if info.get("type") == "directory":
                yield str(info["name"])[len(self._root_path) + 1 :].rstrip("/")

    def delete(self, rel: str) -> None:
        p = self._p(rel)
        if self.fs.exists(p):
            self.fs.rm_file(p)

    def delete_tree(self, rel: str) -> int:
        p = self._p(rel)
        if not self.fs.exists(p):
            return 0
        size = sum(f.size for f in self.list_files(rel))
        self.fs.rm(p, recursive=True)
        return size
