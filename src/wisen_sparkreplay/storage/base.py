"""Storage backend interface.

Consistency model used by the package (and therefore required from every backend):

* single-object writes must be atomic: a reader sees the old object, the new object or no
  object, never a partial one (local: temp file + ``os.replace``; object stores: one PUT);
* directory renames are *not* assumed: snapshots are published by writing their manifest
  object last (see :mod:`wisen_sparkreplay.snapshots.engine`), so a snapshot is complete only
  when its manifest exists and its metadata row says so;
* listings may be eventually consistent on some stores; integrity verification re-lists and
  compares against the manifest.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import BinaryIO, Protocol, runtime_checkable


@dataclass(frozen=True)
class FileInfo:
    path: str  # relative to the backend root, POSIX separators
    size: int
    mtime: float | None = None


@runtime_checkable
class StorageBackend(Protocol):
    name: str
    atomic_single_object_writes: bool
    atomic_directory_rename: bool

    def describe(self) -> str: ...

    def uri_for(self, rel: str) -> str:
        """URI that Spark can read and write for a repository-relative path."""
        ...

    def exists(self, rel: str) -> bool: ...

    def read_bytes(self, rel: str, *, max_bytes: int | None = None) -> bytes: ...

    def write_bytes(self, rel: str, data: bytes, *, overwrite: bool = False) -> None: ...

    def open_read(self, rel: str) -> BinaryIO: ...

    def list_files(self, rel: str) -> list[FileInfo]:
        """Every file below ``rel`` (recursive), paths relative to the backend root."""
        ...

    def iter_dirs(self, rel: str) -> Iterator[str]:
        """Immediate child directories of ``rel``."""
        ...

    def delete(self, rel: str) -> None: ...

    def delete_tree(self, rel: str) -> int:
        """Delete everything below ``rel``; returns bytes removed (best known)."""
        ...

    def local_path(self, rel: str) -> str | None:
        """A local filesystem path for ``rel`` when the backend is local, else None."""
        ...
