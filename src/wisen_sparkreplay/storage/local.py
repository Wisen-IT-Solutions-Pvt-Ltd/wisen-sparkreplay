"""Local filesystem backend (also used for HDFS/NFS mounts that behave like POSIX)."""

from __future__ import annotations

import os
import shutil
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import BinaryIO

from ..exceptions import NotFoundError, RepositoryError
from ..security.paths import resolve_inside, safe_relpath
from .base import FileInfo


class LocalBackend:
    name = "local"
    atomic_single_object_writes = True
    atomic_directory_rename = True

    def __init__(self, root: str | os.PathLike[str]) -> None:
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def describe(self) -> str:
        return f"local:{self.root}"

    def _p(self, rel: str) -> Path:
        return resolve_inside(self.root, rel)

    def uri_for(self, rel: str) -> str:
        # Not Path.as_uri(): Hadoop parses the string as a path and escapes it itself, so a
        # percent-encoded URI (spaces as %20) would be written to a literally named directory.
        posix = self._p(rel).as_posix()
        return "file:///" + posix.lstrip("/") if not posix.startswith("/") else "file://" + posix

    def local_path(self, rel: str) -> str | None:
        return str(self._p(rel))

    def exists(self, rel: str) -> bool:
        return self._p(rel).exists()

    def read_bytes(self, rel: str, *, max_bytes: int | None = None) -> bytes:
        p = self._p(rel)
        if not p.is_file():
            raise NotFoundError(f"artifact not found: {rel}")
        if max_bytes is not None and p.stat().st_size > max_bytes:
            raise RepositoryError(f"artifact {rel} is larger than {max_bytes} bytes")
        return p.read_bytes()

    def write_bytes(self, rel: str, data: bytes, *, overwrite: bool = False) -> None:
        p = self._p(rel)
        if p.exists() and not overwrite:
            raise RepositoryError(f"refusing to overwrite existing artifact {rel}")
        p.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=p.parent)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, p)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    def open_read(self, rel: str) -> BinaryIO:
        return open(self._p(rel), "rb")

    def list_files(self, rel: str) -> list[FileInfo]:
        base = self._p(rel)
        if not base.exists():
            return []
        out: list[FileInfo] = []
        for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
            dirnames[:] = [d for d in dirnames if not (Path(dirpath) / d).is_symlink()]
            for fn in filenames:
                fp = Path(dirpath) / fn
                if fp.is_symlink():
                    continue
                st = fp.stat()
                out.append(FileInfo(fp.relative_to(self.root).as_posix(), st.st_size, st.st_mtime))
        out.sort(key=lambda f: f.path)
        return out

    def iter_dirs(self, rel: str) -> Iterator[str]:
        base = self._p(rel)
        if not base.is_dir():
            return
        for child in sorted(base.iterdir()):
            if child.is_dir() and not child.is_symlink():
                yield child.relative_to(self.root).as_posix()

    def delete(self, rel: str) -> None:
        p = self._p(rel)
        if p.is_file():
            p.unlink()

    def delete_tree(self, rel: str) -> int:
        p = self._p(safe_relpath(rel))
        if not p.exists():
            return 0
        if p == self.root:
            raise RepositoryError("refusing to delete the repository root")
        size = sum(f.size for f in self.list_files(rel))
        if p.is_dir():
            shutil.rmtree(p)
        else:
            p.unlink()
        return size
