"""Path safety: keep every repository-relative path inside its root."""

from __future__ import annotations

import os
import posixpath
from pathlib import Path, PurePosixPath

from ..exceptions import UnsafeArchiveError


def safe_relpath(rel: str) -> str:
    """Normalize a repository-relative POSIX path and reject traversal, absolute and drive paths."""
    if not rel or "\x00" in rel:
        raise UnsafeArchiveError(f"invalid relative path {rel!r}")
    rel = rel.replace("\\", "/")
    if rel.startswith("/") or (len(rel) > 1 and rel[1] == ":"):
        raise UnsafeArchiveError(f"absolute path not allowed: {rel!r}")
    norm = posixpath.normpath(rel)
    parts = PurePosixPath(norm).parts
    if norm in (".", "") or ".." in parts:
        raise UnsafeArchiveError(f"path escapes its root: {rel!r}")
    return norm


def resolve_inside(root: Path, rel: str, *, allow_symlinks: bool = False) -> Path:
    """Join ``rel`` onto ``root`` and verify the result (and every existing parent) stays inside."""
    target = root.joinpath(*safe_relpath(rel).split("/"))
    root_resolved = root.resolve()
    if not allow_symlinks:
        current = target
        while True:
            if current.is_symlink():
                raise UnsafeArchiveError(f"symbolic link inside the repository is not followed: {current}")
            if current == root or current.parent == current:
                break
            current = current.parent
    resolved = target.resolve()
    try:
        resolved.relative_to(root_resolved)
    except ValueError as exc:
        raise UnsafeArchiveError(f"path {rel!r} resolves outside {root}") from exc
    return target


def is_within(path: str | os.PathLike[str], root: str | os.PathLike[str]) -> bool:
    try:
        Path(path).resolve().relative_to(Path(root).resolve())
    except ValueError:
        return False
    return True
