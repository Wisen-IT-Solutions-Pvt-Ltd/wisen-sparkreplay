"""Content hashing. SHA-256 is used everywhere a hash identifies or protects content."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from pathlib import Path
from typing import BinaryIO

CHUNK = 1024 * 1024


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_text(text: str) -> str:
    return sha256_bytes(text.encode("utf-8"))


def sha256_stream(stream: BinaryIO) -> tuple[str, int]:
    """Hash a binary stream in chunks; returns (hex digest, number of bytes)."""
    h = hashlib.sha256()
    size = 0
    while True:
        chunk = stream.read(CHUNK)
        if not chunk:
            break
        h.update(chunk)
        size += len(chunk)
    return h.hexdigest(), size


def sha256_file(path: str | Path) -> tuple[str, int]:
    with open(path, "rb") as f:
        return sha256_stream(f)


def combine_hashes(hashes: Iterable[str]) -> str:
    """Order-independent combination of content hashes (sorted, then hashed)."""
    return sha256_text("\n".join(sorted(hashes)))


def short(h: str, n: int = 12) -> str:
    return h[:n]
