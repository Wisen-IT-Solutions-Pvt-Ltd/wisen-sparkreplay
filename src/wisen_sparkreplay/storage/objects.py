"""Content-addressed, write-once object store for manifests and other metadata artifacts.

An object's id is the SHA-256 of its canonical uncompressed bytes. Objects are stored under
``objects/<aa>/<rest>`` (zstd-compressed when the ``zstandard`` package is available) and are
never modified: writing an id that already exists only verifies the existing content.
Reading always re-hashes, so silent corruption is reported as :class:`IntegrityError`.
This is integrity verification, not authenticity: anyone with write access to the
repository can write a different object under a new id.
"""

from __future__ import annotations

from typing import Any

from ..exceptions import IntegrityError, NotFoundError
from ..utils.hashing import sha256_bytes
from ..utils.jsonutil import canonical_bytes, safe_loads
from .base import StorageBackend

try:  # optional at runtime (always installed on CPython < 3.14)
    import zstandard as _zstd
except ImportError:  # pragma: no cover
    _zstd = None  # type: ignore[assignment]

ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"
MAX_OBJECT_BYTES = 512 * 1024 * 1024


class ObjectStore:
    def __init__(self, backend: StorageBackend, prefix: str = "objects") -> None:
        self.backend = backend
        self.prefix = prefix

    def _rel(self, oid: str) -> str:
        if len(oid) != 64 or any(c not in "0123456789abcdef" for c in oid):
            raise NotFoundError(f"invalid object id {oid!r}")
        return f"{self.prefix}/{oid[:2]}/{oid[2:]}"

    def put_bytes(self, data: bytes) -> str:
        oid = sha256_bytes(data)
        rel = self._rel(oid)
        if self.backend.exists(rel):
            self.get_bytes(oid)  # verifies the stored copy
            return oid
        payload = _zstd.ZstdCompressor(level=6).compress(data) if _zstd is not None and len(data) > 512 else data
        self.backend.write_bytes(rel, payload, overwrite=False)
        return oid

    def put_json(self, value: Any) -> str:
        return self.put_bytes(canonical_bytes(value))

    def exists(self, oid: str) -> bool:
        return self.backend.exists(self._rel(oid))

    def get_bytes(self, oid: str) -> bytes:
        raw = self.backend.read_bytes(self._rel(oid), max_bytes=MAX_OBJECT_BYTES)
        if raw[:4] == ZSTD_MAGIC:
            if _zstd is None:  # pragma: no cover
                raise IntegrityError("object is zstd-compressed but the zstandard package is not installed")
            try:
                raw = _zstd.ZstdDecompressor().decompress(raw, max_output_size=MAX_OBJECT_BYTES)
            except _zstd.ZstdError as exc:
                raise IntegrityError(f"object {oid[:12]} is corrupt: {exc}") from exc
        actual = sha256_bytes(raw)
        if actual != oid:
            raise IntegrityError(f"object {oid[:12]} is corrupt: content hashes to {actual[:12]}")
        return raw

    def get_json(self, oid: str) -> Any:
        return safe_loads(self.get_bytes(oid))

    def verify(self, oid: str) -> bool:
        try:
            self.get_bytes(oid)
        except (IntegrityError, NotFoundError):
            return False
        return True

    def delete(self, oid: str) -> None:
        self.backend.delete(self._rel(oid))
