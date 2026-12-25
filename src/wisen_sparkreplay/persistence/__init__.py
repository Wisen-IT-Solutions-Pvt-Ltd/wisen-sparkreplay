"""Metadata persistence (SQLite index)."""

from .db import SCHEMA_VERSION, Database
from .store import MetadataStore

__all__ = ["SCHEMA_VERSION", "Database", "MetadataStore"]
