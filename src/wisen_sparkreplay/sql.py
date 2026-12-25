"""Spark SQL side-effect classification and query fingerprints.

Classification is lexical: it looks at the leading statement keyword(s) after comments and
CTEs. A query classified ``read_only`` *appears* read-only; SQL text alone cannot prove the
absence of side effects (UDFs with side effects, data sources with write-on-read behavior,
session-changing commands hidden behind views), so replay still runs SQL in an isolated
session and never against production outputs.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from .models import SideEffect
from .security.redaction import redact_sql_literals
from .utils.hashing import sha256_text

_COMMENTS = re.compile(r"--[^\n]*|/\*.*?\*/", re.S)
_WORD = re.compile(r"[A-Za-z_]+")
_STRING = re.compile(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"")

READ_ONLY = {"SELECT", "WITH", "VALUES", "TABLE", "FROM", "EXPLAIN", "DESCRIBE", "DESC", "SHOW"}
SESSION = {"SET", "RESET", "USE", "CACHE", "UNCACHE", "CLEAR", "ADD", "LIST", "REFRESH"}
CATALOG = {
    "CREATE",
    "DROP",
    "ALTER",
    "TRUNCATE",
    "MSCK",
    "ANALYZE",
    "COMMENT",
    "GRANT",
    "REVOKE",
    "REPAIR",
    "RESTORE",
    "VACUUM",
    "OPTIMIZE",
}
DML = {"INSERT", "UPDATE", "DELETE", "MERGE", "LOAD", "COPY", "REPLACE", "OVERWRITE"}
_TABLE_REF = re.compile(
    r"(?is)\b(?:FROM|JOIN)\s+((?:`[^`]+`|[A-Za-z_][\w$]*)(?:\s*\.\s*(?:`[^`]+`|[A-Za-z_][\w$]*)){0,2})"
)
_CTE_NAME = re.compile(r"(?is)(?:\bWITH\b|,)\s*(`[^`]+`|[A-Za-z_]\w*)\s+AS\s*\(")


@dataclass
class SqlClassification:
    side_effect: SideEffect
    statement: str
    category: str  # read_only | session | catalog_write | data_write | unknown
    referenced_tables: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    @property
    def read_only(self) -> bool:
        return self.category == "read_only"


def strip_comments(sql: str) -> str:
    return _COMMENTS.sub(" ", sql)


def classify_sql(sql: str) -> SqlClassification:
    text = strip_comments(sql).strip().lstrip("(").strip()
    words = [w.upper() for w in _WORD.findall(_STRING.sub("''", text))[:200]]
    first = words[0] if words else ""
    tables = referenced_tables(sql)
    if not first:
        return SqlClassification(SideEffect.UNKNOWN, "", "unknown", tables, ["empty statement"])
    if first == "WITH":
        # a CTE can wrap INSERT (WITH ... INSERT INTO ...)
        if any(w in DML for w in words):
            return SqlClassification(
                SideEffect.CATALOG_WRITE, "WITH ... " + next(w for w in words if w in DML), "data_write", tables
            )
        return SqlClassification(SideEffect.NONE, "WITH", "read_only", tables)
    if first in READ_ONLY:
        return SqlClassification(SideEffect.NONE, first, "read_only", tables)
    if first in SESSION:
        return SqlClassification(SideEffect.UNKNOWN, first, "session", tables, ["changes session state"])
    if first in CATALOG:
        return SqlClassification(SideEffect.CATALOG_WRITE, first, "catalog_write", tables)
    if first in DML:
        return SqlClassification(SideEffect.CATALOG_WRITE, first, "data_write", tables)
    return SqlClassification(SideEffect.UNKNOWN, first, "unknown", tables, [f"unrecognized statement {first}"])


def referenced_tables(sql: str) -> list[str]:
    """Best-effort table names after FROM/JOIN (excluding CTE names). Heuristic, not a parser."""
    text = _STRING.sub("''", strip_comments(sql))
    ctes = {m.group(1).strip("`").lower() for m in _CTE_NAME.finditer(text)}
    out: list[str] = []
    for m in _TABLE_REF.finditer(text):
        name = re.sub(r"\s+", "", m.group(1)).replace("`", "")
        low = name.lower()
        if low in ctes or low in ("select", "values", "lateral", "unnest") or name.startswith("("):
            continue
        if name not in out:
            out.append(name)
    return out


def normalize_sql(sql: str) -> str:
    return " ".join(strip_comments(sql).split()).strip().rstrip(";")


def sql_fingerprint(sql: str, *, literals: bool = True) -> str:
    """Fingerprint of the normalized text; ``literals=False`` ignores literal values."""
    text = normalize_sql(sql)
    if not literals:
        text = redact_sql_literals(text)
    return sha256_text(text.lower() if not literals else text)[:24]
