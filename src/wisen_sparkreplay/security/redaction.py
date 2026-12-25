"""Credential and sensitive-value redaction.

Redaction runs before anything is persisted: Spark configuration, reader options, environment
variables, exception messages, SQL text shown in reports and anything sent to an AI provider.
It is pattern based. It reduces the chance of persisting a secret; it cannot prove that no
secret remains, so repositories should still be treated as confidential.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any

REDACTED = "***REDACTED***"

SENSITIVE_KEY = re.compile(
    r"(pass(word|wd)?|secret|token|credential|private[._-]?key|api[._-]?key|access[._-]?key|"
    r"secret[._-]?key|session[._-]?key|auth|sas|signature|connection[._-]?string|"
    r"fs\.azure\.account\.key|fs\.s3a\.(access|secret|session)|keytab|jaas|truststore\.password|"
    r"keystore\.password|bearer|cookie|oauth)",
    re.IGNORECASE,
)

_TEXT_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    # user:password@host in URLs
    (re.compile(r"(?i)\b([a-z][a-z0-9+.\-]*://)([^/\s:@]+):([^/\s@]+)@"), r"\1\2:" + REDACTED + "@"),
    # key=value and key: value pairs whose key looks sensitive
    (
        re.compile(
            r"(?i)\b((?:[\w.\-]*?)(?:password|passwd|secret|token|api[_-]?key|access[_-]?key|"
            r"account\.key|sig|sas)[\w.\-]*)(\s*[=:]\s*)(\"[^\"]*\"|'[^']*'|[^\s,;&\"')]+)"
        ),
        r"\1\2" + REDACTED,
    ),
    # Authorization headers
    (re.compile(r"(?i)\b(authorization\s*[:=]\s*)(bearer|basic)\s+[A-Za-z0-9._~+/=\-]+"), r"\1\2 " + REDACTED),
    # AWS access key ids and well-known token shapes
    (re.compile(r"\b(AKIA|ASIA)[A-Z0-9]{16}\b"), REDACTED),
    (re.compile(r"\bgh[pousr]_[A-Za-z0-9]{30,}\b"), REDACTED),
    (re.compile(r"\bsk-[A-Za-z0-9_\-]{20,}\b"), REDACTED),
    (re.compile(r"\bxox[baprs]-[A-Za-z0-9\-]{10,}\b"), REDACTED),
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.S), REDACTED),
]

_EMAIL = re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b")

# Environment variables recorded by default. Anything else needs an explicit allowlist entry.
DEFAULT_ENV_ALLOWLIST = (
    "JAVA_HOME",
    "SPARK_HOME",
    "HADOOP_HOME",
    "HADOOP_CONF_DIR",
    "YARN_CONF_DIR",
    "PYSPARK_PYTHON",
    "PYSPARK_DRIVER_PYTHON",
    "SPARK_CONF_DIR",
    "SPARK_VERSION",
    "TZ",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "PYTHONHASHSEED",
    "DATABRICKS_RUNTIME_VERSION",
    "EMR_RELEASE_LABEL",
    "DATAPROC_IMAGE_VERSION",
    "KUBERNETES_SERVICE_HOST",
    "CONTAINER_IMAGE",
    "IMAGE_TAG",
    "CI",
    "GITHUB_SHA",
    "GITHUB_REF",
    "CI_COMMIT_SHA",
    "BUILD_SOURCEVERSION",
    "GIT_COMMIT",
)


def is_sensitive_key(key: str) -> bool:
    return bool(SENSITIVE_KEY.search(key))


def redact_text(text: str, *, emails: bool = False) -> str:
    out = text
    for pattern, repl in _TEXT_PATTERNS:
        out = pattern.sub(repl, out)
    if emails:
        out = _EMAIL.sub("<email>", out)
    return out


def redact_mapping(
    values: Mapping[str, Any], *, extra_sensitive: Iterable[str] = ()
) -> tuple[dict[str, Any], list[str]]:
    """Redact values whose keys look sensitive; returns (redacted copy, redacted keys)."""
    extra = {k.lower() for k in extra_sensitive}
    out: dict[str, Any] = {}
    redacted: list[str] = []
    for k, v in values.items():
        if is_sensitive_key(k) or k.lower() in extra:
            out[k] = REDACTED
            redacted.append(k)
        elif isinstance(v, str):
            cleaned = redact_text(v)
            if cleaned != v:
                redacted.append(k)
            out[k] = cleaned
        else:
            out[k] = v
    return out, redacted


def redact_value(value: Any) -> Any:
    """Recursively redact strings and sensitive keys inside JSON-like structures."""
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, Mapping):
        return {
            k: (REDACTED if isinstance(k, str) and is_sensitive_key(k) else redact_value(v)) for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_value(v) for v in value]
    return value


_SQL_STRING = re.compile(r"'(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.)*\"")
_SQL_NUMBER = re.compile(r"(?<![\w.#$])-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?[LDSYBF]?(?![\w.])")


def redact_sql_literals(sql: str) -> str:
    """Replace string and numeric literals in SQL text with placeholders (for display and AI only)."""
    out = _SQL_STRING.sub("'?'", sql)
    return _SQL_NUMBER.sub("?", out)


def mask_value(value: Any) -> str:
    """Display mask for a sensitive cell value (never reversible)."""
    if value is None:
        return "NULL"
    return "****"
