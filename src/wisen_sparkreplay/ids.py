"""Identifier generation and validation.

Generated identifiers embed a UTC timestamp (sortable) and random bits (unique across
processes). User-supplied identifiers must match :data:`USER_ID_PATTERN`.
"""

from __future__ import annotations

import re
import secrets
from datetime import datetime, timezone

USER_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.\-]{0,127}$")
NAME_PATTERN = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.\-/]{0,199}$")


def new_id(prefix: str) -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    return f"{prefix}_{stamp}_{secrets.token_hex(4)}"


def new_short_id(prefix: str, nbytes: int = 6) -> str:
    return f"{prefix}_{secrets.token_hex(nbytes)}"


def validate_user_id(value: str, what: str = "identifier") -> str:
    if not USER_ID_PATTERN.match(value):
        raise ValueError(
            f"invalid {what} {value!r}: use 1-128 letters, digits, '_', '.', '-' and start with a letter or digit"
        )
    if ".." in value:
        raise ValueError(f"invalid {what} {value!r}: '..' is not allowed")
    return value


def validate_name(value: str, what: str = "name") -> str:
    if not NAME_PATTERN.match(value) or ".." in value or value.startswith("/") or value.endswith("/"):
        raise ValueError(
            f"invalid {what} {value!r}: use letters, digits, '_', '.', '-', '/' (max 200 characters, no '..')"
        )
    return value
