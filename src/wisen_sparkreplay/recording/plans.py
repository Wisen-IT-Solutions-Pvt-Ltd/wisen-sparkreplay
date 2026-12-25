"""Execution plan capture and fingerprinting.

Plans are captured through the public ``DataFrame.explain(extended=True)`` (no private JVM
access, works on Spark Connect). Capturing a plan runs Catalyst analysis and optimization but
starts no Spark job.

Plans are evidence, not a program: Spark's logical and physical plans are not a lossless,
portable representation of the original Python code, so replay never reconstructs a pipeline
from plan text. Fingerprints normalize expression ids (``#123``), plan ids and file paths so
that two runs of the same code compare equal.
"""

from __future__ import annotations

import contextlib
import io
import re
import threading
from typing import Any

from ..utils.hashing import sha256_text

_SECTION = re.compile(r"^== (Parsed Logical Plan|Analyzed Logical Plan|Optimized Logical Plan|Physical Plan) ==$", re.M)
_EXPR_ID = re.compile(r"#\d+L?")
_PLAN_ID = re.compile(r"\b(plan_id|planId)=\d+")
_LOCATION = re.compile(r"(InMemoryFileIndex|Location: [A-Za-z]+FileIndex)\s*(\(\d+ paths\))?\[[^\]]*\]")
_ADDR = re.compile(r"@[0-9a-f]{6,}\b")
_STAGE_ID = re.compile(r"\*\(\d+\)")
_EXPLAIN_LOCK = threading.Lock()


def capture_explain(df: Any, *, max_chars: int = 200_000) -> str | None:
    """Return ``explain(extended=True)`` text, or None if the plan cannot be produced."""
    buf = io.StringIO()
    try:
        with _EXPLAIN_LOCK, contextlib.redirect_stdout(buf):
            df.explain(extended=True)
    except Exception:  # noqa: BLE001 - a plan is optional evidence; absence is recorded by the caller
        return None
    text = buf.getvalue()
    return text[:max_chars] if text else None


def split_sections(text: str) -> dict[str, str]:
    sections: dict[str, str] = {}
    matches = list(_SECTION.finditer(text))
    for i, m in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(text)
        sections[m.group(1)] = text[m.end() : end].strip()
    return sections


def normalize_plan(text: str) -> str:
    out = _EXPR_ID.sub("#", text)
    out = _PLAN_ID.sub(r"\1=?", out)
    out = _LOCATION.sub(r"\1[...]", out)
    out = _ADDR.sub("@?", out)
    out = _STAGE_ID.sub("*(?)", out)
    return "\n".join(line.rstrip() for line in out.strip().splitlines())


def plan_fingerprints(text: str) -> dict[str, str]:
    """Fingerprints of the analyzed, optimized and physical plans (normalized)."""
    sections = split_sections(text)
    out = {}
    for key, label in (
        ("Analyzed Logical Plan", "analyzed"),
        ("Optimized Logical Plan", "optimized"),
        ("Physical Plan", "physical"),
    ):
        if key in sections:
            out[label] = sha256_text(normalize_plan(sections[key]))[:32]
    return out


def is_adaptive(text: str) -> bool:
    return "AdaptiveSparkPlan" in text
