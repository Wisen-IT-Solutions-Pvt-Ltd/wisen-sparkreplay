"""Append-oriented audit trail with a hash chain.

Each record stores the hash of the previous record, so accidental edits, deletions and
reordering are detected by :meth:`AuditLog.verify`. This is tamper *evidence* against
accidents and casual edits only: anyone who can write the metadata database can rebuild the
whole chain. It is not a legal-grade chain of custody and not tamper-proof storage.
"""

from __future__ import annotations

import getpass
import json
from dataclasses import dataclass
from typing import Any

from .persistence.db import Database
from .security.redaction import redact_value
from .utils.hashing import sha256_text
from .utils.jsonutil import canonical_dumps
from .utils.timeutil import now_iso

GENESIS = "0" * 64


def _actor() -> str:
    try:
        return getpass.getuser()
    except Exception:  # noqa: BLE001 - no login name in some containers
        return "unknown"


@dataclass
class AuditRecord:
    seq: int
    at: str
    actor: str | None
    action: str
    target_kind: str | None
    target_id: str | None
    details: dict[str, Any]
    prev_hash: str
    hash: str


class AuditLog:
    def __init__(self, db: Database) -> None:
        self.db = db

    @staticmethod
    def _digest(
        prev: str, at: str, actor: str | None, action: str, kind: str | None, tid: str | None, details: str
    ) -> str:
        return sha256_text(canonical_dumps([prev, at, actor, action, kind, tid, details]))

    def append(
        self,
        action: str,
        *,
        target_kind: str | None = None,
        target_id: str | None = None,
        details: dict[str, Any] | None = None,
        actor: str | None = None,
    ) -> AuditRecord:
        at = now_iso()
        who = actor or _actor()
        body = canonical_dumps(redact_value(details or {}))
        with self.db.tx() as c:
            row = c.execute("SELECT hash FROM audit ORDER BY seq DESC LIMIT 1").fetchone()
            prev = row[0] if row else GENESIS
            digest = self._digest(prev, at, who, action, target_kind, target_id, body)
            cur = c.execute(
                "INSERT INTO audit(at, actor, action, target_kind, target_id, details_json, prev_hash, hash) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (at, who, action, target_kind, target_id, body, prev, digest),
            )
            seq = int(cur.lastrowid or 0)
        return AuditRecord(seq, at, who, action, target_kind, target_id, json.loads(body), prev, digest)

    def records(
        self, *, target_id: str | None = None, action: str | None = None, limit: int = 1000
    ) -> list[AuditRecord]:
        sql = "SELECT * FROM audit WHERE 1=1"
        params: list[Any] = []
        if target_id:
            sql += " AND target_id=?"
            params.append(target_id)
        if action:
            sql += " AND action LIKE ?"
            params.append(action.replace("*", "%"))
        sql += " ORDER BY seq LIMIT ?"
        params.append(limit)
        out = []
        for r in self.db.query(sql, tuple(params)):
            d = dict(r)
            out.append(
                AuditRecord(
                    d["seq"],
                    d["at"],
                    d["actor"],
                    d["action"],
                    d["target_kind"],
                    d["target_id"],
                    json.loads(d["details_json"]),
                    d["prev_hash"],
                    d["hash"],
                )
            )
        return out

    def verify(self) -> tuple[bool, list[str]]:
        """Recompute the chain; returns (ok, problems)."""
        problems: list[str] = []
        prev = GENESIS
        for r in self.db.query("SELECT * FROM audit ORDER BY seq"):
            d = dict(r)
            if d["prev_hash"] != prev:
                problems.append(f"record {d['seq']}: previous-hash link broken (record removed or reordered)")
            digest = self._digest(
                d["prev_hash"], d["at"], d["actor"], d["action"], d["target_kind"], d["target_id"], d["details_json"]
            )
            if digest != d["hash"]:
                problems.append(f"record {d['seq']}: content does not match its hash (record modified)")
            prev = d["hash"]
        return (not problems, problems)
