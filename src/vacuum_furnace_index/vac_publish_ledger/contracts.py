"""Data contracts for SHA-256 hash-chained publish/rollback ledger."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class LedgerEntry:
    seq_no: int
    prev_hash: str
    entry_hash: str
    event_type: str
    gen_label: str
    config_hash: str
    recorded_utc: str
    payload: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq_no": self.seq_no,
            "prev_hash": self.prev_hash,
            "entry_hash": self.entry_hash,
            "event_type": self.event_type,
            "gen_label": self.gen_label,
            "config_hash": self.config_hash,
            "recorded_utc": self.recorded_utc,
            "payload": self.payload,
        }


@dataclass(frozen=True)
class LedgerSummaryCache:
    config_hash: str
    entry_count: int
    tail_hash: str
    event_counts: dict[str, int]
    cache_hit: bool


@dataclass(frozen=True)
class LedgerVerifyReport:
    valid: bool
    checked_entries: int
    tail_hash: str
    broken_seq: int | None = None
    reason: str = "OK"


@dataclass(frozen=True)
class ExportLedgerResult:
    exported: bool
    status_code: str
    target_path: str
    entry_count: int
    tail_hash: str
    payload_json: str
    error_detail: str = ""
