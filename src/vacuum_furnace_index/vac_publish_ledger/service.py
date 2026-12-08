"""Service implementing hash-chained ledger, config_hash cache, and atomic fsync export."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .contracts import (
    ExportLedgerResult,
    LedgerEntry,
    LedgerSummaryCache,
    LedgerVerifyReport,
)

GENESIS_HASH = "0" * 64


def _compute_entry_hash(
    seq_no: int,
    prev_hash: str,
    event_type: str,
    gen_label: str,
    config_hash: str,
    recorded_utc: str,
    payload: dict[str, Any],
) -> str:
    body = {
        "seq_no": seq_no,
        "prev_hash": prev_hash,
        "event_type": event_type,
        "gen_label": gen_label,
        "config_hash": config_hash,
        "recorded_utc": recorded_utc,
        "payload": payload,
    }
    encoded = json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class VacPublishLedgerService:
    """Maintains an append-only SHA-256 hash chain of furnace index transitions."""

    def __init__(self, initial_config_hash: str = "bootstrap") -> None:
        self._lock = threading.RLock()
        self._entries: list[LedgerEntry] = []
        self._config_hash = initial_config_hash
        self._summary_cache: dict[str, LedgerSummaryCache] = {}

    def invalidate_cache(self, new_config_hash: str) -> int:
        with self._lock:
            dropped = len(self._summary_cache)
            self._summary_cache.clear()
            self._config_hash = new_config_hash
            return dropped

    def record_event(
        self,
        event_type: str,
        gen_label: str,
        config_hash: str,
        payload: dict[str, Any] | None = None,
        recorded_utc: str | None = None,
    ) -> LedgerEntry:
        with self._lock:
            seq_no = len(self._entries) + 1
            prev_hash = self._entries[-1].entry_hash if self._entries else GENESIS_HASH
            ts = recorded_utc or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            clean_payload = dict(payload or {})
            entry_hash = _compute_entry_hash(
                seq_no=seq_no,
                prev_hash=prev_hash,
                event_type=event_type,
                gen_label=gen_label,
                config_hash=config_hash,
                recorded_utc=ts,
                payload=clean_payload,
            )
            entry = LedgerEntry(
                seq_no=seq_no,
                prev_hash=prev_hash,
                entry_hash=entry_hash,
                event_type=event_type,
                gen_label=gen_label,
                config_hash=config_hash,
                recorded_utc=ts,
                payload=clean_payload,
            )
            self._entries.append(entry)
            self._config_hash = config_hash
            self._summary_cache.clear()
            return entry

    def entries(self) -> list[LedgerEntry]:
        with self._lock:
            return list(self._entries)

    def tail_hash(self) -> str:
        with self._lock:
            return self._entries[-1].entry_hash if self._entries else GENESIS_HASH

    def verify_chain(self) -> LedgerVerifyReport:
        with self._lock:
            expected_prev = GENESIS_HASH
            for idx, item in enumerate(self._entries, 1):
                if item.seq_no != idx or item.prev_hash != expected_prev:
                    return LedgerVerifyReport(
                        valid=False,
                        checked_entries=idx,
                        tail_hash=self.tail_hash(),
                        broken_seq=item.seq_no,
                        reason="PREV_HASH_OR_SEQ_MISMATCH",
                    )
                recomputed = _compute_entry_hash(
                    seq_no=item.seq_no,
                    prev_hash=item.prev_hash,
                    event_type=item.event_type,
                    gen_label=item.gen_label,
                    config_hash=item.config_hash,
                    recorded_utc=item.recorded_utc,
                    payload=item.payload,
                )
                if recomputed != item.entry_hash:
                    return LedgerVerifyReport(
                        valid=False,
                        checked_entries=idx,
                        tail_hash=self.tail_hash(),
                        broken_seq=item.seq_no,
                        reason="ENTRY_HASH_TAMPERED",
                    )
                expected_prev = item.entry_hash
            return LedgerVerifyReport(
                valid=True,
                checked_entries=len(self._entries),
                tail_hash=expected_prev,
            )

    def tamper_entry_for_test(self, index: int, replacement: LedgerEntry) -> None:
        with self._lock:
            self._entries[index] = replacement
            self._summary_cache.clear()

    def get_summary(self, config_hash: str | None = None) -> LedgerSummaryCache:
        with self._lock:
            active_hash = config_hash or self._config_hash
            if active_hash == self._config_hash and active_hash in self._summary_cache:
                cached = self._summary_cache[active_hash]
                return LedgerSummaryCache(
                    config_hash=cached.config_hash,
                    entry_count=cached.entry_count,
                    tail_hash=cached.tail_hash,
                    event_counts=dict(cached.event_counts),
                    cache_hit=True,
                )
            counts: dict[str, int] = {}
            for item in self._entries:
                counts[item.event_type] = counts.get(item.event_type, 0) + 1
            summary = LedgerSummaryCache(
                config_hash=self._config_hash,
                entry_count=len(self._entries),
                tail_hash=self.tail_hash(),
                event_counts=counts,
                cache_hit=False,
            )
            if active_hash == self._config_hash:
                self._summary_cache[active_hash] = summary
            return summary

    def export_json_atomic(self, output_path: str | Path) -> ExportLedgerResult:
        target = Path(output_path)
        with self._lock:
            verify = self.verify_chain()
            doc = {
                "chain_valid": verify.valid,
                "entry_count": len(self._entries),
                "tail_hash": self.tail_hash(),
                "config_hash": self._config_hash,
                "entries": [item.to_dict() for item in self._entries],
            }
            serialized = json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True)

            tmp_name: str | None = None
            try:
                parent = target.parent
                if parent.exists() and not parent.is_dir():
                    raise NotADirectoryError(f"export parent is a regular file: {parent}")
                for ancestor in parent.parents:
                    if ancestor.exists() and not ancestor.is_dir():
                        raise NotADirectoryError(f"export ancestor is a regular file: {ancestor}")
                parent.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(
                    mode="w",
                    encoding="utf-8",
                    dir=str(parent),
                    prefix=".ledger_",
                    suffix=".tmp",
                    delete=False,
                ) as handle:
                    tmp_name = handle.name
                    handle.write(serialized)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp_name, target)
                tmp_name = None
                return ExportLedgerResult(
                    exported=True,
                    status_code="EXPORTED_ATOMIC",
                    target_path=str(target),
                    entry_count=len(self._entries),
                    tail_hash=self.tail_hash(),
                    payload_json=serialized,
                )
            except OSError as exc:
                if tmp_name and os.path.exists(tmp_name):
                    try:
                        os.unlink(tmp_name)
                    except OSError:
                        pass
                return ExportLedgerResult(
                    exported=False,
                    status_code="EXPORT_FALLBACK_IN_MEMORY",
                    target_path=str(target),
                    entry_count=len(self._entries),
                    tail_hash=self.tail_hash(),
                    payload_json=serialized,
                    error_detail=f"{type(exc).__name__}: {exc}",
                )
