"""Unit tests for vac_publish_ledger."""

import json
import tempfile
import unittest
from pathlib import Path

from vacuum_furnace_index.vac_publish_ledger import (
    LedgerEntry,
    VacPublishLedgerService,
)


class TestVacPublishLedger(unittest.TestCase):
    def test_hash_chain_links_sequentially_and_verifies(self) -> None:
        ledger = VacPublishLedgerService("cfg-0")
        e1 = ledger.record_event("DELTA_INGEST", "GEN-0001", "cfg-1", {"accepted": 6})
        e2 = ledger.record_event("LEAKRATE_REVOKE", "GEN-0002", "cfg-2", {"revoked": ["S1"]})
        self.assertEqual(e2.prev_hash, e1.entry_hash)
        report = ledger.verify_chain()
        self.assertTrue(report.valid)
        self.assertEqual(report.checked_entries, 2)
        self.assertEqual(report.tail_hash, e2.entry_hash)

    def test_tamper_detection_catches_modified_payload(self) -> None:
        ledger = VacPublishLedgerService("cfg-0")
        e1 = ledger.record_event("DELTA_INGEST", "GEN-0001", "cfg-1", {"accepted": 6})
        ledger.record_event("ROLLBACK", "GEN-0002", "cfg-2", {"target": 1})
        tampered = LedgerEntry(
            seq_no=e1.seq_no,
            prev_hash=e1.prev_hash,
            entry_hash=e1.entry_hash,
            event_type=e1.event_type,
            gen_label=e1.gen_label,
            config_hash=e1.config_hash,
            recorded_utc=e1.recorded_utc,
            payload={"accepted": 999},
        )
        ledger.tamper_entry_for_test(0, tampered)
        report = ledger.verify_chain()
        self.assertFalse(report.valid)
        self.assertEqual(report.broken_seq, 1)
        self.assertEqual(report.reason, "ENTRY_HASH_TAMPERED")

    def test_config_hash_summary_cache_and_invalidation(self) -> None:
        ledger = VacPublishLedgerService("cfg-1")
        ledger.record_event("DELTA_INGEST", "GEN-0001", "cfg-1", {"n": 2})
        s1 = ledger.get_summary("cfg-1")
        s2 = ledger.get_summary("cfg-1")
        self.assertFalse(s1.cache_hit)
        self.assertTrue(s2.cache_hit)

        dropped = ledger.invalidate_cache("cfg-2")
        self.assertEqual(dropped, 1)
        s3 = ledger.get_summary("cfg-2")
        self.assertFalse(s3.cache_hit)
        self.assertEqual(s3.config_hash, "cfg-2")

    def test_atomic_export_writes_valid_json_without_leftover_tmp(self) -> None:
        ledger = VacPublishLedgerService("cfg-1")
        ledger.record_event("PUBLISH", "GEN-0001", "cfg-1", {"slots": ["S1"]})
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "nested" / "ledger.json"
            res = ledger.export_json_atomic(target)
            self.assertTrue(res.exported)
            self.assertEqual(res.status_code, "EXPORTED_ATOMIC")
            self.assertTrue(target.is_file())
            leftover = [p for p in target.parent.iterdir() if p.name.startswith(".ledger_")]
            self.assertEqual(leftover, [])
            parsed = json.loads(target.read_text(encoding="utf-8"))
            self.assertTrue(parsed["chain_valid"])
            self.assertEqual(parsed["entry_count"], 1)

    def test_export_blocked_by_regular_file_falls_back_to_memory(self) -> None:
        ledger = VacPublishLedgerService("cfg-1")
        ledger.record_event("PUBLISH", "GEN-0001", "cfg-1", {"slots": ["S1"]})
        with tempfile.TemporaryDirectory() as tmpdir:
            blocker = Path(tmpdir) / "blocker_file"
            blocker.write_text("occupied", encoding="utf-8")
            blocked_target = blocker / "sub" / "ledger.json"
            res = ledger.export_json_atomic(blocked_target)
            self.assertFalse(res.exported)
            self.assertEqual(res.status_code, "EXPORT_FALLBACK_IN_MEMORY")
            parsed = json.loads(res.payload_json)
            self.assertEqual(parsed["tail_hash"], ledger.tail_hash())

    def test_empty_ledger_verification_uses_genesis_hash(self) -> None:
        ledger = VacPublishLedgerService("cfg-0")
        report = ledger.verify_chain()
        self.assertTrue(report.valid)
        self.assertEqual(report.checked_entries, 0)
        self.assertEqual(report.tail_hash, "0" * 64)
