"""Unit tests for furnace_gen_vault."""

import tempfile
import unittest
from pathlib import Path

from vacuum_furnace_index.furnace_delta_stream.contracts import ChargeSlotDelta
from vacuum_furnace_index.furnace_gen_vault import (
    FurnaceGenVaultService,
    StageDagValidationError,
    validate_stage_dag,
)
from vacuum_furnace_index.gen_wal_store import FurnaceWalStore
from vacuum_furnace_index.leakrate_revoker import LeakRateRevokerService
from vacuum_furnace_index.quench_slot_search import QuenchSearchQuery, QuenchSlotSearchService
from vacuum_furnace_index.tempzone_bitmap_idx import TempZoneBitmapIndexService
from vacuum_furnace_index.vac_publish_ledger import VacPublishLedgerService


def _slot(slot_id: str) -> ChargeSlotDelta:
    return ChargeSlotDelta(
        slot_id=slot_id,
        furnace_id="VAC-01",
        delta_seq=1,
        canonical_alloy="AMS 5662",
        canonical_process="HP_GAS_QUENCH",
        raw_alloy="GH4169",
        raw_process="HP_GAS_QUENCH",
        hot_zone_temp_c=985.0,
        ultimate_vacuum_pa=0.01,
        quench_gas="N2",
        fixture_type="VERTICAL_RACK",
        start_utc="2026-12-06T08:00:00Z",
        end_utc="2026-12-06T10:00:00Z",
        start_epoch_s=1796544000.0,
        end_epoch_s=1796551200.0,
        leak_rate_pa_per_h=0.2,
    )


class TestFurnaceGenVault(unittest.TestCase):
    def _build_vault(self, db_path: str | Path = ":memory:"):
        wal = FurnaceWalStore(db_path)
        bm = TempZoneBitmapIndexService("init")
        rev = LeakRateRevokerService(0.67)
        search = QuenchSlotSearchService(bm, rev)
        ledger = VacPublishLedgerService("init")
        bm.append_segment([_slot("S1"), _slot("S2")])
        vault = FurnaceGenVaultService(
            wal_store=wal,
            bitmap_index=bm,
            search_service=search,
            ledger_service=ledger,
            revoker_service=rev,
            policy_params={"policy_version": "v1", "rrf_k": 60},
        )
        return wal, bm, rev, search, ledger, vault

    def test_stale_version_rejected_by_optimistic_lock(self) -> None:
        wal, _, _, _, _, vault = self._build_vault()
        try:
            r1 = vault.advance_generation(
                expected_version=0,
                active_slots=["S1", "S2"],
                revoked_slots=[],
            )
            self.assertTrue(r1.accepted)
            self.assertEqual(r1.version_seq, 1)

            stale = vault.advance_generation(
                expected_version=0,
                active_slots=["S1"],
                revoked_slots=["S2"],
            )
            self.assertFalse(stale.accepted)
            self.assertEqual(stale.status_code, "STALE_GENERATION_CONFLICT")
            self.assertEqual(stale.version_seq, 1)
        finally:
            wal.close()

    def test_generation_change_broadcasts_invalidation(self) -> None:
        wal, bm, _, search, ledger, vault = self._build_vault()
        try:
            r1 = vault.advance_generation(0, ["S1", "S2"], [])
            cfg1 = r1.config_hash
            # Warm all three downstream caches
            bm.query_slots(temp_band="TZ_MID_850_1050", config_hash=cfg1)
            search.search(QuenchSearchQuery(985.0, 0.02, "N2", "AMS 5662"), config_hash=cfg1)
            ledger.get_summary(config_hash=cfg1)

            r2 = vault.update_policy_and_advance(expected_version=1, policy_updates={"rrf_k": 30})
            self.assertTrue(r2.accepted)
            self.assertNotEqual(r2.config_hash, cfg1)
            self.assertEqual(r2.invalidated_caches["tempzone_bitmap_idx"], 2)
            self.assertEqual(r2.invalidated_caches["quench_slot_search"], 1)
            self.assertEqual(r2.invalidated_caches["vac_publish_ledger"], 1)

            bm_after = bm.query_slots(temp_band="TZ_MID_850_1050", config_hash=r2.config_hash)
            search_after = search.search(QuenchSearchQuery(985.0, 0.02, "N2", "AMS 5662"), config_hash=r2.config_hash)
            ledger_after = ledger.get_summary(config_hash=r2.config_hash)
            self.assertFalse(bm_after.cache_hit)
            self.assertFalse(search_after.cache_hit)
            self.assertFalse(ledger_after.cache_hit)
        finally:
            wal.close()

    def test_rollback_restores_prior_active_and_revoked_slots(self) -> None:
        wal, bm, _, _, _, vault = self._build_vault()
        try:
            g1 = vault.advance_generation(0, ["S1", "S2"], [])
            g2 = vault.advance_generation(g1.version_seq, ["S1"], ["S2"])
            self.assertEqual(bm.query_slots(temp_band="TZ_MID_850_1050").slot_ids, ("S1",))

            rb = vault.rollback_to_version(expected_version=g2.version_seq, target_version=g1.version_seq)
            self.assertTrue(rb.accepted)
            self.assertEqual(rb.status_code, "ROLLBACK_COMMITTED")
            self.assertEqual(rb.active_slots, ("S1", "S2"))
            self.assertEqual(rb.revoked_slots, ())
            self.assertEqual(bm.query_slots(temp_band="TZ_MID_850_1050").slot_ids, ("S1", "S2"))
        finally:
            wal.close()

    def test_stage_dag_cycle_detection_rejects_cyclic_graph(self) -> None:
        order = validate_stage_dag({"a": (), "b": ("a",), "c": ("b",)})
        self.assertEqual(order, ["a", "b", "c"])
        with self.assertRaises(StageDagValidationError):
            validate_stage_dag({"a": ("b",), "b": ("a",)})

    def test_unwritable_blocker_file_falls_back_to_memory_wal(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            blocker = Path(tmpdir) / "blocker_file"
            blocker.write_text("regular-file-blocker", encoding="utf-8")
            blocked_db = blocker / "nested.sqlite"
            wal, _, _, _, _, vault = self._build_vault(db_path=blocked_db)
            try:
                state = vault.current_state()
                self.assertTrue(state.wal_degraded)
                self.assertEqual(state.wal_degrade_code, "DEGRADED_MEMORY_WAL")
                res = vault.advance_generation(0, ["S1"], [])
                self.assertTrue(res.accepted)
                self.assertTrue(res.wal_degraded)
            finally:
                wal.close()

    def test_rollback_missing_target_version_fails_cleanly(self) -> None:
        wal, _, _, _, _, vault = self._build_vault()
        try:
            res = vault.rollback_to_version(expected_version=0, target_version=99)
            self.assertFalse(res.accepted)
            self.assertEqual(res.status_code, "TARGET_VERSION_NOT_FOUND")
        finally:
            wal.close()
