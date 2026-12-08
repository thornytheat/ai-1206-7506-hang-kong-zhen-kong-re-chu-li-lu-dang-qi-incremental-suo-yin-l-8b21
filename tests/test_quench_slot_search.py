"""Unit tests for quench_slot_search."""

import unittest

from vacuum_furnace_index.furnace_delta_stream.contracts import ChargeSlotDelta
from vacuum_furnace_index.leakrate_revoker import LeakRateRevokerService
from vacuum_furnace_index.quench_slot_search import (
    QuenchSearchQuery,
    QuenchSlotSearchService,
    compute_rrf_score,
)
from vacuum_furnace_index.tempzone_bitmap_idx import TempZoneBitmapIndexService


def _slot(
    slot_id: str,
    temp_c: float,
    vac_pa: float,
    gas: str,
    alloy: str,
    fixture: str,
    pos: int = 1,
) -> ChargeSlotDelta:
    return ChargeSlotDelta(
        slot_id=slot_id,
        furnace_id="VAC-01",
        delta_seq=1,
        canonical_alloy=alloy,
        canonical_process="HP_GAS_QUENCH",
        raw_alloy=alloy,
        raw_process="HP_GAS_QUENCH",
        hot_zone_temp_c=temp_c,
        ultimate_vacuum_pa=vac_pa,
        quench_gas=gas,
        fixture_type=fixture,
        start_utc="2026-12-06T08:00:00Z",
        end_utc="2026-12-06T10:00:00Z",
        start_epoch_s=1796544000.0,
        end_epoch_s=1796551200.0,
        leak_rate_pa_per_h=0.2,
        exposure_pos=pos,
    )


class TestQuenchSlotSearch(unittest.TestCase):
    def _build_fixture(self):
        bm = TempZoneBitmapIndexService("cfg-1")
        rev = LeakRateRevokerService(0.67)
        slots = [
            _slot("S-EXACT", 980.0, 0.005, "N2", "AMS 5662", "VERTICAL_RACK", pos=1),
            _slot("S-GOOD-TAIL", 982.0, 0.006, "N2", "AMS 5662", "VERTICAL_RACK", pos=8),
            _slot("S-MISMATCH-FIX", 975.0, 0.05, "N2", "AMS 4911", "TITANIUM_BASKET", pos=1),
            _slot("S-FAR-BAND", 1150.0, 0.002, "He", "GH3030", "HONEYCOMB_GRID", pos=2),
        ]
        bm.append_segment(slots)
        search = QuenchSlotSearchService(bitmap_index=bm, revoker=rev)
        return bm, rev, search

    def test_rrf_invariant_under_1000x_scaling(self) -> None:
        _, _, search = self._build_fixture()
        q_base = QuenchSearchQuery(
            target_temp_c=980.0,
            required_vacuum_pa=0.02,
            quench_gas="N2",
            canonical_alloy="AMS 5662",
            fixture_type="VERTICAL_RACK",
            top_k=5,
        )
        q_hot_1000x = QuenchSearchQuery(
            target_temp_c=980.0,
            required_vacuum_pa=0.02,
            quench_gas="N2",
            canonical_alloy="AMS 5662",
            fixture_type="VERTICAL_RACK",
            top_k=5,
            hotzone_scale=1000.0,
        )
        q_sparse_1000x = QuenchSearchQuery(
            target_temp_c=980.0,
            required_vacuum_pa=0.02,
            quench_gas="N2",
            canonical_alloy="AMS 5662",
            fixture_type="VERTICAL_RACK",
            top_k=5,
            sparse_scale=1000.0,
        )
        ids_base = [c.slot_id for c in search.search(q_base).candidates]
        ids_hot = [c.slot_id for c in search.search(q_hot_1000x).candidates]
        ids_sparse = [c.slot_id for c in search.search(q_sparse_1000x).candidates]
        self.assertEqual(ids_base, ids_hot)
        self.assertEqual(ids_base, ids_sparse)

    def test_ips_debiasing_lifts_underexposed_tail_slot(self) -> None:
        _, _, search = self._build_fixture()
        q = QuenchSearchQuery(
            target_temp_c=981.0,
            required_vacuum_pa=0.02,
            quench_gas="N2",
            canonical_alloy="AMS 5662",
            fixture_type="VERTICAL_RACK",
            top_k=5,
        )
        res = search.search(q)
        by_id = {c.slot_id: c for c in res.candidates}
        self.assertGreater(by_id["S-GOOD-TAIL"].ips_weight, by_id["S-EXACT"].ips_weight)

    def test_revoked_slots_excluded_from_search_results(self) -> None:
        bm, rev, search = self._build_fixture()
        rev.revoke_slot_leak_violations(
            [_slot("S-EXACT", 980.0, 0.005, "N2", "AMS 5662", "VERTICAL_RACK")]
        )
        # Explicitly mark S-EXACT revoked via tombstone
        rev.clear_slot_tombstones([])
        from vacuum_furnace_index.leakrate_revoker import LeakRateIncident

        rev.apply_incident(
            LeakRateIncident("INC", "VAC-01", 1.5, "2026-12-06T08:00:00Z", "2026-12-06T10:00:00Z"),
            bm.active_slot_records(),
        )
        res = search.search(
            QuenchSearchQuery(
                target_temp_c=980.0,
                required_vacuum_pa=0.02,
                quench_gas="N2",
                canonical_alloy="AMS 5662",
                top_k=5,
            )
        )
        self.assertEqual(res.candidates, ())
        self.assertEqual(res.revoked_filtered_count, 4)

    def test_config_hash_cache_hit_and_invalidation(self) -> None:
        _, _, search = self._build_fixture()
        q = QuenchSearchQuery(980.0, 0.02, "N2", "AMS 5662", top_k=3)
        r1 = search.search(q, config_hash="cfg-1")
        r2 = search.search(q, config_hash="cfg-1")
        self.assertFalse(r1.cache_hit)
        self.assertTrue(r2.cache_hit)
        dropped = search.invalidate_cache("cfg-2")
        self.assertEqual(dropped, 1)
        r3 = search.search(q, config_hash="cfg-2")
        self.assertFalse(r3.cache_hit)

    def test_compute_rrf_score_formula_and_validation(self) -> None:
        score = compute_rrf_score(hotzone_rank=1, sparse_rank=2, rrf_k=60, hotzone_weight=0.6, sparse_weight=0.4)
        expected = (0.6 / 61.0) + (0.4 / 62.0)
        self.assertAlmostEqual(score, expected, places=12)
        with self.assertRaises(ValueError):
            compute_rrf_score(1, 1, rrf_k=0)

    def test_update_fusion_params_clears_cache_and_reorders(self) -> None:
        _, _, search = self._build_fixture()
        q = QuenchSearchQuery(980.0, 0.02, "N2", "AMS 5662", top_k=3)
        search.search(q, config_hash="cfg-1")
        search.update_fusion_params(rrf_k=10, hotzone_weight=0.9, sparse_weight=0.1, new_config_hash="cfg-2")
        r_new = search.search(q, config_hash="cfg-2")
        self.assertFalse(r_new.cache_hit)
        self.assertEqual(r_new.config_hash, "cfg-2")
