"""Unit tests for tempzone_bitmap_idx."""

import unittest

from vacuum_furnace_index.furnace_delta_stream.contracts import ChargeSlotDelta
from vacuum_furnace_index.tempzone_bitmap_idx import (
    TempZoneBitmapIndexService,
    classify_hot_zone_band,
    classify_vacuum_tier,
)


def _make_delta(slot_id: str, temp_c: float, vac_pa: float, gas: str = "N2", alloy: str = "AMS 5662") -> ChargeSlotDelta:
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
        fixture_type="VERTICAL_RACK",
        start_utc="2026-12-06T08:00:00Z",
        end_utc="2026-12-06T10:00:00Z",
        start_epoch_s=1796544000.0,
        end_epoch_s=1796551200.0,
        leak_rate_pa_per_h=0.2,
    )


class TestTempZoneBitmapIdx(unittest.TestCase):
    def test_band_and_vacuum_classification(self) -> None:
        self.assertEqual(classify_hot_zone_band(720.0), "TZ_LOW_650_850")
        self.assertEqual(classify_hot_zone_band(980.0), "TZ_MID_850_1050")
        self.assertEqual(classify_hot_zone_band(1150.0), "TZ_HIGH_1050_1250")
        self.assertEqual(classify_vacuum_tier(0.005), "VAC_ULTRA_HIGH")
        self.assertEqual(classify_vacuum_tier(0.08), "VAC_HIGH")
        self.assertEqual(classify_vacuum_tier(0.5), "VAC_MEDIUM")

    def test_multi_facet_bitmap_intersection(self) -> None:
        idx = TempZoneBitmapIndexService("cfg-v1")
        idx.append_segment(
            [
                _make_delta("S-MID-N2", 980.0, 0.005, "N2", "AMS 5662"),
                _make_delta("S-MID-AR", 960.0, 0.005, "Ar", "AMS 4911"),
                _make_delta("S-HIGH-N2", 1120.0, 0.05, "N2", "AMS 5662"),
            ]
        )
        res = idx.query_slots(temp_band="TZ_MID_850_1050", quench_gas="N2", vacuum_tier="VAC_ULTRA_HIGH")
        self.assertEqual(res.slot_ids, ("S-MID-N2",))

    def test_incremental_segment_supersedes_old_slot_version(self) -> None:
        idx = TempZoneBitmapIndexService("cfg-v1")
        idx.append_segment([_make_delta("S1", 980.0, 0.05, "N2")])
        idx.append_segment([_make_delta("S1", 1120.0, 0.005, "Ar")])

        mid = idx.query_slots(temp_band="TZ_MID_850_1050")
        high = idx.query_slots(temp_band="TZ_HIGH_1050_1250", quench_gas="Ar")
        self.assertEqual(mid.slot_ids, ())
        self.assertEqual(high.slot_ids, ("S1",))
        self.assertEqual(idx.snapshot_counts()["active_slots"], 1)

    def test_tombstone_masking_and_sync_restore(self) -> None:
        idx = TempZoneBitmapIndexService("cfg-v1")
        idx.append_segment([_make_delta("S1", 980.0, 0.01, "N2"), _make_delta("S2", 990.0, 0.01, "N2")])
        masked = idx.apply_revocations(["S1"])
        self.assertEqual(masked, 1)
        self.assertEqual(idx.query_slots(temp_band="TZ_MID_850_1050").slot_ids, ("S2",))

        idx.sync_revoked_set([])
        self.assertEqual(idx.query_slots(temp_band="TZ_MID_850_1050").slot_ids, ("S1", "S2"))

    def test_atomic_segment_compaction_purges_tombstones(self) -> None:
        idx = TempZoneBitmapIndexService("cfg-v1")
        idx.append_segment([_make_delta("S1", 980.0, 0.01, "N2"), _make_delta("S2", 990.0, 0.01, "N2")])
        idx.append_segment([_make_delta("S3", 1000.0, 0.01, "N2")])
        idx.apply_revocations(["S1"])

        report = idx.compact_segments()
        self.assertEqual(report.source_segment_count, 2)
        self.assertEqual(report.retained_slots, 2)
        self.assertEqual(report.purged_tombstones, 1)
        self.assertEqual(idx.snapshot_counts()["segment_count"], 1)
        self.assertEqual(idx.query_slots(temp_band="TZ_MID_850_1050").slot_ids, ("S2", "S3"))

    def test_config_hash_cache_hit_and_invalidation(self) -> None:
        idx = TempZoneBitmapIndexService("cfg-v1")
        idx.append_segment([_make_delta("S1", 980.0, 0.01, "N2")])
        first = idx.query_slots(temp_band="TZ_MID_850_1050", config_hash="cfg-v1")
        second = idx.query_slots(temp_band="TZ_MID_850_1050", config_hash="cfg-v1")
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)

        dropped = idx.invalidate_cache("cfg-v2")
        self.assertEqual(dropped, 1)
        after = idx.query_slots(temp_band="TZ_MID_850_1050", config_hash="cfg-v2")
        self.assertFalse(after.cache_hit)
        self.assertEqual(after.config_hash, "cfg-v2")
