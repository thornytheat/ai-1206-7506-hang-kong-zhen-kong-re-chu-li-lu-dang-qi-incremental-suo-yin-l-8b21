"""Unit tests for furnace_delta_stream."""

import random
import unittest

from vacuum_furnace_index.furnace_delta_stream import (
    FurnaceDeltaStreamService,
    parse_utc_timestamp,
)


def _sample_row(**overrides):
    base = {
        "slot_id": "VF01-SLOT-01",
        "furnace_id": "VAC-01",
        "delta_seq": 1,
        "alloy_code": "Inconel 718",
        "process_route": "VacQuench-HP",
        "hot_zone_temp_c": 985.0,
        "ultimate_vacuum_pa": 0.01,
        "quench_gas": "N2",
        "fixture_type": "VERTICAL_RACK",
        "start_utc": "2026-12-06T08:00:00Z",
        "end_utc": "2026-12-06T10:00:00Z",
        "leak_rate_pa_per_h": 0.25,
    }
    base.update(overrides)
    return base


class TestFurnaceDeltaStream(unittest.TestCase):
    def test_alias_folding_order_independent(self) -> None:
        groups_a = [["GH4169", "Inconel 718", "IN718", "AMS 5662"]]
        groups_b = [["AMS 5662", "IN718", "Inconel 718", "GH4169"]]
        proc_a = [["HP_GAS_QUENCH", "高压气淬", "VacQuench-HP"]]
        proc_b = [["VacQuench-HP", "高压气淬", "HP_GAS_QUENCH"]]

        svc_a = FurnaceDeltaStreamService(alloy_groups=groups_a, process_groups=proc_a)
        svc_b = FurnaceDeltaStreamService(alloy_groups=groups_b, process_groups=proc_b)

        rows = [
            _sample_row(slot_id="S1", delta_seq=1, alloy_code="GH4169", process_route="高压气淬"),
            _sample_row(slot_id="S2", delta_seq=2, alloy_code="Inconel 718", process_route="VacQuench-HP"),
            _sample_row(slot_id="S3", delta_seq=3, alloy_code="AMS 5662", process_route="HP_GAS_QUENCH"),
        ]
        shuffled = list(rows)
        random.Random(42).shuffle(shuffled)

        out_a = svc_a.ingest_batch(rows)
        out_b = svc_b.ingest_batch(shuffled)

        self.assertEqual(out_a.canonical_alloy_classes, out_b.canonical_alloy_classes)
        self.assertEqual(out_a.canonical_process_classes, out_b.canonical_process_classes)
        canon_alloys_a = {d.slot_id: d.canonical_alloy for d in out_a.accepted}
        canon_alloys_b = {d.slot_id: d.canonical_alloy for d in out_b.accepted}
        self.assertEqual(canon_alloys_a, canon_alloys_b)
        self.assertEqual(len(set(canon_alloys_a.values())), 1)

    def test_malformed_vacuum_pa_rejected(self) -> None:
        svc = FurnaceDeltaStreamService()
        bad_rows = [
            _sample_row(slot_id="BAD-ZERO", delta_seq=1, ultimate_vacuum_pa=0.0),
            _sample_row(slot_id="BAD-NEG", delta_seq=2, ultimate_vacuum_pa=-0.5),
            _sample_row(slot_id="BAD-NAN", delta_seq=3, ultimate_vacuum_pa=float("nan")),
            _sample_row(slot_id="BAD-HIGH", delta_seq=4, ultimate_vacuum_pa=200000.0),
        ]
        res = svc.ingest_batch(bad_rows)
        self.assertEqual(len(res.accepted), 0)
        self.assertEqual(len(res.rejected), 4)
        self.assertTrue(all(r.reason_code == "MALFORMED_VACUUM_PA" for r in res.rejected))

    def test_out_of_band_temperature_rejected(self) -> None:
        svc = FurnaceDeltaStreamService()
        bad_rows = [
            _sample_row(slot_id="COLD", delta_seq=1, hot_zone_temp_c=80.0),
            _sample_row(slot_id="OVERHEAT", delta_seq=2, hot_zone_temp_c=2500.0),
            _sample_row(slot_id="INF", delta_seq=3, hot_zone_temp_c=float("inf")),
        ]
        res = svc.ingest_batch(bad_rows)
        self.assertEqual(len(res.accepted), 0)
        self.assertEqual(len(res.rejected), 3)
        self.assertTrue(all(r.reason_code == "OUT_OF_BAND_TEMP_C" for r in res.rejected))

    def test_idempotent_duplicate_across_timezones_and_aliases(self) -> None:
        svc = FurnaceDeltaStreamService(
            alloy_groups=[["GH4169", "Inconel 718", "AMS 5662"]],
            process_groups=[["HP_GAS_QUENCH", "高压气淬"]],
        )
        first = _sample_row(
            slot_id="VF05-1400",
            delta_seq=10,
            alloy_code="Inconel 718",
            process_route="高压气淬",
            start_utc="2026-12-06T22:00:00+08:00",
            end_utc="2026-12-07T00:00:00+08:00",
        )
        second = _sample_row(
            slot_id="VF05-1400",
            delta_seq=10,
            alloy_code="GH4169",
            process_route="HP_GAS_QUENCH",
            start_utc="2026-12-06T14:00:00Z",
            end_utc="2026-12-06T16:00:00Z",
        )
        res = svc.ingest_batch([first, second])
        self.assertEqual(len(res.accepted), 1)
        self.assertEqual(res.duplicate_skipped, 1)
        self.assertEqual(len(res.rejected), 0)

    def test_conflicting_seq_payload_quarantined(self) -> None:
        svc = FurnaceDeltaStreamService()
        first = _sample_row(slot_id="VF01-A", delta_seq=5, hot_zone_temp_c=950.0)
        conflict = _sample_row(slot_id="VF01-A", delta_seq=5, hot_zone_temp_c=1020.0)
        svc.ingest_batch([first])
        res = svc.ingest_batch([conflict])
        self.assertEqual(len(res.accepted), 0)
        self.assertEqual(len(res.rejected), 1)
        self.assertEqual(res.rejected[0].reason_code, "CONFLICTING_SEQ_PAYLOAD")

    def test_utc_normalization_and_inverted_window_rejected(self) -> None:
        iso_z, ts_z = parse_utc_timestamp("2026-12-06T12:00:00Z")
        iso_8, ts_8 = parse_utc_timestamp("2026-12-06T20:00:00+08:00")
        self.assertEqual(iso_z, iso_8)
        self.assertAlmostEqual(ts_z, ts_8, places=6)

        svc = FurnaceDeltaStreamService()
        inverted = _sample_row(
            slot_id="INV",
            delta_seq=1,
            start_utc="2026-12-06T10:00:00Z",
            end_utc="2026-12-06T10:00:00Z",
        )
        res = svc.ingest_batch([inverted])
        self.assertEqual(len(res.rejected), 1)
        self.assertEqual(res.rejected[0].reason_code, "INVALID_TIME_WINDOW")
