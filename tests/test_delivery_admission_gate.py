"""Unit tests for the delivery-window admission gate."""

from __future__ import annotations

import threading
import unittest

from vacuum_furnace_index.delivery_admission_gate import (
    ORDER_PRIORITY_NORMAL,
    ORDER_PRIORITY_URGENT,
    STATUS_NO_CANDIDATE_AVAILABLE,
    STATUS_NO_SAFE_RELAXATION,
    STATUS_RELAXED_ADMITTED,
    STATUS_STALE_GENERATION_CONFLICT,
    STATUS_STRICT_ADMITTED,
    STATUS_STRICT_EMPTY_REJECTED,
    TIER_RELAXED,
    TIER_STRICT,
    AdmissionGateService,
    AdmissionQuery,
    build_delivery_window,
    is_adjacent_band,
    slot_fully_inside_window,
)
from vacuum_furnace_index.furnace_delta_stream import parse_utc_timestamp
from vacuum_furnace_index.furnace_delta_stream.contracts import ChargeSlotDelta
from vacuum_furnace_index.leakrate_revoker import LeakRateIncident, LeakRateRevokerService
from vacuum_furnace_index.quench_slot_search import QuenchSlotSearchService
from vacuum_furnace_index.tempzone_bitmap_idx import TempZoneBitmapIndexService, classify_hot_zone_band

DAY_START = "2026-12-06T00:00:00Z"
DAY_END = "2026-12-07T00:00:00Z"


def _slot(
    slot_id: str,
    furnace_id: str,
    temp_c: float,
    vac_pa: float,
    gas: str,
    alloy: str,
    start_utc: str,
    end_utc: str,
    leak: float = 0.2,
    fixture: str = "VERTICAL_RACK",
) -> ChargeSlotDelta:
    s_iso, s_ep = parse_utc_timestamp(start_utc)
    e_iso, e_ep = parse_utc_timestamp(end_utc)
    return ChargeSlotDelta(
        slot_id=slot_id,
        furnace_id=furnace_id,
        delta_seq=1,
        canonical_alloy=alloy,
        canonical_process="HP_GAS_QUENCH",
        raw_alloy=alloy,
        raw_process="HP_GAS_QUENCH",
        hot_zone_temp_c=temp_c,
        ultimate_vacuum_pa=vac_pa,
        quench_gas=gas,
        fixture_type=fixture,
        start_utc=s_iso,
        end_utc=e_iso,
        start_epoch_s=s_ep,
        end_epoch_s=e_ep,
        leak_rate_pa_per_h=leak,
        exposure_pos=1,
    )


def _window(start: str = DAY_START, end: str = DAY_END):
    return build_delivery_window(start, end)


def _query(
    window,
    temp_c: float = 980.0,
    priority: str = ORDER_PRIORITY_NORMAL,
    gas: str = "N2",
    alloy: str = "AMS 5662",
    top_k: int = 10,
    idem: str = "",
) -> AdmissionQuery:
    return AdmissionQuery(
        target_temp_c=temp_c,
        required_vacuum_pa=0.02,
        quench_gas=gas,
        canonical_alloy=alloy,
        delivery_window=window,
        order_priority=priority,
        top_k=top_k,
        client_idempotency_key=idem,
    )


class TestDeliveryWindowHelpers(unittest.TestCase):
    def test_invalid_half_open_window_rejected(self) -> None:
        with self.assertRaises(ValueError):
            build_delivery_window("2026-12-06T10:00:00Z", "2026-12-06T10:00:00Z")
        with self.assertRaises(ValueError):
            build_delivery_window("2026-12-06T12:00:00Z", "2026-12-06T10:00:00Z")

    def test_slot_coverage_requires_full_containment(self) -> None:
        window = _window("2026-12-06T08:00:00Z", "2026-12-06T16:00:00Z")
        inside = _slot("IN", "VAC-01", 980.0, 0.01, "N2", "A", "2026-12-06T09:00:00Z", "2026-12-06T11:00:00Z")
        crossing = _slot("CROSS", "VAC-01", 980.0, 0.01, "N2", "A", "2026-12-06T07:00:00Z", "2026-12-06T09:00:00Z")
        self.assertTrue(slot_fully_inside_window(inside, window))
        self.assertFalse(slot_fully_inside_window(crossing, window))

    def test_band_adjacency(self) -> None:
        mid = classify_hot_zone_band(980.0)
        high = classify_hot_zone_band(1100.0)
        ultra = classify_hot_zone_band(1300.0)
        self.assertTrue(is_adjacent_band(mid, high))
        self.assertFalse(is_adjacent_band(mid, ultra))


class TestAdmissionGate(unittest.TestCase):
    def _build_gate(self, slots, leak_limit: float = 0.67, min_safety_margin: float = 0.35):
        bm = TempZoneBitmapIndexService("cfg-1")
        rev = LeakRateRevokerService(leak_limit)
        bm.append_segment(slots)
        search = QuenchSlotSearchService(bitmap_index=bm, revoker=rev)
        gate = AdmissionGateService(
            bitmap_index=bm,
            revoker=rev,
            search_service=search,
            min_safety_margin=min_safety_margin,
        )
        return bm, rev, search, gate

    def _mid_band_slots(self):
        # All in TZ_MID_850_1050 band
        return [
            _slot("MID-COVERED-1", "VAC-01", 980.0, 0.008, "N2", "AMS 5662",
                  "2026-12-06T06:00:00Z", "2026-12-06T08:00:00Z", leak=0.20),
            _slot("MID-COVERED-2", "VAC-02", 990.0, 0.009, "N2", "AMS 5662",
                  "2026-12-06T10:00:00Z", "2026-12-06T12:00:00Z", leak=0.30),
        ]

    def test_strict_tier_excludes_cross_band_and_uncovered_slots(self) -> None:
        slots = self._mid_band_slots() + [
            # Same band but crosses the delivery window boundary -> not strict
            _slot("MID-CROSSING", "VAC-03", 975.0, 0.01, "N2", "AMS 5662",
                  "2026-12-05T22:00:00Z", "2026-12-06T02:00:00Z"),
            # Adjacent band (HIGH) fully covered -> must not pollute strict tier
            _slot("HIGH-COVERED", "VAC-04", 1120.0, 0.002, "N2", "AMS 5662",
                  "2026-12-06T13:00:00Z", "2026-12-06T15:00:00Z"),
        ]
        _, _, _, gate = self._build_gate(slots)
        window = _window("2026-12-06T00:00:00Z", "2026-12-06T23:00:00Z")
        # now chosen so delivery risk is low
        now_s = window.start_epoch_s + 1.0
        receipt = gate.admit(_query(window), config_hash="cfg-1", version_seq=1, now_epoch_s=now_s)

        self.assertEqual(receipt.status_code, STATUS_STRICT_ADMITTED)
        strict_ids = {c.slot_id for c in receipt.strict_candidates}
        self.assertEqual(strict_ids, {"MID-COVERED-1", "MID-COVERED-2"})
        self.assertTrue(all(c.admission_tier == TIER_STRICT for c in receipt.strict_candidates))
        self.assertEqual(receipt.relaxed_candidates, ())
        self.assertTrue(all(c.window_covered for c in receipt.strict_candidates))
        self.assertTrue(all(c.band_distance == 0 for c in receipt.strict_candidates))

    def test_urgent_order_relaxes_to_adjacent_band_when_strict_empty(self) -> None:
        slots = [
            _slot("HIGH-1", "VAC-04", 1120.0, 0.002, "N2", "AMS 5662",
                  "2026-12-06T13:00:00Z", "2026-12-06T15:00:00Z", leak=0.15),
        ]
        _, _, _, gate = self._build_gate(slots)
        window = _window("2026-12-06T00:00:00Z", "2026-12-06T12:00:00Z")
        # High risk: most of the window already consumed
        now_s = window.end_epoch_s - 60.0
        receipt = gate.admit(
            _query(window, priority=ORDER_PRIORITY_URGENT),
            config_hash="cfg-1", version_seq=1, now_epoch_s=now_s,
        )
        self.assertEqual(receipt.status_code, STATUS_RELAXED_ADMITTED)
        self.assertEqual(len(receipt.relaxed_candidates), 1)
        cand = receipt.relaxed_candidates[0]
        self.assertEqual(cand.slot_id, "HIGH-1")
        self.assertEqual(cand.admission_tier, TIER_RELAXED)
        self.assertEqual(cand.band_distance, 1)
        self.assertFalse(cand.window_covered)
        self.assertTrue(cand.leak_within_safe_limit)
        self.assertTrue(receipt.decision.relaxed_allowed)

    def test_normal_order_never_relaxes_and_is_rejected(self) -> None:
        slots = [
            _slot("HIGH-1", "VAC-04", 1120.0, 0.002, "N2", "AMS 5662",
                  "2026-12-06T13:00:00Z", "2026-12-06T15:00:00Z", leak=0.15),
        ]
        _, _, _, gate = self._build_gate(slots)
        window = _window("2026-12-06T00:00:00Z", "2026-12-06T12:00:00Z")
        now_s = window.end_epoch_s - 60.0
        receipt = gate.admit(
            _query(window, priority=ORDER_PRIORITY_NORMAL),
            config_hash="cfg-1", version_seq=1, now_epoch_s=now_s,
        )
        self.assertEqual(receipt.status_code, STATUS_STRICT_EMPTY_REJECTED)
        self.assertEqual(receipt.admitted_candidates, ())
        self.assertEqual(receipt.decision.reject_reason_code, "NORMAL_ORDER_RELAXATION_FORBIDDEN")
        self.assertFalse(receipt.decision.relaxed_allowed)

    def test_urgent_low_delivery_risk_does_not_relax(self) -> None:
        slots = [
            _slot("HIGH-1", "VAC-04", 1120.0, 0.002, "N2", "AMS 5662",
                  "2026-12-06T13:00:00Z", "2026-12-06T15:00:00Z"),
        ]
        _, _, _, gate = self._build_gate(slots)
        window = _window("2026-12-06T00:00:00Z", "2026-12-07T00:00:00Z")
        now_s = window.start_epoch_s + 1.0  # almost full horizon remaining -> LOW risk
        receipt = gate.admit(
            _query(window, priority=ORDER_PRIORITY_URGENT),
            config_hash="cfg-1", version_seq=1, now_epoch_s=now_s,
        )
        self.assertEqual(receipt.status_code, STATUS_NO_SAFE_RELAXATION)
        self.assertEqual(receipt.admitted_candidates, ())
        self.assertFalse(receipt.decision.relaxed_allowed)

    def test_urgent_relaxation_blocked_by_insufficient_safety_margin(self) -> None:
        slots = [
            # leak 0.60 / limit 0.67 -> margin ~0.104 < floor 0.35
            _slot("HIGH-LEAKY", "VAC-04", 1120.0, 0.002, "N2", "AMS 5662",
                  "2026-12-06T13:00:00Z", "2026-12-06T15:00:00Z", leak=0.60),
        ]
        _, _, _, gate = self._build_gate(slots, min_safety_margin=0.35)
        window = _window("2026-12-06T00:00:00Z", "2026-12-06T12:00:00Z")
        now_s = window.end_epoch_s - 60.0
        receipt = gate.admit(
            _query(window, priority=ORDER_PRIORITY_URGENT),
            config_hash="cfg-1", version_seq=1, now_epoch_s=now_s,
        )
        self.assertEqual(receipt.status_code, STATUS_NO_SAFE_RELAXATION)
        self.assertEqual(receipt.decision.reject_reason_code, "PROCESS_SAFETY_MARGIN_INSUFFICIENT")

    def test_relaxed_candidate_in_leak_revocation_range_never_on_receipt(self) -> None:
        # Baseline leak above the limit: slot stays in the raw adjacent pool but
        # is excluded from the safe relaxed pool, so urgent relaxation is refused.
        slots = [
            _slot("HIGH-REVOKED", "VAC-04", 1120.0, 0.002, "N2", "AMS 5662",
                  "2026-12-06T13:00:00Z", "2026-12-06T15:00:00Z", leak=0.80),
        ]
        _, _, _, gate = self._build_gate(slots)
        window = _window("2026-12-06T00:00:00Z", "2026-12-06T12:00:00Z")
        now_s = window.end_epoch_s - 60.0
        receipt = gate.admit(
            _query(window, priority=ORDER_PRIORITY_URGENT),
            config_hash="cfg-1", version_seq=1, now_epoch_s=now_s,
        )
        self.assertEqual(receipt.status_code, STATUS_NO_SAFE_RELAXATION)
        self.assertEqual(receipt.relaxed_candidates, ())
        self.assertEqual(
            receipt.decision.reject_reason_code, "RELAXED_POOL_WITHIN_LEAK_REVOCATION_RANGE"
        )
        self.assertEqual(receipt.relaxed_pool_size, 0)

    def test_late_revocation_tombstone_drops_relaxed_candidate(self) -> None:
        # Slot passes the baseline leak check but a late incident tombstones it,
        # so it is removed before tiering and the active pool becomes empty.
        slots = [
            _slot("HIGH-TOMBSTONED", "VAC-04", 1120.0, 0.002, "N2", "AMS 5662",
                  "2026-12-06T13:00:00Z", "2026-12-06T15:00:00Z", leak=0.30),
        ]
        bm, rev, _, gate = self._build_gate(slots)
        rev.apply_incident(
            LeakRateIncident("INC-1", "VAC-04", 1.3,
                             "2026-12-06T13:00:00Z", "2026-12-06T15:00:00Z"),
            bm.active_slot_records(),
        )
        window = _window("2026-12-06T00:00:00Z", "2026-12-06T12:00:00Z")
        now_s = window.end_epoch_s - 60.0
        receipt = gate.admit(
            _query(window, priority=ORDER_PRIORITY_URGENT),
            config_hash="cfg-1", version_seq=1, now_epoch_s=now_s,
        )
        self.assertEqual(receipt.status_code, STATUS_NO_CANDIDATE_AVAILABLE)
        self.assertEqual(receipt.relaxed_candidates, ())
        self.assertEqual(receipt.revoked_filtered_count, 1)

    def test_idempotent_replay_does_not_create_second_receipt(self) -> None:
        slots = self._mid_band_slots()
        _, _, _, gate = self._build_gate(slots)
        window = _window()
        now_s = window.start_epoch_s + 100.0
        q = _query(window, idem="client-key-123")
        r1 = gate.admit(q, config_hash="cfg-1", version_seq=1, now_epoch_s=now_s)
        r2 = gate.admit(q, config_hash="cfg-1", version_seq=1, now_epoch_s=now_s)
        self.assertEqual(r1.receipt_id, r2.receipt_id)
        self.assertFalse(r1.replayed)
        self.assertTrue(r2.replayed)
        self.assertEqual(gate.receipt_count(), 1)
        self.assertEqual(gate.get_receipt("client-key-123").receipt_id, r1.receipt_id)

    def test_derived_idempotency_key_same_query_same_generation(self) -> None:
        slots = self._mid_band_slots()
        _, _, _, gate = self._build_gate(slots)
        window = _window()
        q1 = _query(window)
        q2 = _query(window)
        self.assertEqual(q1.idempotency_key("cfg-1"), q2.idempotency_key("cfg-1"))
        # A generation cutover changes the key so post-cutover adjudication is fresh
        self.assertNotEqual(q1.idempotency_key("cfg-1"), q2.idempotency_key("cfg-2"))

    def test_stale_generation_conflict_files_no_receipt(self) -> None:
        slots = self._mid_band_slots()
        bm, _, _, gate = self._build_gate(slots)
        window = _window()
        # Simulate a cutover: bitmap index advances to a new config_hash
        bm.invalidate_cache("cfg-2")
        receipt = gate.admit(
            _query(window), config_hash="cfg-1", version_seq=1,
            now_epoch_s=window.start_epoch_s + 1.0,
        )
        self.assertEqual(receipt.status_code, STATUS_STALE_GENERATION_CONFLICT)
        self.assertEqual(receipt.receipt_id, "ADM-CONFLICT")
        self.assertEqual(gate.receipt_count(), 0)

    def test_no_active_slots_returns_empty_status(self) -> None:
        bm = TempZoneBitmapIndexService("cfg-1")
        rev = LeakRateRevokerService(0.67)
        search = QuenchSlotSearchService(bitmap_index=bm, revoker=rev)
        gate = AdmissionGateService(bitmap_index=bm, revoker=rev, search_service=search)
        window = _window()
        receipt = gate.admit(
            _query(window), config_hash="cfg-1", version_seq=1,
            now_epoch_s=window.start_epoch_s + 1.0,
        )
        self.assertEqual(receipt.status_code, STATUS_NO_CANDIDATE_AVAILABLE)
        self.assertEqual(receipt.decision.reject_reason_code, "EMPTY_ACTIVE_POOL")

    def test_concurrent_identical_admissions_share_single_receipt(self) -> None:
        slots = self._mid_band_slots()
        _, _, _, gate = self._build_gate(slots)
        window = _window()
        now_s = window.start_epoch_s + 100.0
        q = _query(window, idem="concurrent-key")
        receipts: list = []
        errors: list = []

        def worker() -> None:
            try:
                receipts.append(
                    gate.admit(q, config_hash="cfg-1", version_seq=1, now_epoch_s=now_s)
                )
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(receipts), 8)
        self.assertEqual({r.receipt_id for r in receipts}, {receipts[0].receipt_id})
        self.assertEqual(gate.receipt_count(), 1)
        self.assertEqual(sum(1 for r in receipts if r.replayed), 7)

    def test_invalidate_registry_on_generation_cutover(self) -> None:
        slots = self._mid_band_slots()
        _, _, _, gate = self._build_gate(slots)
        window = _window()
        gate.admit(_query(window, idem="k1"), config_hash="cfg-1", version_seq=1,
                   now_epoch_s=window.start_epoch_s + 1.0)
        self.assertEqual(gate.receipt_count(), 1)
        dropped = gate.invalidate_registry()
        self.assertEqual(dropped, 1)
        self.assertEqual(gate.receipt_count(), 0)


if __name__ == "__main__":
    unittest.main()
