"""Unit tests for leakrate_revoker."""

import unittest

from vacuum_furnace_index.furnace_delta_stream import parse_utc_timestamp
from vacuum_furnace_index.furnace_delta_stream.contracts import ChargeSlotDelta
from vacuum_furnace_index.leakrate_revoker import (
    LeakRateIncident,
    LeakRateRevokerService,
    half_open_windows_overlap,
)


def _slot(slot_id: str, furnace_id: str, start_utc: str, end_utc: str, leak: float = 0.2) -> ChargeSlotDelta:
    s_iso, s_ep = parse_utc_timestamp(start_utc)
    e_iso, e_ep = parse_utc_timestamp(end_utc)
    return ChargeSlotDelta(
        slot_id=slot_id,
        furnace_id=furnace_id,
        delta_seq=1,
        canonical_alloy="AMS 5662",
        canonical_process="HP_GAS_QUENCH",
        raw_alloy="GH4169",
        raw_process="HP_GAS_QUENCH",
        hot_zone_temp_c=980.0,
        ultimate_vacuum_pa=0.01,
        quench_gas="N2",
        fixture_type="VERTICAL_RACK",
        start_utc=s_iso,
        end_utc=e_iso,
        start_epoch_s=s_ep,
        end_epoch_s=e_ep,
        leak_rate_pa_per_h=leak,
    )


class TestLeakRateRevoker(unittest.TestCase):
    def test_half_open_adjacent_charge_cycles_preserved(self) -> None:
        revoker = LeakRateRevokerService(max_leak_rate_pa_per_h=0.67)
        slots = [
            _slot("C-0600-0800", "VAC-01", "2026-12-06T06:00:00Z", "2026-12-06T08:00:00Z"),
            _slot("C-0800-1000", "VAC-01", "2026-12-06T08:00:00Z", "2026-12-06T10:00:00Z"),
            _slot("C-1000-1200", "VAC-01", "2026-12-06T10:00:00Z", "2026-12-06T12:00:00Z"),
        ]
        incident = LeakRateIncident(
            incident_id="INC-1",
            furnace_id="VAC-01",
            measured_leak_pa_per_h=1.35,
            window_start_utc="2026-12-06T08:00:00Z",
            window_end_utc="2026-12-06T10:00:00Z",
        )
        outcome = revoker.apply_incident(incident, slots)
        self.assertTrue(outcome.threshold_breached)
        self.assertEqual(outcome.revoked_slot_ids, ("C-0800-1000",))
        self.assertEqual(set(outcome.preserved_adjacent_slot_ids), {"C-0600-0800", "C-1000-1200"})
        self.assertFalse(revoker.is_revoked("C-0600-0800"))
        self.assertFalse(revoker.is_revoked("C-1000-1200"))

    def test_timezone_offset_incident_matches_utc_slot(self) -> None:
        revoker = LeakRateRevokerService(max_leak_rate_pa_per_h=0.67)
        slots = [_slot("C-UTC-0900", "VAC-03", "2026-12-06T09:00:00Z", "2026-12-06T12:00:00Z")]
        incident = LeakRateIncident(
            incident_id="INC-TZ",
            furnace_id="VAC-03",
            measured_leak_pa_per_h=0.92,
            window_start_utc="2026-12-06T17:00:00+08:00",
            window_end_utc="2026-12-06T19:00:00+08:00",
        )
        outcome = revoker.apply_incident(incident, slots)
        self.assertEqual(outcome.revoked_slot_ids, ("C-UTC-0900",))

    def test_below_threshold_leak_does_not_revoke(self) -> None:
        revoker = LeakRateRevokerService(max_leak_rate_pa_per_h=0.67)
        slots = [_slot("C1", "VAC-01", "2026-12-06T08:00:00Z", "2026-12-06T10:00:00Z")]
        incident = LeakRateIncident(
            incident_id="INC-OK",
            furnace_id="VAC-01",
            measured_leak_pa_per_h=0.55,
            window_start_utc="2026-12-06T08:00:00Z",
            window_end_utc="2026-12-06T10:00:00Z",
        )
        outcome = revoker.apply_incident(incident, slots)
        self.assertFalse(outcome.threshold_breached)
        self.assertEqual(outcome.status_code, "WITHIN_LEAK_THRESHOLD")
        self.assertEqual(revoker.revoked_slot_ids(), ())

    def test_snapshot_capture_and_rollback_restore(self) -> None:
        revoker = LeakRateRevokerService(max_leak_rate_pa_per_h=0.67)
        slots = [
            _slot("S1", "VAC-01", "2026-12-06T08:00:00Z", "2026-12-06T10:00:00Z"),
            _slot("S2", "VAC-01", "2026-12-06T10:00:00Z", "2026-12-06T12:00:00Z"),
        ]
        snap = revoker.capture_snapshot("GEN-1")
        revoker.apply_incident(
            LeakRateIncident("INC-FALSE", "VAC-01", 2.0, "2026-12-06T08:00:00Z", "2026-12-06T11:00:00Z"),
            slots,
        )
        self.assertEqual(revoker.revoked_slot_ids(), ("S1", "S2"))
        revoker.restore_snapshot(snap.snapshot_id)
        self.assertEqual(revoker.revoked_slot_ids(), ())
        self.assertEqual(len(revoker.filter_active_slots(slots)), 2)

    def test_self_slot_leak_violation_revocation(self) -> None:
        revoker = LeakRateRevokerService(max_leak_rate_pa_per_h=0.67)
        slots = [
            _slot("CLEAN", "VAC-02", "2026-12-06T08:00:00Z", "2026-12-06T10:00:00Z", leak=0.3),
            _slot("LEAKY", "VAC-02", "2026-12-06T10:00:00Z", "2026-12-06T12:00:00Z", leak=0.88),
        ]
        flagged = revoker.revoke_slot_leak_violations(slots)
        self.assertEqual(flagged, ["LEAKY"])
        self.assertEqual([s.slot_id for s in revoker.filter_active_slots(slots)], ["CLEAN"])

    def test_invalid_half_open_window_raises(self) -> None:
        with self.assertRaises(ValueError):
            half_open_windows_overlap(100.0, 100.0, 90.0, 110.0)
        revoker = LeakRateRevokerService()
        with self.assertRaises(ValueError):
            revoker.apply_leak_incident if hasattr(revoker, "apply_leak_incident") else revoker.apply_incident(
                LeakRateIncident("BAD", "VAC-01", 1.0, "2026-12-06T10:00:00Z", "2026-12-06T09:00:00Z"),
                [],
            )
