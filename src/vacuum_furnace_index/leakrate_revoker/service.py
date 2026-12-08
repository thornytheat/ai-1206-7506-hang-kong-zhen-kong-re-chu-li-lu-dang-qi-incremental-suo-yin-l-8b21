"""Service implementing UTC half-open window leak-rate revocation and snapshot rollback."""

from __future__ import annotations

import math
from typing import Iterable

from ..furnace_delta_stream import ChargeSlotDelta, parse_utc_timestamp
from .contracts import (
    LeakRateIncident,
    RevocationOutcome,
    RevocationSnapshot,
    RevocationTombstone,
)


def half_open_windows_overlap(start_a: float, end_a: float, start_b: float, end_b: float) -> bool:
    """Strict half-open [start, end) overlap check so boundary-touching cycles stay isolated."""
    if start_a >= end_a or start_b >= end_b:
        raise ValueError("half-open window requires start < end")
    return start_a < end_b and start_b < end_a


class LeakRateRevokerService:
    """Maintains leak-rate revocation tombstones and reversible snapshots."""

    def __init__(self, max_leak_rate_pa_per_h: float = 0.67) -> None:
        if not math.isfinite(max_leak_rate_pa_per_h) or max_leak_rate_pa_per_h <= 0.0:
            raise ValueError("max_leak_rate_pa_per_h must be positive finite")
        self.max_leak_rate_pa_per_h = float(max_leak_rate_pa_per_h)
        self._tombstones: dict[str, RevocationTombstone] = {}
        self._snapshots: dict[str, RevocationSnapshot] = {}
        self._snapshot_seq = 0

    def update_threshold(self, max_leak_rate_pa_per_h: float) -> None:
        if not math.isfinite(max_leak_rate_pa_per_h) or max_leak_rate_pa_per_h <= 0.0:
            raise ValueError("max_leak_rate_pa_per_h must be positive finite")
        self.max_leak_rate_pa_per_h = float(max_leak_rate_pa_per_h)

    def capture_snapshot(self, gen_label: str) -> RevocationSnapshot:
        self._snapshot_seq += 1
        snap_id = f"REVSNAP-{self._snapshot_seq:04d}"
        snap = RevocationSnapshot(
            snapshot_id=snap_id,
            gen_label=gen_label,
            revoked_tombstones=dict(self._tombstones),
        )
        self._snapshots[snap_id] = snap
        return snap

    def restore_snapshot(self, snapshot_id: str) -> RevocationSnapshot:
        if snapshot_id not in self._snapshots:
            raise KeyError(f"unknown revocation snapshot: {snapshot_id}")
        snap = self._snapshots[snapshot_id]
        self._tombstones = dict(snap.revoked_tombstones)
        return snap

    def apply_incident(
        self,
        incident: LeakRateIncident,
        slots: Iterable[ChargeSlotDelta],
    ) -> RevocationOutcome:
        if not math.isfinite(incident.measured_leak_pa_per_h) or incident.measured_leak_pa_per_h < 0.0:
            raise ValueError(f"invalid measured_leak_pa_per_h={incident.measured_leak_pa_per_h}")
        inc_start_utc, inc_start_s = parse_utc_timestamp(incident.window_start_utc)
        inc_end_utc, inc_end_s = parse_utc_timestamp(incident.window_end_utc)
        if inc_start_s >= inc_end_s:
            raise ValueError(f"invalid incident half-open window [{inc_start_utc}, {inc_end_utc})")

        furnace_norm = incident.furnace_id.strip().upper()
        breached = incident.measured_leak_pa_per_h > self.max_leak_rate_pa_per_h
        if not breached:
            return RevocationOutcome(
                incident_id=incident.incident_id,
                threshold_breached=False,
                revoked_slot_ids=(),
                preserved_adjacent_slot_ids=(),
                total_active_tombstones=len(self._tombstones),
                status_code="WITHIN_LEAK_THRESHOLD",
            )

        revoked_now: list[str] = []
        preserved_adj: list[str] = []
        for slot in sorted(slots, key=lambda s: s.slot_id):
            if slot.furnace_id.strip().upper() != furnace_norm:
                continue
            if half_open_windows_overlap(slot.start_epoch_s, slot.end_epoch_s, inc_start_s, inc_end_s):
                self._tombstones[slot.slot_id] = RevocationTombstone(
                    slot_id=slot.slot_id,
                    furnace_id=furnace_norm,
                    incident_id=incident.incident_id,
                    measured_leak_pa_per_h=incident.measured_leak_pa_per_h,
                    threshold_pa_per_h=self.max_leak_rate_pa_per_h,
                    start_utc=slot.start_utc,
                    end_utc=slot.end_utc,
                    reason=incident.reason,
                )
                revoked_now.append(slot.slot_id)
            elif slot.end_epoch_s == inc_start_s or slot.start_epoch_s == inc_end_s:
                preserved_adj.append(slot.slot_id)

        return RevocationOutcome(
            incident_id=incident.incident_id,
            threshold_breached=True,
            revoked_slot_ids=tuple(revoked_now),
            preserved_adjacent_slot_ids=tuple(preserved_adj),
            total_active_tombstones=len(self._tombstones),
            status_code="REVOKED_OVERLAPPING_SLOTS" if revoked_now else "NO_MATCHING_SLOTS_IN_WINDOW",
        )

    def revoke_slot_leak_violations(self, slots: Iterable[ChargeSlotDelta]) -> list[str]:
        """Auto-revoke individual slots whose baseline leak_rate_pa_per_h exceeds limit."""
        flagged: list[str] = []
        for slot in sorted(slots, key=lambda s: s.slot_id):
            if slot.leak_rate_pa_per_h > self.max_leak_rate_pa_per_h:
                self._tombstones[slot.slot_id] = RevocationTombstone(
                    slot_id=slot.slot_id,
                    furnace_id=slot.furnace_id,
                    incident_id=f"SELF-{slot.slot_id}",
                    measured_leak_pa_per_h=slot.leak_rate_pa_per_h,
                    threshold_pa_per_h=self.max_leak_rate_pa_per_h,
                    start_utc=slot.start_utc,
                    end_utc=slot.end_utc,
                    reason="slot_leak_rate_exceeded",
                )
                flagged.append(slot.slot_id)
        return flagged

    def clear_slot_tombstones(self, slot_ids: Iterable[str]) -> int:
        removed = 0
        for sid in slot_ids:
            if sid in self._tombstones:
                del self._tombstones[sid]
                removed += 1
        return removed

    def active_tombstones(self) -> dict[str, RevocationTombstone]:
        return dict(self._tombstones)

    def revoked_slot_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._tombstones))

    def is_revoked(self, slot_id: str) -> bool:
        return slot_id in self._tombstones

    def filter_active_slots(self, slots: Iterable[ChargeSlotDelta]) -> list[ChargeSlotDelta]:
        return [slot for slot in slots if slot.slot_id not in self._tombstones]
