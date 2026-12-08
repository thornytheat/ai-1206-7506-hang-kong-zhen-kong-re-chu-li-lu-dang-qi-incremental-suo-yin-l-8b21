"""Contracts for pressure-rise leak-rate revocation tombstones."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class LeakRateIncident:
    incident_id: str
    furnace_id: str
    measured_leak_pa_per_h: float
    window_start_utc: str
    window_end_utc: str
    reason: str = "pressure_rise_exceeded"


@dataclass(frozen=True)
class RevocationTombstone:
    slot_id: str
    furnace_id: str
    incident_id: str
    measured_leak_pa_per_h: float
    threshold_pa_per_h: float
    start_utc: str
    end_utc: str
    reason: str


@dataclass(frozen=True)
class RevocationSnapshot:
    snapshot_id: str
    gen_label: str
    revoked_tombstones: dict[str, RevocationTombstone] = field(default_factory=dict)


@dataclass(frozen=True)
class RevocationOutcome:
    incident_id: str
    threshold_breached: bool
    revoked_slot_ids: tuple[str, ...]
    preserved_adjacent_slot_ids: tuple[str, ...]
    total_active_tombstones: int
    status_code: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "incident_id": self.incident_id,
            "threshold_breached": self.threshold_breached,
            "revoked_slot_ids": list(self.revoked_slot_ids),
            "preserved_adjacent_slot_ids": list(self.preserved_adjacent_slot_ids),
            "total_active_tombstones": self.total_active_tombstones,
            "status_code": self.status_code,
        }
