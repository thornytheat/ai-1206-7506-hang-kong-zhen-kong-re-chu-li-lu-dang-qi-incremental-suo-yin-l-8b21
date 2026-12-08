"""Contracts for generation transition, DAG validation, and cache invalidation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

DEFAULT_STAGE_DAG: dict[str, tuple[str, ...]] = {
    "furnace_delta_stream": (),
    "tempzone_bitmap_idx": ("furnace_delta_stream",),
    "leakrate_revoker": ("furnace_delta_stream",),
    "quench_slot_search": ("tempzone_bitmap_idx", "leakrate_revoker"),
    "charge_fit_calibrator": ("quench_slot_search",),
    "vac_publish_ledger": ("furnace_gen_vault",),
    "furnace_gen_vault": ("tempzone_bitmap_idx", "leakrate_revoker"),
}


class StageDagValidationError(ValueError):
    """Raised when a stage graph contains a dependency cycle."""


@dataclass(frozen=True)
class GenerationTransitionResult:
    accepted: bool
    status_code: str
    version_seq: int
    gen_label: str
    config_hash: str
    active_slots: tuple[str, ...]
    revoked_slots: tuple[str, ...]
    invalidated_caches: dict[str, int]
    wal_degraded: bool
    wal_degrade_code: str
    ledger_tail_hash: str
    message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "status_code": self.status_code,
            "version_seq": self.version_seq,
            "gen_label": self.gen_label,
            "config_hash": self.config_hash,
            "active_slots": list(self.active_slots),
            "revoked_slots": list(self.revoked_slots),
            "invalidated_caches": self.invalidated_caches,
            "wal_degraded": self.wal_degraded,
            "wal_degrade_code": self.wal_degrade_code,
            "ledger_tail_hash": self.ledger_tail_hash,
            "message": self.message,
        }
