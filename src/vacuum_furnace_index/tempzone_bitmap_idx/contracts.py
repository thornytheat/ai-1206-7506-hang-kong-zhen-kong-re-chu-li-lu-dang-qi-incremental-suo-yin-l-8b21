"""Contracts and bucket classifiers for hot-zone bitmap segments."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ..furnace_delta_stream.contracts import ChargeSlotDelta

HOT_ZONE_BANDS = (
    ("TZ_LOW_650_850", 200.0, 850.0),
    ("TZ_MID_850_1050", 850.0, 1050.0),
    ("TZ_HIGH_1050_1250", 1050.0, 1250.0),
    ("TZ_ULTRA_1250_1450", 1250.0, 2200.01),
)

VACUUM_LEVEL_TIERS = (
    ("VAC_ULTRA_HIGH", 0.01),
    ("VAC_HIGH", 0.1),
    ("VAC_MEDIUM", 1.0),
    ("VAC_LOW", 101325.0),
)


def classify_hot_zone_band(temp_c: float) -> str:
    for band_name, low, high in HOT_ZONE_BANDS:
        if low <= temp_c < high:
            return band_name
    return "TZ_ULTRA_1250_1450"


def classify_vacuum_tier(vacuum_pa: float) -> str:
    for tier_name, upper_pa in VACUUM_LEVEL_TIERS:
        if vacuum_pa <= upper_pa:
            return tier_name
    return "VAC_LOW"


@dataclass
class BitmapSegment:
    segment_id: str
    slot_ids: tuple[str, ...]
    slots_by_id: dict[str, ChargeSlotDelta]
    band_masks: dict[str, int] = field(default_factory=dict)
    vacuum_masks: dict[str, int] = field(default_factory=dict)
    gas_masks: dict[str, int] = field(default_factory=dict)
    alloy_masks: dict[str, int] = field(default_factory=dict)
    tombstone_mask: int = 0

    def active_mask(self) -> int:
        full_mask = (1 << len(self.slot_ids)) - 1
        return full_mask & ~self.tombstone_mask

    def active_count(self) -> int:
        return self.active_mask().bit_count()

    def iter_matching_ids(
        self,
        temp_band: str | None = None,
        vacuum_tier: str | None = None,
        quench_gas: str | None = None,
        canonical_alloy: str | None = None,
    ) -> list[str]:
        mask = self.active_mask()
        if temp_band:
            mask &= self.band_masks.get(temp_band, 0)
        if vacuum_tier:
            mask &= self.vacuum_masks.get(vacuum_tier, 0)
        if quench_gas:
            mask &= self.gas_masks.get(quench_gas, 0)
        if canonical_alloy:
            mask &= self.alloy_masks.get(canonical_alloy, 0)
        matched: list[str] = []
        idx = 0
        while mask:
            if mask & 1:
                matched.append(self.slot_ids[idx])
            mask >>= 1
            idx += 1
        return matched


@dataclass(frozen=True)
class BitmapQueryResult:
    slot_ids: tuple[str, ...]
    config_hash: str
    cache_hit: bool
    segment_count: int
    total_active_slots: int


@dataclass(frozen=True)
class SegmentMergeReport:
    merged_segment_id: str
    source_segment_count: int
    retained_slots: int
    purged_tombstones: int
    config_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "merged_segment_id": self.merged_segment_id,
            "source_segment_count": self.source_segment_count,
            "retained_slots": self.retained_slots,
            "purged_tombstones": self.purged_tombstones,
            "config_hash": self.config_hash,
        }
