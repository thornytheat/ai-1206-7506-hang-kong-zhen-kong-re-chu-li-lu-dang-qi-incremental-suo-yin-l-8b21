"""Data contracts for furnace charge-lot delta ingestion."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

ALLOWED_QUENCH_GASES = frozenset({"N2", "Ar", "He"})
MIN_HOT_ZONE_TEMP_C = 200.0
MAX_HOT_ZONE_TEMP_C = 2200.0
MIN_VACUUM_PA = 1e-6
MAX_VACUUM_PA = 101325.0


@dataclass(frozen=True)
class ChargeSlotDelta:
    slot_id: str
    furnace_id: str
    delta_seq: int
    canonical_alloy: str
    canonical_process: str
    raw_alloy: str
    raw_process: str
    hot_zone_temp_c: float
    ultimate_vacuum_pa: float
    quench_gas: str
    fixture_type: str
    start_utc: str
    end_utc: str
    start_epoch_s: float
    end_epoch_s: float
    leak_rate_pa_per_h: float
    exposure_pos: int = 1
    fixture_fill_ratio: float = 0.75

    def payload_fingerprint(self) -> str:
        canonical_obj = {
            "slot_id": self.slot_id,
            "furnace_id": self.furnace_id,
            "delta_seq": self.delta_seq,
            "canonical_alloy": self.canonical_alloy,
            "canonical_process": self.canonical_process,
            "hot_zone_temp_c": round(self.hot_zone_temp_c, 6),
            "ultimate_vacuum_pa": round(self.ultimate_vacuum_pa, 9),
            "quench_gas": self.quench_gas,
            "fixture_type": self.fixture_type,
            "start_utc": self.start_utc,
            "end_utc": self.end_utc,
            "leak_rate_pa_per_h": round(self.leak_rate_pa_per_h, 6),
        }
        return hashlib.sha256(json.dumps(canonical_obj, sort_keys=True).encode("utf-8")).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "furnace_id": self.furnace_id,
            "delta_seq": self.delta_seq,
            "canonical_alloy": self.canonical_alloy,
            "canonical_process": self.canonical_process,
            "raw_alloy": self.raw_alloy,
            "raw_process": self.raw_process,
            "hot_zone_temp_c": self.hot_zone_temp_c,
            "ultimate_vacuum_pa": self.ultimate_vacuum_pa,
            "quench_gas": self.quench_gas,
            "fixture_type": self.fixture_type,
            "start_utc": self.start_utc,
            "end_utc": self.end_utc,
            "start_epoch_s": self.start_epoch_s,
            "end_epoch_s": self.end_epoch_s,
            "leak_rate_pa_per_h": self.leak_rate_pa_per_h,
            "exposure_pos": self.exposure_pos,
            "fixture_fill_ratio": self.fixture_fill_ratio,
        }


@dataclass(frozen=True)
class RejectedDeltaRecord:
    slot_id: str
    delta_seq: int
    reason_code: str
    detail: str
    raw_record: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class DeltaIngestOutcome:
    accepted: tuple[ChargeSlotDelta, ...]
    rejected: tuple[RejectedDeltaRecord, ...]
    duplicate_skipped: int
    canonical_alloy_classes: dict[str, str]
    canonical_process_classes: dict[str, str]


class AlloyProcessEquivalenceRegistry:
    """Order-independent Disjoint-Set equivalence folder for alloys and processes."""

    def __init__(self) -> None:
        self._parent: dict[str, str] = {}
        self._display_by_norm: dict[str, str] = {}

    @staticmethod
    def normalize_token(raw: str) -> str:
        cleaned = " ".join(str(raw).strip().split())
        return cleaned.upper()

    def register_token(self, raw: str) -> str:
        norm = self.normalize_token(raw)
        if not norm:
            return ""
        if norm not in self._parent:
            self._parent[norm] = norm
            self._display_by_norm[norm] = norm
        return norm

    def find_root(self, norm: str) -> str:
        if norm not in self._parent:
            self._parent[norm] = norm
            self._display_by_norm[norm] = norm
            return norm
        root = norm
        while self._parent[root] != root:
            root = self._parent[root]
        cur = norm
        while cur != root:
            nxt = self._parent[cur]
            self._parent[cur] = root
            cur = nxt
        return root

    def merge_pair(self, left: str, right: str) -> str:
        n_left = self.register_token(left)
        n_right = self.register_token(right)
        if not n_left:
            return self.canonical_of(right)
        if not n_right:
            return self.canonical_of(left)
        r_left = self.find_root(n_left)
        r_right = self.find_root(n_right)
        if r_left == r_right:
            return r_left
        # Always elect lexicographically smallest normalized key so merge order never affects root
        chosen, dropped = (r_left, r_right) if r_left < r_right else (r_right, r_left)
        self._parent[dropped] = chosen
        return chosen

    def merge_group(self, members: list[str] | tuple[str, ...]) -> str:
        ordered = sorted({self.register_token(m) for m in members if self.normalize_token(m)})
        if not ordered:
            return ""
        anchor = ordered[0]
        for item in ordered[1:]:
            anchor = self.merge_pair(anchor, item)
        return anchor

    def canonical_of(self, raw: str) -> str:
        norm = self.normalize_token(raw)
        if not norm:
            return ""
        return self.find_root(norm)

    def export_mapping(self) -> dict[str, str]:
        return {key: self.find_root(key) for key in sorted(self._parent)}
