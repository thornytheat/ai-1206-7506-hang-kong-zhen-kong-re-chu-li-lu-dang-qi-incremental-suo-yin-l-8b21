"""Contracts for multi-signal RRF quench slot retrieval."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class QuenchSearchQuery:
    target_temp_c: float
    required_vacuum_pa: float
    quench_gas: str
    canonical_alloy: str
    canonical_process: str = ""
    fixture_type: str = ""
    top_k: int = 10
    hotzone_scale: float = 1.0
    sparse_scale: float = 1.0

    def signature(self) -> str:
        payload = {
            "target_temp_c": round(self.target_temp_c, 4),
            "required_vacuum_pa": round(self.required_vacuum_pa, 8),
            "quench_gas": self.quench_gas,
            "canonical_alloy": self.canonical_alloy,
            "canonical_process": self.canonical_process,
            "fixture_type": self.fixture_type,
            "top_k": self.top_k,
        }
        return hashlib.sha256(json.dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class QuenchSearchCandidate:
    slot_id: str
    furnace_id: str
    hotzone_raw_score: float
    sparse_raw_score: float
    hotzone_rank: int
    sparse_rank: int
    ips_weight: float
    rrf_score: float
    thermal_match_feat: float
    vacuum_margin_feat: float
    fixture_util_feat: float
    leak_safety_feat: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "furnace_id": self.furnace_id,
            "hotzone_raw_score": round(self.hotzone_raw_score, 6),
            "sparse_raw_score": round(self.sparse_raw_score, 6),
            "hotzone_rank": self.hotzone_rank,
            "sparse_rank": self.sparse_rank,
            "ips_weight": round(self.ips_weight, 6),
            "rrf_score": round(self.rrf_score, 8),
        }


@dataclass(frozen=True)
class QuenchSearchResponse:
    candidates: tuple[QuenchSearchCandidate, ...]
    config_hash: str
    cache_hit: bool
    bitmap_prefilter_count: int
    revoked_filtered_count: int
