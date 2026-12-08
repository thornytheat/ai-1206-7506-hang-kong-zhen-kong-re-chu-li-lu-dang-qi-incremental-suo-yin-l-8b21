"""Contracts for batch-invariant Welford candidate scoring."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class CandidateFeatureRow:
    slot_id: str
    thermal_match: float
    vacuum_margin: float
    fixture_utilization: float
    leak_safety_margin: float
    rrf_prior: float = 0.0
    is_pad: bool = False


@dataclass(frozen=True)
class BatchScoreRequest:
    request_id: str
    rows: tuple[CandidateFeatureRow, ...]


@dataclass(frozen=True)
class WelfordColumnSummary:
    feature_name: str
    mean: float
    variance: float
    std: float
    zero_variance_clamped: bool


@dataclass(frozen=True)
class CalibratedCandidateScore:
    slot_id: str
    raw_utility: float
    calibrated_prob: float
    z_features: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "raw_utility": round(self.raw_utility, 8),
            "calibrated_prob": round(self.calibrated_prob, 8),
            "z_features": {k: round(v, 8) for k, v in self.z_features.items()},
        }


@dataclass(frozen=True)
class RequestScoreResult:
    request_id: str
    valid_candidate_count: int
    padded_ignored_count: int
    candidates: tuple[CalibratedCandidateScore, ...]
    column_stats: tuple[WelfordColumnSummary, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "valid_candidate_count": self.valid_candidate_count,
            "padded_ignored_count": self.padded_ignored_count,
            "candidates": [c.to_dict() for c in self.candidates],
        }
