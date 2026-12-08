"""Welford online standardization and strictly masked batch-invariant furnace calibrator."""

from __future__ import annotations

import math
from decimal import Decimal, getcontext
from typing import Iterable, Sequence

from .contracts import (
    BatchScoreRequest,
    CalibratedCandidateScore,
    CandidateFeatureRow,
    RequestScoreResult,
    WelfordColumnSummary,
)

FEATURE_KEYS = (
    "thermal_match",
    "vacuum_margin",
    "fixture_utilization",
    "leak_safety_margin",
)


def decimal_reference_variance(values: Sequence[float]) -> tuple[float, float]:
    """High-precision 50-digit Decimal oracle for variance parity validation."""
    if not values:
        return 0.0, 0.0
    getcontext().prec = 50
    dec_vals = [Decimal(str(v)) for v in values]
    n = Decimal(len(dec_vals))
    mean_d = sum(dec_vals) / n
    var_d = sum((v - mean_d) ** 2 for v in dec_vals) / n
    return float(mean_d), float(var_d)


def welford_single_pass_zscore(
    values: Sequence[float],
    eps: float = 1e-8,
    feature_name: str = "feature",
) -> tuple[list[float], WelfordColumnSummary]:
    """Compute numerically stable z-scores under large offsets and zero-variance columns."""
    if eps <= 0.0 or not math.isfinite(eps):
        raise ValueError("eps must be positive finite")
    n = len(values)
    if n == 0:
        return [], WelfordColumnSummary(feature_name, 0.0, 0.0, math.sqrt(eps), True)

    mean = 0.0
    m2 = 0.0
    for idx, val in enumerate(values, 1):
        if not math.isfinite(val):
            raise ValueError(f"non-finite value in {feature_name}: {val}")
        delta = val - mean
        mean += delta / idx
        delta2 = val - mean
        m2 += delta * delta2

    variance = max(0.0, m2 / n)
    zero_var = variance <= 1e-18
    # Keep eps inside sqrt(variance + eps) to eliminate division-by-zero on constant features
    denom = math.sqrt(variance + eps)
    z_scores = [0.0 if zero_var else (val - mean) / denom for val in values]
    summary = WelfordColumnSummary(
        feature_name=feature_name,
        mean=mean,
        variance=variance,
        std=denom,
        zero_variance_clamped=zero_var,
    )
    return z_scores, summary


def shifted_softmax(logits: Sequence[float], temperature: float = 1.0) -> list[float]:
    if not logits:
        return []
    if temperature <= 0.0 or not math.isfinite(temperature):
        raise ValueError("temperature must be positive finite")
    scaled = [val / temperature for val in logits]
    peak = max(scaled)
    exps = [math.exp(val - peak) for val in scaled]
    total = sum(exps)
    if total <= 0.0 or not math.isfinite(total):
        uniform = 1.0 / len(logits)
        return [uniform] * len(logits)
    return [e / total for e in exps]


class ChargeFitCalibratorService:
    """Batch-invariant scorer isolating each request from batch padding and sibling items."""

    def __init__(
        self,
        feature_weights: dict[str, float] | None = None,
        temperature: float = 1.25,
        welford_eps: float = 1e-8,
    ) -> None:
        self.feature_weights = dict(
            feature_weights
            or {
                "thermal_match": 0.35,
                "vacuum_margin": 0.28,
                "fixture_utilization": 0.17,
                "leak_safety_margin": 0.20,
            }
        )
        self.temperature = max(1e-4, float(temperature))
        self.welford_eps = max(1e-12, float(welford_eps))

    def score_single_request(self, request: BatchScoreRequest) -> RequestScoreResult:
        # Strictly strip pad rows before computing any column statistics
        valid_rows: list[CandidateFeatureRow] = [row for row in request.rows if not row.is_pad]
        pad_count = len(request.rows) - len(valid_rows)
        if not valid_rows:
            return RequestScoreResult(
                request_id=request.request_id,
                valid_candidate_count=0,
                padded_ignored_count=pad_count,
                candidates=(),
                column_stats=(),
            )

        z_by_feature: dict[str, list[float]] = {}
        stats_list: list[WelfordColumnSummary] = []
        for feat in FEATURE_KEYS:
            col_vals = [float(getattr(row, feat)) for row in valid_rows]
            z_vals, col_summary = welford_single_pass_zscore(
                col_vals,
                eps=self.welford_eps,
                feature_name=feat,
            )
            z_by_feature[feat] = z_vals
            stats_list.append(col_summary)

        raw_utilities: list[float] = []
        for idx, row in enumerate(valid_rows):
            weighted_z = sum(
                float(self.feature_weights.get(feat, 0.0)) * z_by_feature[feat][idx]
                for feat in FEATURE_KEYS
            )
            raw_utilities.append(weighted_z + 2.5 * row.rrf_prior)

        probs = shifted_softmax(raw_utilities, temperature=self.temperature)
        scored: list[CalibratedCandidateScore] = []
        for idx, row in enumerate(valid_rows):
            z_map = {feat: z_by_feature[feat][idx] for feat in FEATURE_KEYS}
            scored.append(
                CalibratedCandidateScore(
                    slot_id=row.slot_id,
                    raw_utility=raw_utilities[idx],
                    calibrated_prob=probs[idx],
                    z_features=z_map,
                )
            )
        scored.sort(key=lambda c: (-c.calibrated_prob, -c.raw_utility, c.slot_id))
        return RequestScoreResult(
            request_id=request.request_id,
            valid_candidate_count=len(valid_rows),
            padded_ignored_count=pad_count,
            candidates=tuple(scored),
            column_stats=tuple(stats_list),
        )

    def score_batch(self, requests: Iterable[BatchScoreRequest]) -> list[RequestScoreResult]:
        # Per-request isolated evaluation guarantees batch=1 equals mixed-length padded batch=N
        return [self.score_single_request(req) for req in requests]
