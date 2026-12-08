"""Batch-invariant candidate furnace scoring with Welford normalization and temperature calibration."""

from .contracts import (
    BatchScoreRequest,
    CalibratedCandidateScore,
    CandidateFeatureRow,
    RequestScoreResult,
    WelfordColumnSummary,
)
from .service import (
    ChargeFitCalibratorService,
    decimal_reference_variance,
    shifted_softmax,
    welford_single_pass_zscore,
)

__all__ = [
    "BatchScoreRequest",
    "CalibratedCandidateScore",
    "CandidateFeatureRow",
    "ChargeFitCalibratorService",
    "RequestScoreResult",
    "WelfordColumnSummary",
    "decimal_reference_variance",
    "shifted_softmax",
    "welford_single_pass_zscore",
]
