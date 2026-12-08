"""Offline retrieval evaluation (MRR, NDCG@k, Recall@k) with safe empty-set accounting."""

from .contracts import (
    STATUS_ALL_NEGATIVE_BUCKET,
    STATUS_EMPTY_PREDICTIONS,
    STATUS_EMPTY_RELEVANT_SET,
    STATUS_SCORED_HIT,
    EvalBatchSummary,
    EvalQueryCase,
    EvalQueryMetrics,
)
from .service import FurnaceSearchEvalService

__all__ = [
    "EvalBatchSummary",
    "EvalQueryCase",
    "EvalQueryMetrics",
    "FurnaceSearchEvalService",
    "STATUS_ALL_NEGATIVE_BUCKET",
    "STATUS_EMPTY_PREDICTIONS",
    "STATUS_EMPTY_RELEVANT_SET",
    "STATUS_SCORED_HIT",
]
