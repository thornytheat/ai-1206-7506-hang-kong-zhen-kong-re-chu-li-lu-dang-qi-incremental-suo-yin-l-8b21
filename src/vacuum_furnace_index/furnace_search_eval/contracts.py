"""Contracts for offline vacuum furnace retrieval evaluation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

STATUS_SCORED_HIT = "SCORED_HIT"
STATUS_EMPTY_RELEVANT_SET = "EMPTY_RELEVANT_SET"
STATUS_EMPTY_PREDICTIONS = "EMPTY_PREDICTIONS"
STATUS_ALL_NEGATIVE_BUCKET = "ALL_NEGATIVE_BUCKET"


@dataclass(frozen=True)
class EvalQueryCase:
    query_id: str
    relevant_ids: tuple[str, ...]
    predicted_ids: tuple[str, ...]


@dataclass(frozen=True)
class EvalQueryMetrics:
    query_id: str
    status_code: str
    mrr: float
    ndcg_at_k: float
    recall_at_k: float
    hit_count: int
    relevant_count: int
    predicted_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "status_code": self.status_code,
            "mrr": round(self.mrr, 6),
            "ndcg_at_k": round(self.ndcg_at_k, 6),
            "recall_at_k": round(self.recall_at_k, 6),
            "hit_count": self.hit_count,
            "relevant_count": self.relevant_count,
            "predicted_count": self.predicted_count,
        }


@dataclass(frozen=True)
class EvalBatchSummary:
    k: int
    total_queries: int
    evaluable_queries: int
    mean_mrr: float
    mean_ndcg_at_k: float
    mean_recall_at_k: float
    bucket_counts: dict[str, int]
    per_query: tuple[EvalQueryMetrics, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "k": self.k,
            "total_queries": self.total_queries,
            "evaluable_queries": self.evaluable_queries,
            "mean_mrr": round(self.mean_mrr, 6),
            "mean_ndcg_at_k": round(self.mean_ndcg_at_k, 6),
            "mean_recall_at_k": round(self.mean_recall_at_k, 6),
            "bucket_counts": dict(self.bucket_counts),
            "per_query": [q.to_dict() for q in self.per_query],
        }
