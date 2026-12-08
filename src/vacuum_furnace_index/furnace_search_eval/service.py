"""Offline evaluation service safely accounting for empty relevant/prediction/all-negative buckets."""

from __future__ import annotations

import math
from typing import Any, Iterable

from .contracts import (
    STATUS_ALL_NEGATIVE_BUCKET,
    STATUS_EMPTY_PREDICTIONS,
    STATUS_EMPTY_RELEVANT_SET,
    STATUS_SCORED_HIT,
    EvalBatchSummary,
    EvalQueryCase,
    EvalQueryMetrics,
)


def _dedupe_preserving_order(items: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        text = str(item).strip()
        if text and text not in seen:
            seen.add(text)
            out.append(text)
    return out


class FurnaceSearchEvalService:
    """Computes MRR, NDCG@k, and Recall@k without zero-division or negative-bucket inflation."""

    def __init__(self, k: int = 5) -> None:
        if k < 1:
            raise ValueError("k must be >= 1")
        self.k = int(k)

    def evaluate_single(self, case: EvalQueryCase, k: int | None = None) -> EvalQueryMetrics:
        cutoff = max(1, int(k if k is not None else self.k))
        rel_set = set(_dedupe_preserving_order(case.relevant_ids))
        preds = _dedupe_preserving_order(case.predicted_ids)[:cutoff]

        if not rel_set:
            return EvalQueryMetrics(
                query_id=case.query_id,
                status_code=STATUS_EMPTY_RELEVANT_SET,
                mrr=0.0,
                ndcg_at_k=0.0,
                recall_at_k=0.0,
                hit_count=0,
                relevant_count=0,
                predicted_count=len(preds),
            )

        if not preds:
            return EvalQueryMetrics(
                query_id=case.query_id,
                status_code=STATUS_EMPTY_PREDICTIONS,
                mrr=0.0,
                ndcg_at_k=0.0,
                recall_at_k=0.0,
                hit_count=0,
                relevant_count=len(rel_set),
                predicted_count=0,
            )

        first_hit_rank: int | None = None
        dcg = 0.0
        hits = 0
        for rank, slot_id in enumerate(preds, 1):
            if slot_id in rel_set:
                hits += 1
                if first_hit_rank is None:
                    first_hit_rank = rank
                dcg += 1.0 / math.log2(rank + 1.0)

        if hits == 0:
            return EvalQueryMetrics(
                query_id=case.query_id,
                status_code=STATUS_ALL_NEGATIVE_BUCKET,
                mrr=0.0,
                ndcg_at_k=0.0,
                recall_at_k=0.0,
                hit_count=0,
                relevant_count=len(rel_set),
                predicted_count=len(preds),
            )

        ideal_hits = min(len(rel_set), cutoff)
        idcg = sum(1.0 / math.log2(r + 1.0) for r in range(1, ideal_hits + 1))
        ndcg = dcg / idcg if idcg > 0.0 else 0.0
        mrr = 1.0 / first_hit_rank if first_hit_rank is not None else 0.0
        recall = hits / len(rel_set)

        return EvalQueryMetrics(
            query_id=case.query_id,
            status_code=STATUS_SCORED_HIT,
            mrr=mrr,
            ndcg_at_k=ndcg,
            recall_at_k=recall,
            hit_count=hits,
            relevant_count=len(rel_set),
            predicted_count=len(preds),
        )

    def evaluate_batch(
        self,
        cases: Iterable[EvalQueryCase | dict[str, Any]],
        k: int | None = None,
    ) -> EvalBatchSummary:
        cutoff = max(1, int(k if k is not None else self.k))
        bucket_counts: dict[str, int] = {
            STATUS_SCORED_HIT: 0,
            STATUS_EMPTY_RELEVANT_SET: 0,
            STATUS_EMPTY_PREDICTIONS: 0,
            STATUS_ALL_NEGATIVE_BUCKET: 0,
        }
        per_query: list[EvalQueryMetrics] = []
        mrr_sum = 0.0
        ndcg_sum = 0.0
        recall_sum = 0.0
        evaluable = 0

        for raw in cases:
            if isinstance(raw, EvalQueryCase):
                case = raw
            else:
                case = EvalQueryCase(
                    query_id=str(raw.get("query_id", "")),
                    relevant_ids=tuple(raw.get("relevant_ids", ())),
                    predicted_ids=tuple(raw.get("predicted_ids", ())),
                )
            metric = self.evaluate_single(case, k=cutoff)
            per_query.append(metric)
            bucket_counts[metric.status_code] = bucket_counts.get(metric.status_code, 0) + 1
            if metric.status_code != STATUS_EMPTY_RELEVANT_SET:
                evaluable += 1
                mrr_sum += metric.mrr
                ndcg_sum += metric.ndcg_at_k
                recall_sum += metric.recall_at_k

        denom = evaluable if evaluable > 0 else 1
        return EvalBatchSummary(
            k=cutoff,
            total_queries=len(per_query),
            evaluable_queries=evaluable,
            mean_mrr=0.0 if evaluable == 0 else mrr_sum / denom,
            mean_ndcg_at_k=0.0 if evaluable == 0 else ndcg_sum / denom,
            mean_recall_at_k=0.0 if evaluable == 0 else recall_sum / denom,
            bucket_counts=bucket_counts,
            per_query=tuple(per_query),
        )
