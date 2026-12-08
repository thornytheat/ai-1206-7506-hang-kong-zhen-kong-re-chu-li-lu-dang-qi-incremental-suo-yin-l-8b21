"""Unit tests for furnace_search_eval."""

import unittest

from vacuum_furnace_index.furnace_search_eval import (
    STATUS_ALL_NEGATIVE_BUCKET,
    STATUS_EMPTY_PREDICTIONS,
    STATUS_EMPTY_RELEVANT_SET,
    STATUS_SCORED_HIT,
    EvalQueryCase,
    FurnaceSearchEvalService,
)


class TestFurnaceSearchEval(unittest.TestCase):
    def test_empty_relevant_empty_pred_and_all_negative_buckets(self) -> None:
        svc = FurnaceSearchEvalService(k=5)
        cases = [
            EvalQueryCase("Q-HIT", ("S1", "S2"), ("S2", "S3", "S1")),
            EvalQueryCase("Q-EMPTY-REL", (), ("S1", "S2")),
            EvalQueryCase("Q-EMPTY-PRED", ("S1",), ()),
            EvalQueryCase("Q-ALL-NEG", ("S4",), ("S1", "S2", "S3")),
        ]
        summary = svc.evaluate_batch(cases)
        self.assertEqual(summary.total_queries, 4)
        self.assertEqual(summary.evaluable_queries, 3)
        self.assertEqual(summary.bucket_counts[STATUS_SCORED_HIT], 1)
        self.assertEqual(summary.bucket_counts[STATUS_EMPTY_RELEVANT_SET], 1)
        self.assertEqual(summary.bucket_counts[STATUS_EMPTY_PREDICTIONS], 1)
        self.assertEqual(summary.bucket_counts[STATUS_ALL_NEGATIVE_BUCKET], 1)
        # Q-HIT MRR=1.0, Recall=1.0; Q-EMPTY-PRED=0; Q-ALL-NEG=0 => mean over 3 evaluable = 1/3
        self.assertAlmostEqual(summary.mean_mrr, 1.0 / 3.0, places=6)
        self.assertAlmostEqual(summary.mean_recall_at_k, 1.0 / 3.0, places=6)

    def test_all_empty_relevant_batch_returns_zero_without_div0(self) -> None:
        svc = FurnaceSearchEvalService(k=3)
        summary = svc.evaluate_batch([EvalQueryCase("Q1", (), ("S1",)), EvalQueryCase("Q2", (), ())])
        self.assertEqual(summary.evaluable_queries, 0)
        self.assertEqual(summary.mean_mrr, 0.0)
        self.assertEqual(summary.mean_ndcg_at_k, 0.0)
        self.assertEqual(summary.mean_recall_at_k, 0.0)

    def test_ndcg_and_mrr_exact_math_at_cutoff(self) -> None:
        svc = FurnaceSearchEvalService(k=3)
        # Hit at rank 2 only: MRR = 0.5, DCG = 1/log2(3), IDCG(1 relevant) = 1/log2(2) = 1.0
        metric = svc.evaluate_single(EvalQueryCase("Q1", ("S2",), ("S1", "S2", "S3")))
        self.assertEqual(metric.status_code, STATUS_SCORED_HIT)
        self.assertAlmostEqual(metric.mrr, 0.5, places=9)
        self.assertAlmostEqual(metric.ndcg_at_k, 1.0 / 1.584962500721156, places=6)
        self.assertAlmostEqual(metric.recall_at_k, 1.0, places=9)

    def test_duplicate_predictions_deduped_before_cutoff(self) -> None:
        svc = FurnaceSearchEvalService(k=3)
        metric = svc.evaluate_single(EvalQueryCase("Q-DUP", ("S1", "S2"), ("S1", "S1", "S2", "S3")))
        self.assertEqual(metric.hit_count, 2)
        self.assertAlmostEqual(metric.recall_at_k, 1.0, places=9)
        self.assertAlmostEqual(metric.ndcg_at_k, 1.0, places=9)

    def test_cutoff_excludes_late_hits(self) -> None:
        svc = FurnaceSearchEvalService(k=2)
        metric = svc.evaluate_single(EvalQueryCase("Q-CUT", ("S3",), ("S1", "S2", "S3")))
        self.assertEqual(metric.status_code, STATUS_ALL_NEGATIVE_BUCKET)
        self.assertEqual(metric.hit_count, 0)
        self.assertEqual(metric.mrr, 0.0)

    def test_invalid_k_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            FurnaceSearchEvalService(k=0)
