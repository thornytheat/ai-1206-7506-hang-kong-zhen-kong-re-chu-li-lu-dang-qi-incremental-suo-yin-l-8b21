"""Unit tests for charge_fit_calibrator."""

import math
import unittest

from vacuum_furnace_index.charge_fit_calibrator import (
    BatchScoreRequest,
    CandidateFeatureRow,
    ChargeFitCalibratorService,
    decimal_reference_variance,
    shifted_softmax,
    welford_single_pass_zscore,
)


def _row(slot_id: str, t: float, v: float, f: float, l: float, rrf: float = 0.01, is_pad: bool = False) -> CandidateFeatureRow:
    return CandidateFeatureRow(
        slot_id=slot_id,
        thermal_match=t,
        vacuum_margin=v,
        fixture_utilization=f,
        leak_safety_margin=l,
        rrf_prior=rrf,
        is_pad=is_pad,
    )


class TestChargeFitCalibrator(unittest.TestCase):
    def test_welford_large_offset_and_zero_variance(self) -> None:
        large_offset_vals = [100000.0 + 0.1 * i for i in range(6)]
        z_vals, summary = welford_single_pass_zscore(large_offset_vals, eps=1e-8, feature_name="chamber_offset")
        _, ref_var = decimal_reference_variance(large_offset_vals)
        self.assertAlmostEqual(summary.variance, ref_var, places=9)
        self.assertFalse(summary.zero_variance_clamped)
        self.assertTrue(all(math.isfinite(z) for z in z_vals))

        constant_vals = [100000.5] * 5
        z_const, const_summary = welford_single_pass_zscore(constant_vals, eps=1e-8, feature_name="const_col")
        self.assertTrue(const_summary.zero_variance_clamped)
        self.assertEqual(z_const, [0.0] * 5)
        self.assertGreater(const_summary.std, 0.0)

    def test_batch_1_matches_padded_batch_8(self) -> None:
        svc = ChargeFitCalibratorService()
        target_rows = (
            _row("VF01-A", 0.95, 0.88, 0.84, 0.72, rrf=0.032),
            _row("VF01-B", 0.82, 0.91, 0.79, 0.65, rrf=0.028),
            _row("VF02-C", 0.75, 0.70, 0.90, 0.85, rrf=0.025),
        )
        single_res = svc.score_batch([BatchScoreRequest("REQ-TARGET", target_rows)])[0]

        pad_dummy = _row("PAD", 99999.0, 99999.0, 99999.0, 99999.0, rrf=100.0, is_pad=True)
        padded_target = BatchScoreRequest("REQ-TARGET", target_rows + (pad_dummy,) * 5)
        batch_8 = [
            BatchScoreRequest("REQ-OTHER-1", (_row("X1", 0.1, 0.2, 0.3, 0.4), pad_dummy)),
            padded_target,
            BatchScoreRequest("REQ-OTHER-2", (_row("X2", 0.9, 0.9, 0.9, 0.9), _row("X3", 0.2, 0.2, 0.2, 0.2))),
            BatchScoreRequest("REQ-OTHER-3", (_row("X4", 0.5, 0.5, 0.5, 0.5),)),
            BatchScoreRequest("REQ-OTHER-4", (_row("X5", 0.3, 0.7, 0.1, 0.9), pad_dummy, pad_dummy)),
            BatchScoreRequest("REQ-OTHER-5", (_row("X6", 0.4, 0.4, 0.4, 0.4),)),
            BatchScoreRequest("REQ-OTHER-6", (_row("X7", 0.6, 0.8, 0.2, 0.5),)),
            BatchScoreRequest("REQ-OTHER-7", (pad_dummy, pad_dummy)),
        ]
        batch_res = svc.score_batch(batch_8)
        matched = batch_res[1]
        self.assertEqual(matched.valid_candidate_count, 3)
        self.assertEqual(matched.padded_ignored_count, 5)
        for c1, c8 in zip(single_res.candidates, matched.candidates):
            self.assertEqual(c1.slot_id, c8.slot_id)
            self.assertLess(abs(c1.raw_utility - c8.raw_utility), 1e-12)
            self.assertLess(abs(c1.calibrated_prob - c8.calibrated_prob), 1e-12)

    def test_all_padded_request_returns_empty_safely(self) -> None:
        svc = ChargeFitCalibratorService()
        pad_only = BatchScoreRequest("ALL-PAD", (_row("PAD-1", 0.0, 0.0, 0.0, 0.0, is_pad=True),))
        res = svc.score_single_request(pad_only)
        self.assertEqual(res.valid_candidate_count, 0)
        self.assertEqual(res.padded_ignored_count, 1)
        self.assertEqual(res.candidates, ())

    def test_shifted_softmax_stability_and_sum_to_one(self) -> None:
        probs = shifted_softmax([500.0, 498.0, -500.0], temperature=1.0)
        self.assertTrue(all(math.isfinite(p) for p in probs))
        self.assertAlmostEqual(sum(probs), 1.0, places=12)
        self.assertGreater(probs[0], probs[1])
        self.assertAlmostEqual(probs[2], 0.0, places=12)

    def test_non_finite_feature_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            welford_single_pass_zscore([1.0, float("nan")], feature_name="bad")

    def test_probabilities_normalized_and_sorted_deterministically(self) -> None:
        svc = ChargeFitCalibratorService(temperature=0.8)
        req = BatchScoreRequest(
            "REQ-ORDER",
            (
                _row("B", 0.9, 0.9, 0.9, 0.9, rrf=0.05),
                _row("A", 0.9, 0.9, 0.9, 0.9, rrf=0.05),
                _row("C", 0.2, 0.2, 0.2, 0.2, rrf=0.01),
            ),
        )
        res = svc.score_single_request(req)
        self.assertAlmostEqual(sum(c.calibrated_prob for c in res.candidates), 1.0, places=10)
        self.assertEqual([c.slot_id for c in res.candidates], ["A", "B", "C"])
