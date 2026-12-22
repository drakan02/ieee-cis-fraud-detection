import unittest

import numpy as np

from p3.finalize import calibrate, threshold_for_budget
from p3.selection import SIMPLEX, STACK, apply_meta, eligible_meta_rows, fit_meta, select_arm


class ModelSelectionTest(unittest.TestCase):
    def test_temporal_labels_must_be_past_and_mature(self):
        folds = np.array([0, 0, 1, 2])
        stamps = np.array([10, 15, 8, 2])
        mask = eligible_meta_rows(folds, stamps, 1, 17, 7)
        np.testing.assert_array_equal(mask, [True, False, False, False])

    def test_blends_and_guardrails(self):
        scores = np.array([[.01, .3], [.4, .19], [.2, .4], [.03, .05], [.6, .2], [.01, .3]])
        labels = np.array([0, 1, 0, 0, 1, 0])
        fitted = fit_meta(SIMPLEX, scores, labels)
        self.assertAlmostEqual(sum(fitted["weights"]), 1)
        self.assertTrue(all(weight >= 0 for weight in fitted["weights"]))
        self.assertEqual(len(apply_meta(fit_meta(STACK, scores, labels), scores)), len(labels))
        baseline = {"average_precision": .6, "roc_auc": .8, "recall_at_1pct": .1, "coverage": 1}
        self.assertEqual(select_arm({
            "b2": baseline, "bad": {**baseline, "average_precision": .7, "recall_at_1pct": .09},
            "good": {**baseline, "average_precision": .65},
        }), "good")

    def test_policy_excludes_boundary_ties_if_they_exceed_budget(self):
        scores = np.array([.5, .5, .6, .2])
        threshold = threshold_for_budget(scores, 5000)
        self.assertEqual((scores >= threshold).sum(), 1)
        self.assertEqual((scores >= threshold_for_budget(scores, 7500)).sum(), 3)
        result = calibrate(scores, np.array([0, 1, 1, 0]), scores, np.zeros(4, dtype=int), 100)
        self.assertEqual(result["kind"], "score_only")


if __name__ == "__main__":
    unittest.main()
