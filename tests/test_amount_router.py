import unittest

import numpy as np

from p3.amount_router import _permitted, route_scores


class AmountRouteTest(unittest.TestCase):
    def test_adjustment_only_changes_eligible_amounts(self):
        baseline = np.array([.6, .2, .1, .9])
        ensemble = np.array([.5, .3, .4, .8])
        amount = np.array([20., 25., np.nan, 100.])
        rule = {"kind": "amount_blend", "baseline_weight": .5, "logit_offset": .3}
        score = route_scores(rule, baseline, ensemble, amount)
        self.assertGreater(score[0], .55)
        np.testing.assert_array_equal(score[1:], ensemble[1:])

    def test_low_amount_guard_is_stricter_than_other_segments(self):
        metrics = {"average_precision": .6, "roc_auc": .9, "recall_at_1pct": .22,
                   "segment_recall": {"amount_-inf_to_25": .3, "another": .31}}
        self.assertTrue(_permitted(metrics, {
            **metrics, "segment_recall": {"amount_-inf_to_25": .3, "another": .3},
        }))
        self.assertFalse(_permitted(metrics, {
            **metrics, "segment_recall": {"amount_-inf_to_25": .29, "another": .32},
        }))
