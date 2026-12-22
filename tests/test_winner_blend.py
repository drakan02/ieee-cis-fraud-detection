import unittest

import numpy as np

from p3.winner_blend import _apply, _prior_candidates, smooth_uid, uid_evidence


class WinnerBlendTest(unittest.TestCase):
    def test_uid_rate_uses_fit_labels_and_falls_back_for_unknown(self):
        groups = np.array([0, 0, 1, 1, 2, -1])
        support, rate = uid_evidence(groups, groups[:3], np.array([0, 1, 1]), groups[3:])
        np.testing.assert_array_equal(support, [1, 0, 0])
        np.testing.assert_array_equal(rate, [1., 0., 0.])
        scored = _apply(np.array([.4, .5, .3]), None, 0, 1, support, rate, 5)
        np.testing.assert_allclose(scored, [.5, .5, .3])

    def test_smooth_over_the_evaluation_batch_without_grouping_missing_keys(self):
        values = np.array([.2, .6, .4, .1, .9])
        groups = np.array([0, 0, 1, -1, -1])
        np.testing.assert_allclose(smooth_uid(values, groups), [.4, .4, .4, .1, .9])

    def test_supplemental_proxies_with_conflicting_prior_labels_abstain(self):
        groups = np.full(6, -1, dtype=np.int32)
        keys = {"uid": groups, "strict_uid": groups}
        left = np.array([0, 0, 1, 0, 1, -1])
        right = np.array([0, 0, 1, 1, -1, -1])
        priors = _prior_candidates(keys, (left, right), slice(0, 3), slice(3, 6), np.array([0, 0, 1]))
        np.testing.assert_array_equal(priors["primary"][0], [0, 0, 0])
        np.testing.assert_array_equal(priors["extended"][0], [0, 1, 0])
        self.assertEqual(priors["extended"][1][1], 1.)
