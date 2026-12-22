import unittest

import numpy as np

from p3.winner_features import group_codes, group_summary
from p3.winner_train import forward_splits


class WinnerFeaturesTest(unittest.TestCase):
    def test_missing_proxy_is_not_a_group(self):
        a = np.array([5, 5, 5, -1, 0], dtype=np.int32)
        b = np.array([0, 0, -1, 1, 0], dtype=np.int32)
        result = group_codes((a, b))
        self.assertEqual(result[0], result[1])
        self.assertNotEqual(result[0], result[4])
        self.assertEqual(result[2:4].tolist(), [-1, -1])

    def test_stats_exclude_missing_members_and_use_sample_std(self):
        groups = np.array([0, 0, 0, -1, 1], dtype=np.int32)
        columns = {"x": np.array([2., 4., np.nan, 100., 2.])}
        plan = {"mean_std": ["x"], "distinct": ["x"], "span": True}
        stats = dict(group_summary(groups, columns, np.array([1., 2., 2., 3., 4.]), plan))
        np.testing.assert_allclose(stats["count"], [3., 3., 3., np.nan, 1.])
        np.testing.assert_allclose(stats["x_mean"], [3., 3., 3., np.nan, 2.])
        np.testing.assert_allclose(stats["x_std"], [2**.5, 2**.5, 2**.5, np.nan, np.nan])
        np.testing.assert_allclose(stats["x_distinct"], [2., 2., 2., np.nan, 1.])
        np.testing.assert_allclose(stats["active_days"], [2., 2., 2., np.nan, 1.])

    def test_gap_windows_never_train_through_validation(self):
        months = np.repeat(np.arange(6), 2)
        self.assertEqual(list(forward_splits(months)), [
            ("2-2-2", slice(0, 4), slice(8, 12)),
            ("4-1-1", slice(0, 8), slice(10, 12)),
        ])
