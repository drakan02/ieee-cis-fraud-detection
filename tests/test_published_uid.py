import unittest

import numpy as np

from p3.monthly_winner import month_folds
from p3.published_uid import _linked_window, postprocess
from p3.winner_numeric import neighbor_indices


class PublishedUIDTest(unittest.TestCase):
    def test_two_pass_aggregation_and_train_label_preservation(self):
        labels = np.array([1], dtype=np.int8)
        maps = {"v4": np.array([0, 0, -1]), "v1": np.array([2, -1, 2])}
        links = _linked_window(np.array([0]), np.array([1, 2]), maps, labels)
        scores = np.array([.2, .4])
        np.testing.assert_allclose(postprocess(scores, labels, links, ["v4", "v1"]), [.6, .5])
        np.testing.assert_allclose(postprocess(scores, labels, links, ["v4", "v1"], preserve_train=True),
                                   [.6, .7])

    def test_same_uid_mixed_training_labels_can_abstain(self):
        y = np.array([0, 1], dtype=np.int8)
        links = _linked_window(np.array([0, 1]), np.array([2]), {"v4": np.array([0, 0, 0])}, y)
        np.testing.assert_allclose(postprocess(np.array([.1]), y, links, ["v4"], homogeneous=True), [.1])

    def test_neighbors_tie_break_by_id_and_skip_missing_uids(self):
        prior, after = neighbor_indices(np.array([5, 5, -1, 5, 6]), np.array([1, 1, 2, 3, 2]),
                                        np.array([4, 3, 6, 8, 7]))
        np.testing.assert_array_equal(prior, [1, -1, -1, 0, -1])
        np.testing.assert_array_equal(after, [3, 0, -1, -1, -1])

    def test_months_are_disjoint_and_cover_each_row_once(self):
        months = np.repeat(np.arange(6), 2)
        folds = list(month_folds(months))
        self.assertEqual(len(folds), 6)
        test = np.concatenate([hold for _, _, _, hold in folds])
        np.testing.assert_array_equal(np.sort(test), np.arange(12))
        for _, month, fit, hold in folds:
            self.assertTrue(np.all(months[fit] != month))
            self.assertTrue(np.all(months[hold] == month))
