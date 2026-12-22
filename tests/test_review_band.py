import unittest

import numpy as np

from p3.amount_router import route_scores


class ReviewBandTest(unittest.TestCase):
    def test_high_control_rows_have_identical_rank_and_score(self):
        baseline = np.array([0.95, .31, .1, .59, .5])
        ensemble = np.array([.1, .99, 1., .12, .21])
        score = route_scores({"kind": "preserve_review_band", "pivot": .5},
                             baseline, ensemble, np.arange(len(ensemble)))
        high = baseline >= .5
        np.testing.assert_array_equal(score[high], baseline[high])
        self.assertTrue((score[~high] < .5).all())
        self.assertGreater(score[2], score[1])
