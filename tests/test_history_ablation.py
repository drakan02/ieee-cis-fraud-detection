import unittest

import numpy as np
import pyarrow as pa
from sklearn.metrics import average_precision_score

from p3.ablation import chronological_history
from p3.bootstrap import RankedAveragePrecision, paired_ap_interval
from p3.history import history_spec


class HistoryAblationTest(unittest.TestCase):
    def test_replay_sees_past_unlabeled_events_and_preserves_prefix(self):
        events = pa.table({
            "transaction_dt": [4200, 4200, 4300, 7800],
            "transaction_id": [1, 2, 3, 4],
            "card1": [1.0, 1.0, None, 1.0],
            "addr1": [3.0, 3.0, 3.0, 3.0],
            "TransactionAmt": [100.0, 10.0, 5.0, None],
        })
        columns, segment = chronological_history(events, history_spec())
        np.testing.assert_array_equal(segment, [1, 2, 0, 2])
        np.testing.assert_allclose(columns["history_3600s_amount_sum"], [0, 100, np.nan, 110], equal_nan=True)
        modified = events.append_column("is_fraud", pa.array([1, 0, 1, 0])).slice(0, 3)
        prefix, prefix_segment = chronological_history(modified, history_spec())
        np.testing.assert_array_equal(prefix.to_numpy(), columns.iloc[:3].to_numpy())
        np.testing.assert_array_equal(prefix_segment, segment[:3])
        with self.assertRaisesRegex(ValueError, "strictly ordered"):
            chronological_history(events.take([1, 0, 2, 3]), history_spec())

    def test_weighted_ap_preserves_score_ties(self):
        y = np.array([0, 1, 0, 1, 1, 0])
        score = np.array([0.7, 0.7, 0.4, 0.5, 0.5, 0.3])
        days = np.array([0, 0, 1, 1, 2, 2])
        weights = np.array([2, 0, 3])
        expected = average_precision_score(y, score, sample_weight=weights[days])
        self.assertAlmostEqual(RankedAveragePrecision(y, score, days).measure(weights), expected)
        result = paired_ap_interval(y, score, score, days, block_days=2, resamples=20, seed=42)
        self.assertEqual(result["interval_95_percent"], [0.0, 0.0])
        self.assertEqual(result["resamples_valid"], 20)
        self.assertEqual(result["overlapping_block_starts"], 2)


if __name__ == "__main__":
    unittest.main()
