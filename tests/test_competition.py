from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import numpy as np
import pyarrow as pa

from p3.competition import _ordered_key_end, join_test_identity, sample_order, verify_submission, write_submission


class CompetitionPredictionTest(unittest.TestCase):
    def test_test_identity_left_join_preserves_order_and_reports_missing(self):
        tx = pa.table({"TransactionID": [20, 10, 30], "TransactionDT": [2, 1, 3], "TransactionAmt": [3., 5., 8.]})
        identity = pa.table({"TransactionID": [30, 20], "id_31": ["chrome", None]})
        events = join_test_identity(tx, identity)
        self.assertEqual(events["transaction_id"].to_pylist(), [20, 10, 30])
        self.assertEqual(events["event_id"].to_pylist(), [f"ieee-cis-2019:test:{x}" for x in (20, 10, 30)])
        self.assertEqual(events["identity_present"].to_pylist(), [True, False, True])
        self.assertEqual(events["id_31"].to_pylist(), [None, None, "chrome"])

    def test_sample_alignment_and_exact_csv_round_trip(self):
        test_ids, sample_ids = pa.array([10, 20, 30]), pa.array([30, 10, 20])
        values = np.array([1., 0., np.nextafter(.1, 1.)])[sample_order(test_ids, sample_ids)]
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "submission.csv"
            write_submission(output, sample_ids.to_numpy(), values)
            verify_submission(output, sample_ids.to_numpy(), values)
            with self.assertRaisesRegex(ValueError, "wrong submission order"):
                verify_submission(output, test_ids.to_numpy(), values)
            with self.assertRaisesRegex(ValueError, "finite values"):
                write_submission(Path(tmp) / "invalid.csv", sample_ids.to_numpy(), np.array([1., .5, np.nan]))
        with self.assertRaisesRegex(ValueError, "match one to one"):
            sample_order(test_ids, pa.array([10, 20, 20]))

    def test_replay_checks_order_inside_and_between_batches(self):
        self.assertEqual(_ordered_key_end(np.array([3, 4]), np.array([20, 20]), (20, 2)), (20, 4))
        with self.assertRaisesRegex(ValueError, "requires ordered"):
            _ordered_key_end(np.array([4, 3]), np.array([20, 20]), (20, 2))
        with self.assertRaisesRegex(ValueError, "requires ordered"):
            _ordered_key_end(np.array([3, 4]), np.array([20, 21]), (20, 3))


if __name__ == "__main__":
    unittest.main()
