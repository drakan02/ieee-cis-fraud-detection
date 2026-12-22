from pathlib import Path
import unittest

import numpy as np
import pandas as pd
import pyarrow as pa

from p3.derived import ANCHOR_COLUMNS, derived_frame
from p3.search import search_config


class TreeSearchTest(unittest.TestCase):
    def test_derived_features_use_only_current_row(self):
        table = pa.table({
            "transaction_dt": [129_600, 172_800, 259_200],
            "TransactionAmt": [10.75, 5.0, None],
            **{name: [0.75, None, 5.0] for name in ANCHOR_COLUMNS},
        })
        frame = pd.DataFrame({
            name: pd.Series(values, dtype="string") for name, values in {
                "card1": ["1", "12", None], "addr1": ["23", "3", "3"],
                "P_emaildomain": ["abc", None, "xyz"], "DeviceInfo": ["x", "y", None],
            }.items()
        })
        result = derived_frame(table, frame)
        self.assertEqual(result["D1_relative_anchor_day"].iloc[0], 0)
        self.assertTrue(np.isnan(result["D1_relative_anchor_day"].iloc[1]))
        self.assertEqual(result["D1_relative_anchor_day"].iloc[2], -2)
        self.assertEqual(result["amount_fraction"].iloc[0], 0.75)
        self.assertNotEqual(result["card_address_key"].iloc[0], result["card_address_key"].iloc[1])
        self.assertTrue(result["card_address_anchor_key"].isna().iloc[1])
        self.assertTrue(result["card_address_key"].isna().iloc[2])
        pd.testing.assert_frame_equal(result.iloc[:1], derived_frame(table.slice(0, 1), frame.iloc[:1]))

    def test_equal_search_budgets(self):
        config = search_config(Path(__file__).parents[1] / "configs/search-p2.json")
        self.assertEqual({len(trials) for trials in config["families"].values()}, {4})


if __name__ == "__main__":
    unittest.main()
