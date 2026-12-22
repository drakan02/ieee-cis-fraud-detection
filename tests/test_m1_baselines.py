import json
from pathlib import Path
import unittest

import numpy as np
import pandas as pd
import pyarrow as pa
from threadpoolctl import threadpool_limits

from p3.dataset import CATEGORICAL, content_hash
from p3.estimators import FitEncoder, estimator, fit, score
from p3.features import NUMERIC_CATEGORY, build_profile, check_profiles, feature_spec, source_columns
from p3.ranking import ranking_metrics


CONFIG = json.loads((Path(__file__).parents[1] / "configs/baselines.json").read_text())


def event_fixture(size=4):
    columns = {}
    for name in source_columns(feature_spec("snapshot")):
        if name == "transaction_dt":
            array = pa.array(np.arange(size, dtype=np.int64) * 86_400 + 10)
        elif name == "identity_present":
            array = pa.array([True] * size)
        elif name in CATEGORICAL:
            array = pa.array(["known", None, "other", ""][:size], type=pa.string())
        elif name in NUMERIC_CATEGORY:
            array = pa.array([12345.0, float("nan"), None, 0.0][:size], type=pa.float64())
        else:
            array = pa.array([10.25, None, 5.0, 1.0][:size], type=pa.float64())
        columns[name] = array
    return pa.table(columns)


class M1FeatureContractTest(unittest.TestCase):
    def test_contract_and_row_local_prefix(self):
        table = event_fixture()
        check_profiles()
        core, snapshot = (feature_spec(profile) for profile in ("core", "snapshot"))
        for spec in (core, snapshot):
            unsigned = {key: value for key, value in spec.items() if key != "spec_hash"}
            self.assertEqual(spec["spec_hash"], content_hash(unsigned))
            frame = build_profile(table, spec)
            self.assertEqual(list(frame), [feature["name"] for feature in spec["features"]])
            forbidden = {"transaction_id", "event_id", "is_fraud", "source_split"}
            self.assertFalse(forbidden.intersection(frame))
            added_label = table.append_column("is_fraud", pa.array([1, 1, 0, 1]))
            pd.testing.assert_frame_equal(frame.iloc[:2], build_profile(added_label.slice(0, 2), spec))

        small, large = (build_profile(table, spec) for spec in (core, snapshot))
        pd.testing.assert_frame_equal(small, large.loc[:, small.columns])
        self.assertEqual(small["relative_day"].tolist(), [0.0, 1.0, 2.0, 3.0])
        self.assertEqual(small["missing_card_count"].tolist(), [0.0, 6.0, 4.0, 0.0])
        self.assertTrue(small["card1"].isna().iloc[1])
        self.assertEqual(small["DeviceType"].iloc[3], "")
        self.assertTrue(np.isnan(large["V1"].iloc[1]))

    def test_vocab_imputation_and_score_are_fit_only(self):
        table = event_fixture()
        spec = feature_spec("core")
        frame = build_profile(table, spec)
        categories = [feature["name"] for feature in spec["features"] if feature["dtype"] == "categorical_utf8"]
        for family in ("xgboost", "lightgbm"):
            encoder = FitEncoder(family, categories, CONFIG)
            encoder.fit_transform(frame.iloc[:2])
            matrix = encoder.transform(frame.iloc[2:])
            self.assertEqual(matrix["ProductCD"].cat.categories.tolist(), ["known"])
            self.assertTrue(matrix["ProductCD"].isna().all())

        encoder = FitEncoder("logistic", categories, CONFIG)
        matrix = encoder.fit_transform(frame.iloc[:2])
        numeric = encoder.logistic.named_transformers_["numeric"]
        self.assertEqual(numeric.named_steps["simpleimputer"].statistics_[0], 10.25)
        with threadpool_limits(limits=1):
            model = estimator("logistic", CONFIG, categories)
            fit(model, matrix, np.array([0, 1]))
            before = score("logistic", model, encoder.transform(frame.iloc[2:]))
            with_labels = table.append_column("is_fraud", pa.array([1, 1, 1, 1]))
            after = score("logistic", model, encoder.transform(build_profile(with_labels, spec).iloc[2:]))
        np.testing.assert_array_equal(before, after)


class M1RankingTest(unittest.TestCase):
    def test_daily_floor_and_score_then_id_ties(self):
        labels = np.array([0, 1, 0, 1, 1, 0, 0])
        ids = np.array([9, 1, 7, 10, 5, 6, 4])
        times = np.array([10, 20, 30, 40, 86_410, 86_420, 86_430])
        values = np.array([0.8, 0.8, 0.2, 0.7, 0.1, 0.1, 0.9])
        stats = ranking_metrics(labels, values, ids, times, [100, 2500, 5000], daily=True)
        budget = stats["daily_budgets_bps"]
        self.assertEqual(budget["100"]["selected"], 0)
        self.assertIsNone(budget["100"]["precision"])
        self.assertEqual(budget["2500"]["selected"], 1)
        self.assertEqual(budget["2500"]["true_positives"], 1)
        self.assertEqual(budget["5000"]["selected"], 3)
        self.assertEqual(budget["5000"]["recall"], 1 / 3)
        self.assertEqual([day["selected"] for day in budget["5000"]["daily"]], [2, 1])


if __name__ == "__main__":
    unittest.main()
