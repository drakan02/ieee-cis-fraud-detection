"""Feature contract and inference for the selected causal-history ensemble."""

import lightgbm as lgb
import numpy as np
import xgboost as xgb

from p3.dataset import content_hash, file_hash
from p3.features import feature_spec
from p3.history import STATE_VERSION, history_spec

PROFILE = "capacity_history"
SPEC_VERSION = "p3.capacity-history.v1"
ANCHOR_FIELDS = ("D1", "D2", "D4", "D10", "D11", "D15")


def capacity_feature_spec():
    snapshot = feature_spec("snapshot")
    history = history_spec()
    derived = [
        (f"{name}_anchor_day", [name, "transaction_dt"], "floor_dt_minus_raw_days", "null_as_nan")
        for name in ANCHOR_FIELDS
    ] + [
        ("amount_fraction", ["TransactionAmt"], "raw_amount_fraction", "null_as_nan"),
        ("day_of_week", ["transaction_dt"], "weekday_since_2018_01_01", "non_null"),
    ]
    extra = [
        {"name": name, "source_columns": sources, "dtype": "float32", "transform": transform,
         "missing_policy": missing, "availability": "assumed_at_score", "spec_version": SPEC_VERSION}
        for name, sources, transform, missing in derived
    ]
    spec = {
        "profile": PROFILE, "spec_version": SPEC_VERSION, "state_version": STATE_VERSION,
        "snapshot_spec_hash": snapshot["spec_hash"], "history_spec_hash": history["spec_hash"],
        "features": [*snapshot["features"], *[
            {**item, "transform": "history_a_value"} for item in history["features"]
        ], *extra],
    }
    return {**spec, "spec_hash": content_hash(spec)}


class CapacityEnsemble:
    def __init__(self, folder, members, feature_names, *, threads=1):
        if {item["family"] for item in members} != {"lightgbm", "xgboost"} or len(members) != 2:
            raise ValueError("The capacity bundle requires one LightGBM and one XGBoost member")
        self.models = []
        self.threads = threads
        self.weights = np.array([item["weight"] for item in members], dtype=np.float64)
        if not np.isfinite(self.weights).all() or (self.weights < 0).any() or not np.isclose(self.weights.sum(), 1):
            raise ValueError("Invalid capacity ensemble weights")
        for item in members:
            filename = folder / item["model"]
            if filename.parent != folder or file_hash(filename) != item["sha256"]:
                raise ValueError("Capacity model artifact does not match the manifest")
            if item["family"] == "lightgbm":
                model = lgb.Booster(model_file=str(filename))
                names = model.feature_name()
            else:
                model = xgb.Booster({"nthread": threads}, model_file=filename)
                names = model.feature_names
            if names != feature_names or names != item["feature_names"]:
                raise ValueError("Capacity model feature order does not match the serving contract")
            self.models.append((item["family"], model))

    def predict(self, matrix):
        scores = np.zeros(len(matrix), dtype=np.float64)
        for (family, model), weight in zip(self.models, self.weights, strict=True):
            if family == "lightgbm":
                ranking = model.predict(matrix, num_threads=self.threads)
            else:
                ranking = model.inplace_predict(matrix, validate_features=False)
            scores += np.asarray(ranking, dtype=np.float64) * weight
        return scores
