"""Row-only IEEE features inspired by the local FraudSquad source snapshot."""
import numpy as np
import pandas as pd

from p3.dataset import content_hash
from p3.features import ENCODING, SECONDS_PER_DAY, build_profile, feature_spec

ANCHOR_COLUMNS = ("D1", "D2", "D4", "D10", "D11", "D15")
PAIRS = {
    "card_address_key": ("card1", "addr1"),
    "card_purchaser_email_key": ("card1", "P_emaildomain"),
    "card_device_key": ("card1", "DeviceInfo"),
}
DERIVED_VERSION = "p3.snapshot-derived.v1"


def profile_spec(profile):
    snapshot = feature_spec("snapshot")
    if profile == "snapshot":
        return snapshot
    if profile != "snapshot-derived":
        raise ValueError(f"unknown search profile: {profile}")

    def item(name, columns, transform, categorical=False):
        return {
            "name": name, "dtype": "categorical_utf8" if categorical else "float32",
            "source_columns": list(columns), "availability": "inherits_source_row_assumptions",
            "window": None, "missing_policy": "null_if_any_required_source_is_null",
            "encoding_fit_scope": ENCODING if categorical else "none", "transform": transform,
            "spec_version": DERIVED_VERSION, "state_version": None,
        }

    extra = [item("amount_fraction", ["TransactionAmt"], "amount_minus_floor_amount_float64")]
    for column in ANCHOR_COLUMNS:
        extra.append(item(f"{column}_relative_anchor_day", ["transaction_dt", column],
                          "floor_float64_elapsed_days_minus_raw_duration"))
    for name, pair in PAIRS.items():
        extra.append(item(name, pair, "length_prefixed_pair", categorical=True))
    extra.append(item("card_address_anchor_key", ["card1", "addr1", "transaction_dt", "D1"],
                      "length_prefixed_pair_of_card_address_and_D1_anchor", categorical=True))
    spec = {key: value for key, value in snapshot.items() if key != "spec_hash"}
    spec.update(profile=profile, spec_version=DERIVED_VERSION, snapshot_spec_hash=snapshot["spec_hash"],
                features=[*snapshot["features"], *extra])
    return {**spec, "spec_hash": content_hash(spec)}


def _pair(left, right):
    return left.str.len().astype("string") + ":" + left + right


def derived_frame(table, snapshot):
    day = table["transaction_dt"].to_numpy() / SECONDS_PER_DAY
    amount = table["TransactionAmt"].to_numpy()
    anchors = {column: np.floor(day - table[column].to_numpy()) for column in ANCHOR_COLUMNS}
    extra = {"amount_fraction": (amount - np.floor(amount)).astype(np.float32)}
    extra.update({f"{column}_relative_anchor_day": values.astype(np.float32)
                  for column, values in anchors.items()})
    extra.update({name: _pair(snapshot[left], snapshot[right]) for name, (left, right) in PAIRS.items()})
    anchor = pd.Series(anchors["D1"], index=snapshot.index).astype("Int64").astype("string")
    extra["card_address_anchor_key"] = _pair(extra["card_address_key"], anchor)
    return pd.DataFrame({**dict(snapshot.items()), **extra}, index=snapshot.index, copy=False)


def profile_frames(table):
    snapshot = build_profile(table, feature_spec("snapshot"))
    return {"snapshot": snapshot, "snapshot-derived": derived_frame(table, snapshot)}
