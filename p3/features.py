"""Ordered, row-local feature contracts for the M1 controls."""

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from p3.dataset import CATEGORICAL, IDENTITY, TRANSACTION, content_hash

SPEC_VERSION = "p3.snapshot.v1"
SECONDS_PER_DAY = 86_400
CORE_GROUPS = {
    "amount": ("TransactionAmt",),
    "product": ("ProductCD",),
    "card": tuple(f"card{i}" for i in range(1, 7)),
    "address": ("addr1", "addr2"),
    "email": ("P_emaildomain", "R_emaildomain"),
    "device": ("DeviceType", "DeviceInfo"),
}
SNAPSHOT_GROUPS = {
    "distance": ("dist1", "dist2"),
    "c": tuple(f"C{i}" for i in range(1, 15)),
    "d": tuple(f"D{i}" for i in range(1, 16)),
    "m": tuple(f"M{i}" for i in range(1, 10)),
    "v": tuple(f"V{i}" for i in range(1, 340)),
    "identity": tuple(f"id_{i:02d}" for i in range(1, 39)),
}
NUMERIC_CATEGORY = {"card1", "card2", "card3", "card5", "addr1", "addr2"}
PROFILES = ("core", "snapshot")
ENCODING = {
    "logistic": "fit_only_one_hot_min_frequency_with_unknown_ignored",
    "xgboost": "fit_only_vocabulary_unknown_as_missing",
    "lightgbm": "fit_only_vocabulary_unknown_as_missing",
    "catboost": "native_category_statistics_on_fit_rows_and_reserved_missing_token",
}


def feature_spec(profile: str) -> dict:
    if profile not in PROFILES:
        raise ValueError(f"unknown feature profile: {profile}")
    items = []

    def add(name, dtype, columns, availability, transform):
        categorical = dtype == "categorical_utf8"
        items.append({
            "name": name,
            "dtype": dtype,
            "source_columns": list(columns),
            "availability": availability,
            "window": None,
            "missing_policy": ("null_reserved_separately_from_source_values" if categorical
                               else "null_as_nan" if transform == "cast_float32" else "non_null"),
            "encoding_fit_scope": ENCODING if categorical else {
                "logistic": "median_imputer_and_standard_scaler_fit_only_then_clip_to_10", "trees": "none",
            },
            "transform": transform,
            "spec_version": SPEC_VERSION,
            "state_version": None,
        })

    group_sets = [(CORE_GROUPS, "assumed_at_score")]
    if profile == "snapshot":
        group_sets.append((SNAPSHOT_GROUPS, "public_row_availability_unverified"))
    for groups, availability in group_sets:
        for group, columns in groups.items():
            flag = "identity_prejoin_assumed_at_score" if group == "device" else availability
            for column in columns:
                category = column in CATEGORICAL | NUMERIC_CATEGORY
                transform = ("numeric_category_as_ieee754_roundtrip_utf8" if column in NUMERIC_CATEGORY
                             else "preserve_utf8" if category else "cast_float32")
                add(column, "categorical_utf8" if category else "float32", [column], flag, transform)
            add(f"missing_{group}_count", "float32", columns, flag, "count_null_or_nan")
        if groups is CORE_GROUPS:
            add("identity_present", "float32", ["identity_present"],
                "identity_prejoin_assumed_at_score", "boolean_to_float32")
            add("relative_day", "float32", ["transaction_dt"], "at_score", "floor_dt_div_86400")
            add("second_of_day", "float32", ["transaction_dt"], "at_score", "dt_mod_86400")

    spec = {
        "profile": profile,
        "spec_version": SPEC_VERSION,
        "state_version": None,
        "relative_time": "integer seconds since the Kaggle dataset origin",
        "parity": {"categoricals_and_masks": "exact", "numerical_float32": "exact"},
        "float32_rounding": "IEEE 754 round to nearest, ties to even",
        "features": items,
    }
    return {**spec, "spec_hash": content_hash(spec)}


def source_columns(spec: dict) -> list[str]:
    return list(dict.fromkeys(column for item in spec["features"] for column in item["source_columns"]))


def _numeric_category(values) -> pd.Series:
    # Arrow's shortest decimal rendering round-trips through IEEE 754 double.
    return pc.cast(values, pa.string()).to_pandas().astype("string")


def build_profile(table: pa.Table, spec: dict) -> pd.DataFrame:
    values = {}
    # Process each block in spec order without filling in population statistics.
    missing = {}
    for item in spec["features"]:
        sources = item["source_columns"]
        source = table[sources[0]]
        transform = item["transform"]
        if transform == "count_null_or_nan":
            count = np.zeros(len(table), dtype=np.float32)
            for name in sources:
                count += missing.pop(name)
            result = count
        elif transform in {"floor_dt_div_86400", "dt_mod_86400"}:
            dt = source.to_numpy()
            result = (dt // SECONDS_PER_DAY if transform == "floor_dt_div_86400"
                      else dt % SECONDS_PER_DAY).astype(np.float32)
        elif transform in {"cast_float32", "boolean_to_float32"}:
            result = pc.cast(source, pa.float32()).to_numpy()
        elif transform == "preserve_utf8":
            result = source.to_pandas().astype("string")
        elif transform == "numeric_category_as_ieee754_roundtrip_utf8":
            result = _numeric_category(pc.if_else(pc.is_nan(source), pa.scalar(None, source.type), source))
        else:
            raise ValueError(f"unknown row-local transform: {transform}")
        values[item["name"]] = result
        if transform in {"cast_float32", "preserve_utf8", "numeric_category_as_ieee754_roundtrip_utf8"}:
            missing[item["name"]] = np.asarray(pd.isna(result))

    return pd.DataFrame(values, copy=False)


def check_profiles() -> None:
    """Fail if the prepared IEEE columns and declared Snapshot schema diverge."""
    expected = (TRANSACTION | IDENTITY) - {"TransactionID", "TransactionDT"}
    declared = set(source_columns(feature_spec("snapshot"))) - {"transaction_dt", "identity_present"}
    if declared != expected:
        raise ValueError(f"snapshot sources differ from the IEEE schema: {sorted(declared ^ expected)}")
