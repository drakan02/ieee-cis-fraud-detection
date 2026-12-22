"""CPU implementation of unlabeled IEEE-CIS batch features for P0 only."""
import json
from pathlib import Path
import sys
from time import perf_counter

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as acsv

from p3.dataset import (
    CATEGORICAL, EXPECTED_ROWS, ID, IDENTITY, LABEL, MAX_EVENT_DT, MAX_INTEROPERABLE_ID, TIME,
    TRANSACTION, check_finite, content_hash, csv_columns, file_hash, new_output, validate_integer,
    verify_receipt, write_json,
)

PROTOCOL = "P0_winner_inspired_batch"
BASE = tuple(sorted((TRANSACTION - {ID, TIME}) | (IDENTITY - {ID})))
REMOVED = {
    "D6", "D7", "D8", "D9", "D12", "D13", "D14", "C3", "M5", "id_08", "id_33", "card4",
    "id_07", "id_14", "id_21", "id_30", "id_32", "id_34", *(f"id_{i}" for i in range(22, 28)),
}
NORMALIZED_D = tuple(f"D{i}" for i in range(1, 16) if i not in {1, 2, 3, 5, 9})
SMOOTHING_KEYS = ("uid", "strict_uid")
ORIGIN = np.datetime64("2017-11-30", "s")
SECONDS_PER_DAY = 86_400
GROUP_STATS = ("mean_std", "mean", "distinct")


def load_recipe(path):
    config = json.loads(path.read_text())
    numbers = config["selected_v"]
    if (config["schema_version"] != "p3.winner-cpu-recipe.v1"
            or not numbers or len(set(numbers)) != len(numbers)
            or any(type(n) is not int or not 1 <= n <= 339 for n in numbers)
            or len({item["name"] for item in config["groups"]}) != len(config["groups"])
            or any(not item["columns"] for item in config["groups"])
            or type(config["threads"]) is not int or config["threads"] < 1):
        raise ValueError("invalid P0 recipe")
    return config


def _read_csv(path, include):
    columns = csv_columns(path)
    physical = [name for name, normalized in columns.items() if normalized in include]

    def dtype(name):
        if name in (ID, TIME):
            return pa.int64()
        if name == LABEL:
            return pa.int8()
        if name in CATEGORICAL:
            return pa.string()
        if name in ("TransactionAmt", "D1"):
            # Preserve raw precision when computing fractional amount and UID anchors.
            return pa.float64()
        return pa.float32()

    table = acsv.read_csv(
        path, read_options=acsv.ReadOptions(block_size=16 * 1024 * 1024),
        parse_options=acsv.ParseOptions(newlines_in_values=True),
        convert_options=acsv.ConvertOptions(
            include_columns=physical, column_types={name: dtype(columns[name]) for name in physical},
            null_values=[""], strings_can_be_null=True,
        ),
    ).rename_columns([columns[name] for name in physical])
    if len(table) != EXPECTED_ROWS[path.name] or set(table.column_names) != include:
        raise ValueError(f"{path.name} does not match the locked P0 schema")
    return table


def _id_array(table, filename):
    values = table[ID]
    validate_integer(values, f"{filename}.{ID}", MAX_INTEROPERABLE_ID)
    if pc.count_distinct(values).as_py() != len(values):
        raise ValueError(f"duplicate ID in {filename}")
    return values


def _partition(raw, split, selected):
    tx_file = f"{split}_transaction.csv"
    identity_file = f"{split}_identity.csv"
    identity = _read_csv(raw / identity_file, IDENTITY)
    check_finite(identity, identity_file)
    identity_ids = _id_array(identity, identity_file)
    tx_columns = (set(selected) & TRANSACTION) | {ID, TIME}
    if split == "train":
        tx_columns.add(LABEL)
    transactions = _read_csv(raw / tx_file, tx_columns)
    check_finite(transactions, tx_file)
    ids = _id_array(transactions, tx_file)
    validate_integer(transactions[TIME], f"{tx_file}.{TIME}", MAX_EVENT_DT)
    if not pc.all(pc.is_in(identity_ids, value_set=ids)).as_py():
        raise ValueError(f"identity orphan in {identity_file}")
    timestamps = transactions[TIME].to_numpy()
    if np.any(np.diff(timestamps) < 0):
        raise ValueError(f"{tx_file} must be ordered by event time")
    indices = pc.index_in(ids, value_set=identity_ids)
    joined = {name: transactions[name] for name in sorted(tx_columns - {LABEL})}
    joined.update({name: pc.take(identity[name], indices) for name in sorted(IDENTITY - {ID})})
    joined["identity_present"] = pc.is_valid(indices)
    y = transactions[LABEL].to_numpy() if split == "train" else None
    if y is not None and (not np.isin(y, (0, 1)).all() or int(y.sum()) != 20_663):
        raise ValueError("unexpected original train labels")
    return pa.table(joined), y


def factor(values):
    codes, _ = pd.factorize(values, sort=True)
    return codes.astype(np.int32)


def group_codes(columns):
    """Use exact tuples. A row with a missing component has no proxy."""
    valid = np.logical_and.reduce([codes >= 0 for codes in columns])
    groups = np.full(len(valid), -1, dtype=np.int32)
    if not valid.any():
        return groups
    if len(columns) == 1:
        groups[valid] = columns[0][valid]
    else:
        matrix = np.rec.fromarrays([codes[valid] for codes in columns])
        _, inverse = np.unique(matrix, return_inverse=True)
        groups[valid] = inverse
    return groups


def group_summary(groups, columns, days, group):
    valid = groups >= 0
    ids = groups[valid]
    size = int(ids.max()) + 1 if ids.size else 0

    def expand(values):
        result = np.full(len(groups), np.nan, dtype=np.float32)
        result[valid] = values[ids]
        return result

    yield "count", expand(np.bincount(ids, minlength=size))
    if group.get("span"):
        low, high = np.full(size, np.inf), np.full(size, -np.inf)
        np.minimum.at(low, ids, days[valid])
        np.maximum.at(high, ids, days[valid])
        has_values = np.isfinite(low)
        span = np.full(size, np.nan)
        span[has_values] = high[has_values] - low[has_values]
        yield "day_span", expand(span)
        unique_days = np.unique(np.rec.fromarrays([ids, np.floor(days[valid]).astype(np.int32)]))
        yield "active_days", expand(np.bincount(unique_days.f0, minlength=size))
    for mode in GROUP_STATS:
        for name in group.get(mode, []):
            values = columns[name]
            observed = valid & np.isfinite(values)
            observed_ids = groups[observed]
            selected = values[observed].astype(np.float64)
            if mode == "distinct":
                unique = np.unique(np.rec.fromarrays([observed_ids, selected]))
                yield f"{name}_distinct", expand(np.bincount(unique.f0, minlength=size))
                continue
            n = np.bincount(observed_ids, minlength=size)
            s1 = np.bincount(observed_ids, weights=selected, minlength=size)
            mean = np.divide(s1, n, out=np.full(size, np.nan), where=n > 0)
            yield f"{name}_mean", expand(mean)
            if mode == "mean_std":
                s2 = np.bincount(observed_ids, weights=selected**2, minlength=size)
                variance = np.divide(np.maximum(0, s2 - s1 * mean), n - 1,
                                     out=np.full(size, np.nan), where=n > 1)
                yield f"{name}_std", expand(np.sqrt(variance))


def _feature_data(table, recipe):
    times = table[TIME].to_numpy()
    days = times / SECONDS_PER_DAY
    months = ((ORIGIN + times.astype("timedelta64[s]")).astype("datetime64[M]").astype(np.int32))
    columns, category_codes = {}, {}
    for field in table.column_names:
        if field in {ID, TIME}:
            continue
        if field in CATEGORICAL:
            values = factor(table[field].to_pandas())
            category_codes[field] = values
            column = values.astype(np.float32)
            column[values < 0] = np.nan
        else:
            column = table[field].to_numpy().astype(np.float32)
        columns[field] = column

    amount = table["TransactionAmt"].to_numpy()
    columns["cents"] = (amount - np.floor(amount)).astype(np.float32)
    columns["anchor"] = np.floor(days - table["D1"].to_numpy()).astype(np.float32)
    columns["hour"] = ((times % SECONDS_PER_DAY) // 3_600).astype(np.float32)
    columns["weekday"] = ((times // SECONDS_PER_DAY + 3) % 7).astype(np.float32)
    for name in NORMALIZED_D:
        columns[name] = (columns[name] - days).astype(np.float32)
    grouper = {name for group in recipe["groups"] for name in group["columns"]}
    for name in grouper - set(category_codes):
        category_codes[name] = factor(columns[name])
    groups = {
        group["name"]: group_codes([category_codes[name] for name in group["columns"]])
        for group in recipe["groups"]
    }
    return columns, groups, days, months


def _expected_input(config):
    values = {f"V{n}" for n in config["selected_v"]}
    return [name for name in BASE if not name.startswith("V") or name in values]


def _write_matrix(path, names, table, cfg):
    columns, groups, days, months = _feature_data(table, cfg)
    base = sorted(set(columns) - REMOVED - {"anchor"})
    proxies = ["card_address", "card_address_email"]
    columns.update({f"{name}_code": np.where(groups[name] < 0, np.nan, groups[name]).astype(np.float32)
                    for name in proxies})
    base += [f"{name}_code" for name in proxies]
    features = [*base]
    for group in cfg["groups"]:
        prefix = f"agg_{group['name']}"
        features.append(f"{prefix}_count")
        if group.get("span"):
            features += [f"{prefix}_day_span", f"{prefix}_active_days"]
        for mode in GROUP_STATS:
            for col in group.get(mode, []):
                if mode == "mean_std":
                    features.extend([f"{prefix}_{col}_{stat}" for stat in ("mean", "std")])
                else:
                    features.append(f"{prefix}_{col}_{mode}")

    if len(set(features)) != len(features):
        raise ValueError("duplicate feature names in P0 recipe")
    matrix = np.lib.format.open_memmap(path, mode="w+", dtype=np.float32, shape=(len(table), len(features)))
    for index, name in enumerate(base):
        matrix[:, index] = columns[name]
    index = len(base)
    for group in cfg["groups"]:
        name = group["name"]
        for label, values in group_summary(groups[name], columns, days, group):
            if features[index] != f"agg_{name}_{label}":
                raise ValueError(f"group output order differs for {name}")
            matrix[:, index] = values
            index += 1
    if index != len(features):
        raise ValueError("incomplete feature output")
    matrix.flush()
    np.savez(names, ids=table[ID].to_numpy(), timestamps=table[TIME].to_numpy(), months=months,
             **{name: groups[name] for name in SMOOTHING_KEYS})
    return base, features, {name: int((groups[name] >= 0).sum()) for name in SMOOTHING_KEYS}


def prepare(raw, config_path, output):
    started = perf_counter()
    cfg = load_recipe(config_path)
    receipt, artifacts = verify_receipt(raw)
    features_in = _expected_input(cfg)
    pa.set_cpu_count(cfg["threads"])
    with new_output(output):
        train, y = _partition(raw, "train", features_in)
        test, _ = _partition(raw, "test", features_in)
        if pc.any(pc.is_in(train[ID], value_set=test[ID])).as_py():
            raise ValueError("official train/test IDs overlap")
        sample_path = raw / "sample_submission.csv"
        sample = _read_csv(sample_path, {ID})
        sample_ids = _id_array(sample, sample_path.name)
        if not pc.all(pc.is_in(sample_ids, value_set=test[ID])).as_py():
            raise ValueError("sample submission does not match the test cohort")
        count_train, count_test = len(train), len(test)
        table = pa.concat_tables([train, test])
        del train, test
        print(f"P0 joined {count_train:,} official train and {count_test:,} test rows", file=sys.stderr, flush=True)
        base, features, coverage = _write_matrix(output / "features.npy", output / "keys.npz", table, cfg)
        del table
        np.save(output / "labels.npy", y, allow_pickle=False)
        np.save(output / "sample-ids.npy", sample_ids.to_numpy(), allow_pickle=False)
        artifacts_out = {name: file_hash(output / name)
                         for name in ("features.npy", "keys.npz", "labels.npy", "sample-ids.npy")}
        manifest = {
            "schema_version": "p3.winner-features.v1", "protocol": PROTOCOL,
            "acquisition_manifest_hash": receipt["manifest_hash"], "raw_artifacts": artifacts,
            "train_rows": count_train, "test_rows": count_test, "training_targets": int(y.sum()),
            "test_labels_read": False, "unlabeled_feature_fit_scope": "joined_official_train_and_test_covariates",
            "feature_source": cfg["source_path"], "feature_code_sha256": file_hash(Path(__file__)),
            "recipe": cfg, "recipe_hash": content_hash(cfg), "base_features": base,
            "features": features, "uid_coverage": coverage, "artifacts": artifacts_out,
            "elapsed_seconds": perf_counter() - started,
        }
        manifest["manifest_hash"] = content_hash(manifest)
        write_json(output / "winner-features.json", manifest)
    return {"manifest": str(output / "winner-features.json"), "train_rows": count_train, "test_rows": count_test,
            "features": len(features), "uid_coverage": coverage}
