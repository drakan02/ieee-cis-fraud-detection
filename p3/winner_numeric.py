"""P0 LightGBM branch with numeric encoding and UID sequence covariates."""
from hashlib import sha256
from pathlib import Path
import sys
from time import perf_counter

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from sklearn.metrics import roc_auc_score
from threadpoolctl import threadpool_limits

from p3.dataset import content_hash, file_hash, new_output, write_json
from p3.published_uid import load_uid_sources
from p3.winner_features import PROTOCOL
from p3.winner_train import _learn, _predict, forward_splits, load_features

LIGHTGBM = {
    "rounds": 800, "early_stop": 90,
    "params": {"learning_rate": .035, "num_leaves": 112, "max_bin": 127, "min_child_samples": 75,
               "colsample_bytree": .5, "subsample": .7, "subsample_freq": 1, "reg_lambda": 3.},
}


def neighbor_indices(groups, times, ids):
    """Return adjacent transactions in each mapped UID, ordered by time and ID."""
    previous = np.full(len(groups), -1, dtype=np.int32)
    following = previous.copy()
    valid = np.flatnonzero(groups >= 0)
    order = valid[np.lexsort((ids[valid], times[valid], groups[valid]))]
    shared = groups[order[:-1]] == groups[order[1:]]
    previous[order[1:][shared]] = order[:-1][shared]
    following[order[:-1][shared]] = order[1:][shared]
    return previous, following


def sequence_features(groups, times, ids, amount, accumulated):
    previous, following = neighbor_indices(groups, times, ids)
    values = {}
    for prefix, neighbor in (("previous", previous), ("next", following)):
        mask = neighbor >= 0
        here, other = np.flatnonzero(mask), neighbor[mask]
        time = np.full(len(groups), np.nan, dtype=np.float32)
        time[here] = np.log1p(np.abs(times[here] - times[other]))
        values[f"{prefix}_log_gap"] = time
        # Relative differences are less sensitive to different amount scales.
        relative = np.full(len(groups), np.nan, dtype=np.float32)
        relative[here] = (amount[here] - amount[other]) / (1 + np.abs(amount[other]))
        values[f"{prefix}_relative_amount"] = relative
        previous_rows, next_rows = (other, here) if prefix == "previous" else (here, other)
        residual = np.full(len(groups), np.nan, dtype=np.float32)
        residual[here] = (accumulated[next_rows] - accumulated[previous_rows] - amount[next_rows]) / (
            1 + np.abs(amount[next_rows])
        )
        values[f"{prefix}_accumulated_residual"] = residual
    grouped = groups >= 0
    known = groups[grouped]
    counts = np.bincount(known)
    observed = grouped & np.isfinite(amount)
    sums = np.bincount(groups[observed], weights=amount[observed], minlength=len(counts))
    num = np.bincount(groups[observed], minlength=len(counts))
    average = np.divide(sums, num, out=np.full(len(counts), np.nan), where=num > 0)
    count, deviation = (np.full(len(groups), np.nan, dtype=np.float32) for _ in range(2))
    count[grouped] = np.log1p(counts[known])
    deviation[grouped] = (amount[grouped] - average[known]) / (1 + np.abs(average[known]))
    values.update(log_uid_frequency=count, relative_uid_amount=deviation)
    return values


def _array(matrix, columns, selection):
    if not columns:
        return matrix[selection]
    return np.column_stack([matrix[selection], *(values[selection] for values in columns.values())])


def train(prepared, sources, output):
    manifest, matrix, labels, keys = load_features(prepared)
    maps, provenance = load_uid_sources(sources, keys["ids"])
    config = {**manifest["recipe"], "models": {"lightgbm": LIGHTGBM}}
    names = [f"numeric_{name}" for name in manifest["features"]]
    amount = matrix[:, manifest["features"].index("TransactionAmt")]
    accumulated = matrix[:, manifest["features"].index("V307")]
    augmented = {
        f"seq_{version}_{name}": values
        for version, groups in maps.items()
        for name, values in sequence_features(groups, keys["timestamps"], keys["ids"], amount, accumulated).items()
    }
    options = {"numeric": {}, "uid_sequence": augmented}
    scores, reports = {}, {}
    with new_output(output), threadpool_limits(limits=config["threads"]):
        lock = {
            "schema_version": "p3.numeric-lgbm-lock.v1", "protocol": PROTOCOL,
            "feature_manifest_hash": manifest["manifest_hash"], "sources": provenance,
            "config": LIGHTGBM, "threads": config["threads"],
            "fit_code_sha256": file_hash(Path(__file__)), "selection_metric": "mean gap-window AUC",
            "sequence_features": list(augmented), "encoder": "numeric_codes_for_all_features",
            "test_labels_read": False,
        }
        lock["manifest_hash"] = content_hash(lock)
        write_json(output / "numeric-lock.json", lock)
        for branch, columns in options.items():
            reports[branch], scores[branch] = {}, []
            feature_names = [*names, *columns]
            for window, fit, evaluate in forward_splits(keys["months"][:len(labels)]):
                train_rows, valid = (_array(matrix, columns, section) for section in (fit, evaluate))
                model, rounds = _learn("lightgbm", train_rows, labels[fit], feature_names, config,
                                       valid=valid, y_valid=labels[evaluate])
                prediction = _predict("lightgbm", model, valid, rounds, feature_names, config["threads"])
                del model, train_rows, valid
                reports[branch][window] = {"roc_auc": roc_auc_score(labels[evaluate], prediction), "rounds": rounds}
                scores[branch].append(pa.table({
                    "window": pa.repeat(window, len(prediction)), "transaction_id": keys["ids"][evaluate],
                    "is_fraud": labels[evaluate], "score": prediction,
                }))
                print(f"Numeric LightGBM {branch} {window}: {reports[branch][window]}", file=sys.stderr, flush=True)
        selected = max(reports, key=lambda name: np.mean([value["roc_auc"] for value in reports[name].values()]))
        columns = options[selected]
        final_names = [*names, *columns]
        rounds = int(np.median([value["rounds"] for value in reports[selected].values()]))
        model, fitted = _learn("lightgbm", _array(matrix, columns, slice(0, len(labels))),
                               labels, final_names, config, rounds=rounds)
        test = _predict("lightgbm", model, _array(matrix, columns, slice(len(labels), None)),
                        fitted, final_names, config["threads"])
        pq.write_table(pa.concat_tables(scores[selected]), output / "validation.parquet", compression="zstd")
        np.save(output / "test.npy", test, allow_pickle=False)
        model.save_model(str(output / "lightgbm.txt"))
        report = {
            "schema_version": "p3.numeric-lgbm-report.v1", "protocol": PROTOCOL,
            "lock_hash": lock["manifest_hash"], "selected_branch": selected, "validation": reports,
            "fit_rows": len(labels), "rounds": fitted, "test_rows": len(test),
            "test_ids_sha256": sha256(keys["ids"][len(labels):].tobytes()).hexdigest(),
            "artifacts": {name: file_hash(output / name) for name in ("validation.parquet", "test.npy", "lightgbm.txt")},
        }
        report["manifest_hash"] = content_hash(report)
        write_json(output / "numeric-report.json", report)
    return report
