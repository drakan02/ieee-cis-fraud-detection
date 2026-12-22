"""Leave-one-month-out XGBoost bagging for the IEEE-CIS competition."""
from hashlib import sha256
from pathlib import Path
import resource
import sys
from time import perf_counter

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from sklearn.metrics import roc_auc_score
from threadpoolctl import threadpool_limits

from p3.ablation import _checked_json
from p3.dataset import content_hash, file_hash, new_output, write_json
from p3.winner_features import PROTOCOL
from p3.winner_train import _learn, _predict, load_features


def month_folds(months):
    distinct = np.unique(months)
    if len(distinct) != 6 or not np.all(np.diff(distinct) == 1):
        raise ValueError("monthly bagging requires six consecutive train months")
    for number, month in enumerate(distinct):
        index = np.flatnonzero(months == month)
        yield number, int(month), np.flatnonzero(months != month), index


def _registered_recipe(parent, manifest):
    card = _checked_json(parent / "family-report.json", "manifest_hash")
    lock = _checked_json(parent / "family-lock.json", "manifest_hash")
    if (card["protocol"] != PROTOCOL or card["family"] != "xgboost" or lock["family"] != "xgboost"
            or card["lock_hash"] != lock["manifest_hash"]
            or manifest["manifest_hash"] != card["features_hash"]
            or lock["feature_manifest_hash"] != manifest["manifest_hash"]
            or lock["recipe"] != manifest["recipe"]["models"]["xgboost"]
            or type(card["rounds"]) is not int or not 1 <= card["rounds"] <= lock["recipe"]["rounds"]):
        raise ValueError("monthly bagging must use the locked XGBoost full-refit recipe")
    return card


def fit_folds(prepared, reference, output, fold_numbers):
    started = perf_counter()
    manifest, matrix, labels, keys = load_features(prepared)
    base = _registered_recipe(reference, manifest)
    config = manifest["recipe"]
    feature_names = manifest["features"]
    schedules = {number: (month, training, evaluate)
                 for number, month, training, evaluate in month_folds(keys["months"][:len(labels)])}
    if not fold_numbers or len(set(fold_numbers)) != len(fold_numbers):
        raise ValueError("provide distinct month folds")
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with threadpool_limits(limits=config["threads"]):
        for number in fold_numbers:
            before = perf_counter()
            month, training, evaluate = schedules[number]
            folder = output / f"fold-{number}"
            with new_output(folder):
                record = {
                    "schema_version": "p3.monthly-xgb-fold-lock.v1", "protocol": PROTOCOL,
                    "fold": number, "heldout_month": str(np.datetime64("1970-01", "M") + np.timedelta64(month, "M")),
                    "features_hash": manifest["manifest_hash"], "base_family_hash": base["manifest_hash"],
                    "training_code_sha256": file_hash(Path(__file__)), "recipe": config["models"]["xgboost"]["params"],
                    "fixed_rounds": base["rounds"], "fit_rows": len(training), "validation_rows": len(evaluate),
                    "train_ids_sha256": sha256(keys["ids"][training].tobytes()).hexdigest(),
                    "validation_ids_sha256": sha256(keys["ids"][evaluate].tobytes()).hexdigest(),
                }
                record["manifest_hash"] = content_hash(record)
                write_json(folder / "month-lock.json", record)
                model, rounds = _learn(
                    "xgboost", matrix[training], labels[training], feature_names, config, rounds=base["rounds"],
                )
                validate = _predict("xgboost", model, matrix[evaluate], rounds, feature_names, config["threads"])
                heldout = pa.table({"transaction_id": keys["ids"][evaluate], "is_fraud": labels[evaluate],
                                    "row_index": evaluate, "score": validate})
                pq.write_table(heldout, folder / "validation.parquet", compression="zstd")
                predict = _predict("xgboost", model, matrix[len(labels):], rounds, feature_names, config["threads"])
                np.save(folder / "test.npy", predict, allow_pickle=False)
                model.save_model(str(folder / "model.ubj"))
                del model
                result = {
                    "schema_version": "p3.monthly-xgb-fold-result.v1", "protocol": PROTOCOL,
                    "lock_hash": record["manifest_hash"], "fold": number, "month": record["heldout_month"],
                    "auc": roc_auc_score(labels[evaluate], validate), "fit_rows": len(training),
                    "validation_rows": len(evaluate), "rounds": rounds,
                    "elapsed_seconds": perf_counter() - before,
                    "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    "files": {name: file_hash(folder / name) for name in ("validation.parquet", "test.npy", "model.ubj")},
                }
                result["manifest_hash"] = content_hash(result)
                write_json(folder / "month-result.json", result)
            results.append(result)
            print(f"XGBoost P0 held-out {result['month']} AUC {result['auc']:.6f} ({result['elapsed_seconds']:.0f}s)",
                  file=sys.stderr, flush=True)
    return {"folds": [{"fold": item["fold"], "auc": item["auc"]} for item in results],
            "elapsed_seconds": perf_counter() - started}
