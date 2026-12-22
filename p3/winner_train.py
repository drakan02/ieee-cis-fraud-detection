"""Forward validation and full official-train refit for P0 tree models."""
from datetime import datetime, timezone
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
import resource
import sys
from time import perf_counter

from catboost import CatBoostClassifier, FeaturesData, Pool
import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from sklearn.metrics import average_precision_score, roc_auc_score
from threadpoolctl import threadpool_limits
import xgboost as xgb

from p3.ablation import _checked_json
from p3.dataset import EXPECTED_ROWS, content_hash, file_hash, new_output, write_json
from p3.winner_features import PROTOCOL

FAMILIES = ("lightgbm", "xgboost", "catboost")
NATIVE_CATS = {
    "ProductCD", "P_emaildomain", "R_emaildomain", "DeviceType", "card1", "card2", "card3",
    "card5", "card6", "addr1", "addr2", "card_address_code",
    *(f"M{i}" for i in range(1, 10)),
}


def load_features(prepared, *, verify_artifacts=True):
    manifest = _checked_json(prepared / "winner-features.json", "manifest_hash")
    if (manifest["schema_version"] != "p3.winner-features.v1" or manifest["protocol"] != PROTOCOL
            or manifest["feature_code_sha256"] != file_hash(Path(__file__).with_name("winner_features.py"))
            or manifest["recipe_hash"] != content_hash(manifest["recipe"])
            or manifest["test_labels_read"] is not False
            or manifest["train_rows"] != EXPECTED_ROWS["train_transaction.csv"]
            or manifest["test_rows"] != EXPECTED_ROWS["test_transaction.csv"]):
        raise ValueError("P0 features do not match the registered recipe")
    expected = {"features.npy", "keys.npz", "labels.npy", "sample-ids.npy"}
    if set(manifest["artifacts"]) != expected:
        raise ValueError("unexpected P0 feature artifact set")
    if verify_artifacts:
        for name, value in manifest["artifacts"].items():
            if file_hash(prepared / name) != value:
                raise ValueError(f"feature artifact differs: {name}")
    matrix = np.load(prepared / "features.npy", mmap_mode="r", allow_pickle=False)
    labels = np.load(prepared / "labels.npy", allow_pickle=False)
    with np.load(prepared / "keys.npz", allow_pickle=False) as key_file:
        keys = {name: key_file[name] for name in key_file.files}
    rows = manifest["train_rows"] + manifest["test_rows"]
    if (matrix.shape != (rows, len(manifest["features"])) or matrix.dtype != np.float32
            or labels.shape != (manifest["train_rows"],)
            or not np.isin(labels, [0, 1]).all()
            or any(values.shape != (rows,) for values in keys.values())):
        raise ValueError("P0 feature matrix/target alignment failed")
    return manifest, matrix, labels, keys


def forward_splits(month_index):
    months = np.unique(month_index)
    if len(months) != 6 or not np.all(np.diff(months) == 1) or np.any(np.diff(month_index) < 0):
        raise ValueError(f"expected six consecutive, chronological train months, got {months.tolist()}")
    for train_months, gap_months, valid_months in ((2, 2, 2), (4, 1, 1)):
        first_valid = train_months + gap_months
        train_end = int(np.searchsorted(month_index, months[train_months]))
        valid_begin = int(np.searchsorted(month_index, months[first_valid]))
        valid_end = int(np.searchsorted(month_index, months[first_valid + valid_months - 1], side="right"))
        yield f"{train_months}-{gap_months}-{valid_months}", slice(0, train_end), slice(valid_begin, valid_end)


def _cat_frame(matrix, names):
    cat_cols = [i for i, name in enumerate(names) if name in NATIVE_CATS]
    num_cols = [i for i, name in enumerate(names) if name not in NATIVE_CATS]
    categorical = np.empty((len(matrix), len(cat_cols)), dtype=object)
    for j, index in enumerate(cat_cols):
        values = np.nan_to_num(matrix[:, index], nan=-1.).astype(np.int64)
        vocabulary = np.array([str(i).encode("ascii") for i in range(-1, int(values.max()) + 1)], dtype=object)
        categorical[:, j] = vocabulary[values + 1]
    return FeaturesData(
        num_feature_data=np.ascontiguousarray(matrix[:, num_cols]),
        cat_feature_data=categorical,
        num_feature_names=[names[i] for i in num_cols], cat_feature_names=[names[i] for i in cat_cols],
    )


def _learn(family, train, y, names, cfg, *, valid=None, y_valid=None, rounds=None):
    recipe = cfg["models"][family]
    n_threads = cfg["threads"]
    steps = rounds or recipe["rounds"]
    params = recipe["params"].copy()
    if family == "lightgbm":
        categorical = [name for name in names if name in NATIVE_CATS]
        model_params = {**params, "num_threads": n_threads, "seed": cfg["seed"],
                        "objective": "binary", "metric": "auc", "verbosity": -1,
                        "deterministic": True, "force_col_wise": True}
        training = lgb.Dataset(train, label=y, feature_name=names, categorical_feature=categorical)
        validation = (lgb.Dataset(valid, label=y_valid, reference=training) if valid is not None else None)
        callbacks = [lgb.log_evaluation(100)]
        if validation is not None:
            callbacks.append(lgb.early_stopping(recipe["early_stop"], verbose=False))
        model = lgb.train(model_params, training, num_boost_round=steps,
                          valid_sets=[validation] if validation is not None else None, callbacks=callbacks)
        return model, model.best_iteration or model.current_iteration()

    if family == "xgboost":
        max_bin = params["max_bin"]
        training = xgb.QuantileDMatrix(train, label=y, nthread=n_threads, max_bin=max_bin)
        validation = (xgb.QuantileDMatrix(valid, label=y_valid, ref=training, nthread=n_threads, max_bin=max_bin)
                      if valid is not None else None)
        model_params = {**params, "nthread": n_threads, "seed": cfg["seed"], "objective": "binary:logistic",
                        "eval_metric": "auc", "tree_method": "hist", "device": "cpu"}
        model = xgb.train(model_params, training, num_boost_round=steps,
                          evals=[(validation, "gap_validation")] if validation is not None else (),
                          early_stopping_rounds=recipe["early_stop"] if validation is not None else None,
                          verbose_eval=100)
        return model, model.best_iteration + 1 if validation is not None else model.num_boosted_rounds()

    if family == "catboost":
        training = Pool(_cat_frame(train, names), y, thread_count=n_threads)
        validation = Pool(_cat_frame(valid, names), y_valid, thread_count=n_threads) if valid is not None else None
        model = CatBoostClassifier(
            **params, iterations=steps, thread_count=n_threads, random_seed=cfg["seed"],
            loss_function="Logloss", eval_metric="AUC", allow_writing_files=False, has_time=True,
            task_type="CPU", verbose=100,
        )
        model.fit(training, eval_set=validation, use_best_model=validation is not None,
                  early_stopping_rounds=recipe["early_stop"] if validation is not None else None)
        return model, model.tree_count_
    raise ValueError(f"unsupported family: {family}")


def _predict(family, model, matrix, rounds, names, n_threads):
    if family == "lightgbm":
        values = model.predict(matrix, num_iteration=rounds, num_threads=n_threads)
    elif family == "xgboost":
        values = model.inplace_predict(matrix, iteration_range=(0, rounds))
    else:
        data = Pool(_cat_frame(matrix, names), thread_count=n_threads)
        values = model.predict_proba(data, ntree_end=rounds, thread_count=n_threads)[:, 1]
    result = np.asarray(values, dtype=np.float64)
    if result.shape != (len(matrix),) or not np.isfinite(result).all() or not ((0 <= result) & (result <= 1)).all():
        raise ValueError("invalid P0 score coverage or bounds")
    return result


def _columns(matrix, row_slice, indices):
    subset = matrix[row_slice]
    return np.ascontiguousarray(subset[:, indices]) if indices is not None else subset


def _fit_window(family, matrix, y, names, cfg, train, valid, indices=None):
    started = perf_counter()
    train_matrix = _columns(matrix, train, indices)
    valid_matrix = _columns(matrix, valid, indices)
    model, rounds = _learn(family, train_matrix, y[train], names, cfg, valid=valid_matrix, y_valid=y[valid])
    predictions = _predict(family, model, valid_matrix, rounds, names, cfg["threads"])
    return predictions, {
        "rounds": rounds, "average_precision": average_precision_score(y[valid], predictions),
        "roc_auc": roc_auc_score(y[valid], predictions), "elapsed_seconds": perf_counter() - started,
    }


def train(prepared, family, output):
    started = perf_counter()
    manifest, matrix, y, keys = load_features(prepared)
    cfg = manifest["recipe"]
    names = manifest["features"]
    validation = list(forward_splits(keys["months"][:len(y)]))
    folds, tables = {}, []
    with new_output(output), threadpool_limits(limits=cfg["threads"]):
        run_lock = {
            "schema_version": "p3.winner-family-lock.v1", "protocol": PROTOCOL, "family": family,
            "registered_utc": datetime.now(timezone.utc).isoformat(),
            "feature_manifest_hash": manifest["manifest_hash"], "recipe": cfg["models"][family],
            "training_code_sha256": file_hash(Path(__file__)),
            "threads": cfg["threads"],
            "validation": [{"name": fold, "train_stop": train_slice.stop,
                            "validation_start": valid_slice.start, "validation_stop": valid_slice.stop}
                           for fold, train_slice, valid_slice in validation],
        }
        run_lock["manifest_hash"] = content_hash(run_lock)
        write_json(output / "family-lock.json", run_lock)

        for name, train_slice, valid in validation:
            values, results = _fit_window(family, matrix, y, names, cfg, train_slice, valid)
            folds[name] = {"batch": results, "fit_rows": train_slice.stop, "validation_rows": len(values)}
            record = {
                "window": pa.repeat(name, len(values)), "transaction_id": keys["ids"][valid],
                "transaction_dt": keys["timestamps"][valid], "is_fraud": y[valid], "score": values,
            }
            print(f"{family} {name} batch AUC={results['roc_auc']:.6f} rounds={results['rounds']}",
                  file=sys.stderr, flush=True)
            if family == "lightgbm":
                base = manifest["base_features"]
                control, summary = _fit_window(family, matrix, y, base, cfg, train_slice, valid, range(len(base)))
                folds[name]["row_control"] = summary
                record["row_control_score"] = control
                print(f"{family} {name} row-control AUC={summary['roc_auc']:.6f}", file=sys.stderr, flush=True)
            tables.append(pa.table(record))
        pq.write_table(pa.concat_tables(tables), output / "validation-scores.parquet", compression="zstd")

        rounds = int(np.median([record["batch"]["rounds"] for record in folds.values()]))
        model, fitted = _learn(family, matrix[:len(y)], y, names, cfg, rounds=rounds)
        filename = {"xgboost": "model.ubj", "lightgbm": "model.txt", "catboost": "model.cbm"}[family]
        model.save_model(str(output / filename))
        test_scores = _predict(family, model, matrix[len(y):], fitted, names, cfg["threads"])
        np.save(output / "test-scores.npy", test_scores, allow_pickle=False)
        result = {
            "schema_version": "p3.winner-family-report.v1", "family": family, "protocol": PROTOCOL,
            "lock_hash": run_lock["manifest_hash"], "features_hash": manifest["manifest_hash"],
            "folds": folds, "fit_rows": len(y), "rounds": fitted,
            "test_rows": len(test_scores), "test_ids_sha256": sha256(keys["ids"][len(y):].tobytes()).hexdigest(),
            "versions": {name: version(name) for name in ("lightgbm", "xgboost-cpu", "catboost", "numpy", "pyarrow")},
            "artifacts": {name: file_hash(output / name) for name in
                          (filename, "validation-scores.parquet", "test-scores.npy")},
            "elapsed_seconds": perf_counter() - started,
            "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        }
        result["manifest_hash"] = content_hash(result)
        write_json(output / "family-report.json", result)
    return {"report": str(output / "family-report.json"), "family": family, "folds": folds, "rounds": fitted}
