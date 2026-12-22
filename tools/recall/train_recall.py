"""Chronological Snapshot recall study with frozen model and policy before the final evaluation."""
from datetime import date
import json
from pathlib import Path
from time import monotonic

import numpy as np
from sklearn.metrics import average_precision_score, roc_auc_score
import xgboost as xgb

from features_cache import BASE, CATEGORIES, NAMES, ROOT

TARGET = 0.65
EPOCH = date(2018, 1, 1)
CUT = {"fit_end_exclusive": "2018-04-24", "validation_from": "2018-05-01",
       "policy_from": "2018-05-11", "policy_end_exclusive": "2018-05-25", "holdout_from": "2018-06-01"}
THREADS = 4
BINS = 64
CANDIDATES = {
    "snapshot-d5": {"max_depth": 5, "min_child_weight": 8, "scale_pos_weight": 1},
    "snapshot-d7": {"max_depth": 7, "min_child_weight": 10, "scale_pos_weight": 1},
    "snapshot-d5-weighted": {"max_depth": 5, "min_child_weight": 12, "scale_pos_weight": 6},
}

def report(labels, scores, threshold):
    pred = scores >= threshold
    attempts = int(pred.sum())
    positives = int(labels.sum())
    tp = int(labels[pred].sum())
    return {
        "rows": len(labels), "fraud": positives, "threshold": float(threshold),
        "alerts": attempts, "tp": tp, "fp": attempts - tp, "fn": positives - tp,
        "tn": len(labels) - positives - attempts + tp,
        "recall": tp / positives, "precision": tp / attempts if attempts else 0,
        "alert_rate": attempts / len(labels), "average_precision": float(average_precision_score(labels, scores)),
        "roc_auc": float(roc_auc_score(labels, scores)),
    }

def policy(labels, scores, target=TARGET):
    true_scores = scores[labels == 1]
    top = int(np.ceil(target * len(true_scores)))
    threshold = float(np.partition(true_scores, len(true_scores) - top)[-top])
    return report(labels, scores, threshold)

def dt(text):
    return (date.fromisoformat(text) - EPOCH).days * 86400

def main():
    start = monotonic()
    data = np.load(ROOT / "labels.npz")
    clocks, labels, original = (data[k] for k in ("clocks", "labels", "original"))
    matrix = np.load(ROOT / "matrix.npy", mmap_mode="r")
    fit_end, val_start, val_end, policy_end, holdout_start = (
        int(np.searchsorted(clocks, dt(CUT[k]))) for k in CUT
    )
    fit, val, policy_window = slice(0, fit_end), slice(val_start, val_end), slice(val_end, policy_end)
    types = ["c" if name in CATEGORIES else "q" for name in NAMES]
    kwargs = dict(feature_names=NAMES, feature_types=types, nthread=THREADS, max_bin=BINS, enable_categorical=True)
    print(f"Fit {fit_end:,}, validation {val_end-val_start:,}, policy {policy_end-val_end:,}, holdout {len(labels)-holdout_start:,}.", flush=True)
    dtrain = xgb.QuantileDMatrix(matrix[fit], label=labels[fit], **kwargs)
    dval = xgb.QuantileDMatrix(matrix[val], label=labels[val], ref=dtrain, **kwargs)
    print(f"Training matrices ready after {monotonic()-start:.1f}s.", flush=True)
    candidates = {
        "b2-original": {"policy": policy(labels[policy_window], original[policy_window])},
    }
    common = {"tree_method": "hist", "max_bin": BINS, "objective": "binary:logistic", "eval_metric": "aucpr",
              "nthread": THREADS, "eta": 0.12, "lambda": 5, "subsample": .85, "colsample_bytree": .8,
              "max_cat_to_onehot": 4, "max_cat_threshold": 32, "seed": 2026}
    for name, extra in CANDIDATES.items():
        print("Training", name, flush=True)
        full = xgb.train(common | extra, dtrain, num_boost_round=200, evals=[(dval, "validation")],
                         early_stopping_rounds=24, verbose_eval=25)
        best = full[:full.best_iteration + 1]
        best.set_param({"nthread": THREADS})
        best.save_model(ROOT / f"{name}.ubj")
        scores = best.inplace_predict(matrix[policy_window], validate_features=False)
        candidates[name] = {"rounds": best.num_boosted_rounds(), "params": common | extra,
                            "policy": policy(labels[policy_window], scores)}
        print(name, "policy", json.dumps(candidates[name]["policy"]), flush=True)
    trained = sorted(CANDIDATES, key=lambda name: (
        candidates[name]["policy"]["alerts"], -candidates[name]["policy"]["average_precision"]
    ))
    selected = trained[0]
    decision = {"splits_utc": CUT, "recall_goal_policy": TARGET, "policy_candidates": candidates,
                "provisional_single_model": selected,
                "selection": "highest threshold at minimum policy recall, then fewest alerts, tie break AP"}
    (ROOT / "selection.json").write_text(json.dumps(decision, indent=2) + "\n")
    print("Single-estimator comparison ready:", selected, flush=True)


if __name__ == "__main__":
    main()
