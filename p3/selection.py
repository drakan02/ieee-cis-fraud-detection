"""Compare tuned trees and temporal ensembles on the exact same OOF events."""
from hashlib import sha256
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.optimize import minimize
from scipy.special import expit, logit
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import log_loss

from p3.ablation import _checked_json, _load_control
from p3.baseline import _metrics, _split_manifest
from p3.bootstrap import paired_ap_interval
from p3.dataset import content_hash, file_hash, id_bytes, new_output, write_json
from p3.derived import profile_spec
from p3.estimators import TREE_FAMILIES
from p3.features import SECONDS_PER_DAY
from p3.protocol import KEYS, validate_prepared

BASELINE = "b2"
EQUAL = "blend-equal"
SIMPLEX = "blend-fitted"
STACK = "stack-logistic"
META_ARMS = (EQUAL, SIMPLEX, STACK)
EPSILON = 1e-7


def equal_meta(n):
    return {"kind": "weights", "weights": [1 / n] * n}


def _logits(values):
    return logit(np.clip(values, EPSILON, 1 - EPSILON))


def fit_meta(kind, matrix, labels):
    n = matrix.shape[1]
    if kind == EQUAL:
        return equal_meta(n)
    if kind == SIMPLEX:
        initial = np.full(n, 1 / n)

        def objective(weights):
            scores = matrix @ weights
            return log_loss(labels, np.clip(scores, EPSILON, 1 - EPSILON)) + 0.005 * np.sum((weights - initial) ** 2)

        def gradient(weights):
            scores = np.clip(matrix @ weights, EPSILON, 1 - EPSILON)
            residual = (scores - labels) / (scores * (1 - scores))
            return (matrix.T @ residual) / len(labels) + 0.01 * (weights - initial)

        fit = minimize(objective, initial, jac=gradient, method="SLSQP", bounds=[(0, 1)] * n,
                       constraints={"type": "eq", "fun": lambda weights: weights.sum() - 1},
                       options={"maxiter": 100, "ftol": 1e-10})
        if not fit.success:
            raise ValueError(f"simplex fit failed: {fit.message}")
        weights = np.clip(fit.x, 0, 1)
        return {"kind": "weights", "weights": (weights / weights.sum()).tolist()}
    if kind == STACK:
        model = LogisticRegression(C=0.1, max_iter=500, random_state=42).fit(_logits(matrix), labels)
        return {"kind": "logistic", "weights": model.coef_[0].tolist(), "intercept": float(model.intercept_[0])}
    raise ValueError(f"unknown meta recipe: {kind}")


def apply_meta(recipe, matrix):
    if recipe["kind"] == "weights":
        return np.clip(matrix @ recipe["weights"], 0, 1)
    if recipe["kind"] == "logistic":
        return expit(_logits(matrix) @ recipe["weights"] + recipe["intercept"])
    raise ValueError(f"unsupported meta recipe: {recipe['kind']}")


def eligible_meta_rows(fold_index, timestamps, fold, cutoff, delay):
    return (fold_index < fold) & (timestamps < cutoff) & (timestamps + delay <= cutoff)


def temporal_meta(matrix, oof, split):
    labels = oof["is_fraud"].to_numpy()
    timestamps = oof["transaction_dt"].to_numpy()
    fold_index = oof["fold"].to_numpy()
    delay = split["config"]["label_delay_seconds"]
    predictions = {name: np.empty(len(oof), dtype=np.float64) for name in META_ARMS}
    lineage = []
    for fold, record in enumerate(split["folds"]):
        cutoff = record["outer_cutoff_dt"]
        fit_rows = eligible_meta_rows(fold_index, timestamps, fold, cutoff, delay)
        use_history = 0 < labels[fit_rows].sum() < fit_rows.sum()
        evaluate = fold_index == fold
        ids = oof["transaction_id"].filter(pa.array(fit_rows))
        parents = {
            "fold": fold, "cutoff": cutoff, "training_rows": int(fit_rows.sum()),
            "training_positives": int(labels[fit_rows].sum()),
            "training_ids_sha256": sha256(id_bytes(ids)).hexdigest(),
            "fit_folds": np.unique(fold_index[fit_rows]).tolist(),
            "warmup_fallback_equal": bool(not use_history),
        }
        parents["recipes"] = {}
        for name in META_ARMS:
            recipe = fit_meta(name, matrix[fit_rows], labels[fit_rows]) if use_history else equal_meta(matrix.shape[1])
            predictions[name][evaluate] = apply_meta(recipe, matrix[evaluate])
            parents["recipes"][name] = recipe
        lineage.append(parents)
    return predictions, lineage


def _read_search(parent, family, b2, b2_report, keys):
    folder = parent / family
    run = _checked_json(folder / "run-spec.json", "run_identity_hash")
    metrics = _checked_json(folder / "metrics.json", "manifest_hash")
    path = folder / "oof.parquet"
    if (run["schema_version"] != "p3.nested-tree-run.v1" or metrics["schema_version"] != "p3.nested-tree-metrics.v1"
            or run["family"] != family or metrics["family"] != family
            or run["baseline_run_identity"] != b2["run_identity_hash"]
            or run["baseline_manifest_hash"] != b2_report["manifest_hash"]
            or metrics["run_identity_hash"] != run["run_identity_hash"] or file_hash(path) != metrics["oof_sha256"]
            or metrics["oof_id_sha256"] != b2_report["oof_transaction_ids_sha256"]
            or run["search_config_hash"] != content_hash(run["search_config"])
            or run["retrospective_report_labels_read"] is not False):
        raise ValueError(f"search lineage failed for {family}")
    for filename in ("search.py", "derived.py"):
        if file_hash(Path(__file__).with_name(filename)) != run["code_sha256"][filename]:
            raise ValueError(f"search code has changed for {family}: {filename}")
    oof = pq.read_table(path)
    if not keys.equals(oof.select(keys.column_names)):
        raise ValueError(f"unaligned OOF for {family}")
    return oof["score"].to_numpy(), run, metrics


def _summary(labels, scores, keys, budget):
    stats = _metrics(labels, scores, keys, budget)
    return {
        **{name: stats[name] for name in ("average_precision", "roc_auc", "coverage", "rows", "positives")},
        "recall_at_1pct": stats["daily_budgets_bps"]["100"]["recall"],
        "precision_at_1pct": stats["daily_budgets_bps"]["100"]["precision"],
    }


def select_arm(summaries):
    baseline = summaries[BASELINE]
    fields = ("average_precision", "roc_auc", "recall_at_1pct", "coverage")
    eligible = [name for name, stats in summaries.items()
                if all(stats[key] >= baseline[key] for key in fields)]
    return min(eligible, key=lambda name: (
        -summaries[name]["average_precision"], -summaries[name]["roc_auc"],
        -summaries[name]["recall_at_1pct"], name != BASELINE, name,
    ))


def run(prepared, split_path, baseline, search_runs, output):
    prepared_info = validate_prepared(prepared)
    split = _split_manifest(split_path, prepared_info)
    b2, b2_report, control, baseline_metrics = _load_control(baseline, prepared_info, split, profile_spec("snapshot"))
    keys = control.select([*KEYS, "fold", "is_fraud"])
    labels = keys["is_fraud"].to_numpy()
    searches = {family: _read_search(search_runs, family, b2, b2_report, keys) for family in TREE_FAMILIES}
    if len({run["search_config_hash"] for _, run, _ in searches.values()}) != 1:
        raise ValueError("tuned families must share the locked search plan")
    matrix = np.column_stack([searches[family][0] for family in TREE_FAMILIES])
    meta, lineage = temporal_meta(matrix, keys, split)
    predictions = {BASELINE: control["score"].to_numpy(),
                   **{family: searches[family][0] for family in TREE_FAMILIES}, **meta}
    budgets = b2["config"]["daily_budget_bps"]
    fold_index = keys["fold"].to_numpy()
    summaries = {}
    for name, scores in predictions.items():
        summaries[name] = _summary(labels, scores, keys, budgets)
        summaries[name]["folds"] = []
        for i in range(len(split["folds"])):
            mask = fold_index == i
            summaries[name]["folds"].append(_summary(labels[mask], scores[mask], keys.filter(mask), budgets))

    winner = select_arm(summaries)
    times = keys["transaction_dt"].to_numpy()
    interval = paired_ap_interval(labels, predictions[BASELINE], predictions[winner], times // SECONDS_PER_DAY,
                                  block_days=7, resamples=2_000, seed=b2["config"]["seed"])
    control_recipe = {
        "family": "xgboost", "recipe": {"name": "b2", "profile": "snapshot", "params": {}},
        "rounds": baseline_metrics["folds"][-1]["fit"]["selected_rounds"],
    }
    # Last inner fold is closest to pre-calibration refit and fixes each component before the holdout.
    finalists = [{
        "family": family, "recipe": searches[family][2]["folds"][-1]["selected_recipe"],
        "rounds": searches[family][2]["folds"][-1]["selected_rounds"],
    } for family in TREE_FAMILIES if winner == family or winner in META_ARMS]
    cutoff = split["cutoffs"]["calibration_start"]
    mature = eligible_meta_rows(fold_index, times, len(split["folds"]), cutoff, split["config"]["label_delay_seconds"])
    final_meta = (fit_meta(winner, matrix[mature], labels[mature]) if winner in META_ARMS else equal_meta(1))
    history_ids = keys["transaction_id"].filter(pa.array(mature))

    with new_output(output):
        wide = keys
        for name, scores in predictions.items():
            wide = wide.append_column(f"score_{name}", pa.array(scores))
        pq.write_table(wide, output / "paired_development_oof.parquet", compression="zstd")
        decision = {
            "schema_version": "p3.development-selection.v1", "scope": "exploratory_locked_development",
            "prepared_manifest_hash": prepared_info["manifest_hash"], "split_manifest_hash": split["manifest_hash"],
            "baseline_manifest_hash": b2_report["manifest_hash"], "config": b2["config"], "runtime": b2["runtime"],
            "search_manifests": {family: searches[family][2]["manifest_hash"] for family in TREE_FAMILIES},
            "code_sha256": {name: file_hash(Path(__file__).with_name(name))
                            for name in ("selection.py", "search.py", "derived.py", "bootstrap.py")},
            "primary_metric": "average_precision",
            "selection_rule": "max pooled AP with B2 AUC, recall at daily 1% and coverage as minimums",
            "summaries": summaries, "selected_arm": winner, "development_interval": interval,
            "oof_sha256": file_hash(output / "paired_development_oof.parquet"),
            "meta_input_order": list(TREE_FAMILIES), "oof_meta_lineage": lineage,
            "precalibration_meta_fit": {"cutoff": cutoff, "rows": int(mature.sum()),
                                        "ids_sha256": sha256(id_bytes(history_ids)).hexdigest()},
            "baseline_refit": {"components": [control_recipe], "meta": equal_meta(1)},
            "candidate_refit": {"components": finalists or [control_recipe], "meta": final_meta},
            "retrospective_report_labels_read": False,
        }
        decision["manifest_hash"] = content_hash(decision)
        write_json(output / "selection.json", decision)
    return {"report": str(output / "selection.json"), "selected_arm": winner,
            "scores": {key: {name: values[name] for name in ("average_precision", "roc_auc", "recall_at_1pct")}
                       for key, values in summaries.items()}, "development_interval": interval}
