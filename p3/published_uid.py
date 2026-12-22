"""Pinned public UID lookups and batch score aggregation for P0."""
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from sklearn.metrics import roc_auc_score

from p3.ablation import _checked_json
from p3.competition import PRIVATE_ROC_AUC_TARGET, verify_submission, write_submission
from p3.dataset import content_hash, file_hash, new_output, write_json
from p3.monthly_winner import month_folds
from p3.winner_blend import _apply, _prior
from p3.winner_features import PROTOCOL
from p3.winner_train import forward_splits, load_features

COMMIT = "433b01652bc1f3165048c55912b99fa8c633d583"
SOURCES = {
    "v1": ("uid-v1.csv", "uids_v1_no_multiuid_cleaning.csv",
           "4dbf6b01d494a8bd240891fc01df6c2be2e897c3e8d1541684ab2fcbe00eed63"),
    "v4": ("uid-v4.csv", "uids_v4_no_multiuid_cleaning.csv",
           "166cebfb3dfc25f6b26eb2fc10842d3b10814238fef9da6cc9a727b8418c09fb"),
}
BASE_URL = f"https://raw.githubusercontent.com/atschalz/dc_tabeval/{COMMIT}/datasets/ieee-fraud-detection"
REFERENCE = "https://arxiv.org/html/2407.02112#A2"


def load_uid_sources(folder, ids):
    maps, records = {}, {}
    for version, (filename, remote, expected) in SOURCES.items():
        path = folder / filename
        if file_hash(path) != expected:
            raise ValueError(f"unexpected public UID map: {version}")
        frame = pd.read_csv(path, usecols=["TransactionID", "uid"],
                            dtype={"TransactionID": np.int64, "uid": np.float64})
        if frame["TransactionID"].duplicated().any() or not np.isin(frame["TransactionID"], ids).all():
            raise ValueError(f"UID map must be a unique subset of the original transactions: {version}")
        order = pd.Index(frame["TransactionID"]).get_indexer(ids)
        present = order >= 0
        values = np.full(len(ids), np.nan)
        values[present] = frame["uid"].to_numpy()[order[present]]
        mapped = np.isfinite(values) & (values > 0)
        if np.any(values[mapped] != np.floor(values[mapped])):
            raise ValueError(f"non-integral UID in {version}")
        _, inverse = np.unique(values[mapped], return_inverse=True)
        groups = np.full(len(ids), -1, dtype=np.int32)
        groups[mapped] = inverse
        maps[version] = groups
        records[version] = {"url": f"{BASE_URL}/{remote}", "sha256": expected,
                            "mapping_rows": len(frame), "positive_uid_rows": int(mapped.sum())}
    return maps, records


@dataclass(frozen=True)
class UIDPass:
    positions: np.ndarray
    group_index: np.ndarray
    counts: np.ndarray
    counts_labeled: np.ndarray
    mixed_labels: np.ndarray


def _linked_window(train, evaluate, maps, y):
    labeled_rows = np.r_[np.ones(len(train), dtype=bool), np.zeros(len(evaluate), dtype=bool)]
    labels = np.r_[y, np.zeros(len(evaluate), dtype=np.int8)]
    result = {}
    for variant, groups in maps.items():
        values = np.r_[groups[train], groups[evaluate]]
        positions = np.flatnonzero(values >= 0)
        _, group_index = np.unique(values[positions], return_inverse=True)
        counts = np.bincount(group_index)
        known = np.bincount(group_index, weights=labeled_rows[positions], minlength=len(counts))
        positives = np.bincount(group_index, weights=labels[positions], minlength=len(counts))
        result[variant] = UIDPass(positions, group_index, counts, known, (positives > 0) & (positives < known))
    return result


def postprocess(scores, labels, links, order, *, weight=1., preserve_train=False, homogeneous=False):
    """Paper postprocessing is order=(v4,v1), unit weight and mutable train scores."""
    values = np.r_[labels.astype(np.float64), scores]
    for version in order:
        link = links[version]
        group = link.group_index
        pos = link.positions
        averages = np.bincount(group, weights=values[pos], minlength=len(link.counts)) / link.counts
        change = (pos >= len(labels)) if preserve_train else np.ones(len(pos), dtype=bool)
        if homogeneous:
            change &= ~link.mixed_labels[group]
        selected = pos[change]
        values[selected] += weight * (averages[group[change]] - values[selected])
    return np.clip(values[len(labels):], 0, 1)


def _reference_scores(scores, labels, keys, fit, evaluate, recipe):
    if (recipe["blend"], recipe["uid_aggregation"], recipe["prior_family"]) != ("xgboost", None, "primary"):
        raise ValueError("published UID experiment requires the registered XGBoost reference")
    count, rate = _prior(keys, fit, evaluate, labels)
    return _apply(scores, None, recipe["smoothing"], recipe["uid_prior"],
                  count, rate, recipe["prior_shrink"])


def _xgb_val(folder, manifest, labels, keys):
    card = _checked_json(folder / "family-report.json", "manifest_hash")
    if card["family"] != "xgboost" or card["features_hash"] != manifest["manifest_hash"]:
        raise ValueError("reference XGBoost family does not match features")
    path = folder / "validation-scores.parquet"
    if file_hash(path) != card["artifacts"]["validation-scores.parquet"]:
        raise ValueError("reference validation artifact has changed")
    table = pq.read_table(path)
    for name, fit, evaluate in forward_splits(keys["months"][:len(labels)]):
        mask = table["window"].to_numpy() == name
        if (not np.array_equal(table["transaction_id"].to_numpy()[mask], keys["ids"][evaluate])
                or not np.array_equal(table["is_fraud"].to_numpy()[mask], labels[evaluate])):
            raise ValueError(f"wrong validation cohort for {name}")
        yield name, fit, evaluate, table["score"].to_numpy()[mask]


def _recipes():
    # The exact paper recipe comes first among ties.
    yield {"order": ["v4", "v1"], "weight": 1., "preserve_train": False, "homogeneous": False, "seed_score": "raw"}
    for order in (["v4"], ["v1"], ["v1", "v4"], ["v4", "v1"]):
        for weight in (.25, .5, .75, 1.):
            for train, consistent in ((True, True), (False, True)):
                for seed in ("raw", "reference"):
                    yield {"order": order, "weight": weight, "preserve_train": train, "homogeneous": consistent,
                           "seed_score": seed}


def _numeric_inputs(folder, feature_manifest, labels, keys):
    report = _checked_json(folder / "numeric-report.json", "manifest_hash")
    lock = _checked_json(folder / "numeric-lock.json", "manifest_hash")
    expected_test_ids = sha256(keys["ids"][len(labels):].tobytes()).hexdigest()
    if (report["schema_version"] != "p3.numeric-lgbm-report.v1" or report["protocol"] != PROTOCOL
            or report["lock_hash"] != lock["manifest_hash"]
            or lock["feature_manifest_hash"] != feature_manifest["manifest_hash"]
            or report["test_ids_sha256"] != expected_test_ids or report["fit_rows"] != len(labels)):
        raise ValueError("numeric LightGBM belongs to a different P0 run")
    for name in ("validation.parquet", "test.npy"):
        if file_hash(folder / name) != report["artifacts"][name]:
            raise ValueError(f"changed numeric LightGBM artifact: {name}")
    table = pq.read_table(folder / "validation.parquet")
    val = {}
    for name, _, evaluate in forward_splits(keys["months"][:len(labels)]):
        mask = table["window"].to_numpy() == name
        if (not np.array_equal(table["transaction_id"].to_numpy()[mask], keys["ids"][evaluate])
                or not np.array_equal(table["is_fraud"].to_numpy()[mask], labels[evaluate])):
            raise ValueError(f"numeric LGBM cohort differs: {name}")
        val[name] = table["score"].to_numpy()[mask]
    test = np.load(folder / "test.npy", allow_pickle=False)
    if test.shape != (len(keys["ids"]) - len(labels),) or not np.isfinite(test).all():
        raise ValueError("invalid numeric LGBM test scores")
    return report, val, test


def validate(prepared, reference, finalist, folder, numeric):
    manifest, _, labels, keys = load_features(prepared)
    maps, source = load_uid_sources(folder, keys["ids"])
    lock = _checked_json(finalist / "submission-lock.json", "manifest_hash")
    receipt = _checked_json(finalist / "winner-report.json", "manifest_hash")
    if (lock["manifest_hash"] != receipt["submission_lock_hash"]
            or manifest["manifest_hash"] != lock["feature_manifest_hash"]
            or lock["recipe"] != receipt["selection"]["recipe"]):
        raise ValueError("reference finalist lock differs")
    numeric_report, numeric_scores, numeric_test = _numeric_inputs(numeric, manifest, labels, keys)
    windows, summary = {}, {}
    for name, fit, evaluate, scores in _xgb_val(reference, manifest, labels, keys):
        ref_scores = _reference_scores(scores, labels, keys, fit, evaluate, lock["recipe"])
        links = _linked_window(np.arange(len(labels))[fit], np.arange(len(labels))[evaluate], maps, labels[fit])
        windows[name] = (links, fit, evaluate, scores, numeric_scores[name])
        summary[name] = {"rows": len(scores), "raw_xgb_auc": roc_auc_score(labels[evaluate], scores),
                         "numeric_lgbm_auc": roc_auc_score(labels[evaluate], numeric_scores[name]),
                         "previous_finalist_auc": roc_auc_score(labels[evaluate], ref_scores)}
    results = []
    weights = (0., .15, .30, .50, 1.)
    seeds = {}
    for name, (_, fit, evaluate, xgb, lgbm) in windows.items():
        for lgbm_weight in weights:
            blended = (1 - lgbm_weight) * xgb + lgbm_weight * lgbm
            seeds[name, lgbm_weight, "raw"] = blended
            seeds[name, lgbm_weight, "reference"] = _reference_scores(blended, labels, keys, fit, evaluate, lock["recipe"])
    for recipe in _recipes():
        for lgbm_weight in weights:
            folds = {}
            for name, (links, fit, evaluate, _, _) in windows.items():
                seed = seeds[name, lgbm_weight, recipe["seed_score"]]
                modified = postprocess(seed, labels[fit], links, recipe["order"], weight=recipe["weight"],
                                       preserve_train=recipe["preserve_train"], homogeneous=recipe["homogeneous"])
                folds[name] = roc_auc_score(labels[evaluate], modified)
            results.append({"recipe": {**recipe, "lgbm_weight": lgbm_weight},
                            "auc": folds, "mean_auc": float(np.mean(list(folds.values())))})
    eligible = [item for item in results if
                all(item["auc"][name] >= record["previous_finalist_auc"] for name, record in summary.items())]
    best = max(eligible, key=lambda item: item["mean_auc"]) if eligible else None
    return manifest, labels, keys, maps, source, lock, summary, results, best, numeric_report, numeric_test


def _monthly_scores(folder, features, baseline_hash, labels, keys):
    prediction, reports = [], []
    oof = np.empty(len(labels), dtype=np.float64)
    for number, _, train, evaluate in month_folds(keys["months"][:len(labels)]):
        inner = folder / f"fold-{number}"
        lock = _checked_json(inner / "month-lock.json", "manifest_hash")
        result = _checked_json(inner / "month-result.json", "manifest_hash")
        if (lock["features_hash"] != features["manifest_hash"] or lock["base_family_hash"] != baseline_hash
                or lock["manifest_hash"] != result["lock_hash"] or result["fold"] != number
                or lock["train_ids_sha256"] != sha256(keys["ids"][train].tobytes()).hexdigest()
                or lock["validation_ids_sha256"] != sha256(keys["ids"][evaluate].tobytes()).hexdigest()):
            raise ValueError(f"registered monthly fold differs: {number}")
        for name in ("validation.parquet", "test.npy"):
            if file_hash(inner / name) != result["files"][name]:
                raise ValueError(f"changed monthly fold artifact: {number}/{name}")
        table = pq.read_table(inner / "validation.parquet")
        if (not np.array_equal(table["row_index"].to_numpy(), evaluate)
                or not np.array_equal(table["is_fraud"].to_numpy(), labels[evaluate])
                or not np.array_equal(table["transaction_id"].to_numpy(), keys["ids"][evaluate])):
            raise ValueError(f"unaligned monthly OOF: {number}")
        oof[evaluate] = table["score"].to_numpy()
        values = np.load(inner / "test.npy", allow_pickle=False)
        if values.shape != (len(keys["ids"]) - len(labels),) or not np.isfinite(values).all():
            raise ValueError(f"invalid monthly test scores: {number}")
        prediction.append(values)
        reports.append(result)
    raw_cv = roc_auc_score(labels, oof)
    return np.mean(prediction, axis=0), {
        "raw_oof_auc": raw_cv, "scope": "leave_one_month_out_may_fit_later_train_months",
        "folds": [{field: row[field] for field in ("month", "auc", "rounds", "manifest_hash")} for row in reports],
    }


def run(prepared, reference, finalist, folder, numeric, monthly, output):
    (manifest, labels, keys, maps, source, prior_lock, summary, trials, selected,
     numeric_report, numeric_test) = validate(prepared, reference, finalist, folder, numeric)
    if selected is None:
        with new_output(output):
            report = {"schema_version": "p3.published-uid-report.v1", "validation": summary, "trials": trials,
                      "sources": source, "selection": None, "reason": "no improvement on both windows"}
            report["manifest_hash"] = content_hash(report)
            write_json(output / "report.json", report)
        return {"report": str(output / "report.json"), "selection": None}

    start = len(labels)
    train, evaluate = np.arange(start), np.arange(start, len(keys["ids"]))
    card = _checked_json(reference / "family-report.json", "manifest_hash")
    raw_path = reference / "test-scores.npy"
    if card["manifest_hash"] != prior_lock["family_manifests"]["xgboost"] or file_hash(raw_path) != card["artifacts"]["test-scores.npy"]:
        raise ValueError("reference official test artifact differs")
    raw = np.load(raw_path, allow_pickle=False)
    monthly_test, monthly_report = _monthly_scores(monthly, manifest, card["manifest_hash"], labels, keys)
    rule = selected["recipe"]
    beta = rule["lgbm_weight"]
    links = _linked_window(train, evaluate, maps, labels)
    lock = {
        "schema_version": "p3.published-uid-submission-lock.v1", "protocol": PROTOCOL,
        "feature_manifest_hash": manifest["manifest_hash"], "previous_finalist_lock_hash": prior_lock["manifest_hash"],
        "sources": source, "reference_paper": REFERENCE, "reference_repository_commit": COMMIT,
        "numeric_lgbm_hash": numeric_report["manifest_hash"], "monthly": monthly_report,
        "selection": selected, "primary": "submission-published-uid.csv",
        "test_labels_read": False,
        "selection_criterion": "mean ROC-AUC on two gapped windows, both at least the previous finalist",
        "score_propagation_scope": "fit-window labels and evaluation scores; positive UID maps only",
        "code_sha256": file_hash(Path(__file__)), "target_private_roc_auc": PRIVATE_ROC_AUC_TARGET,
    }
    lock["manifest_hash"] = content_hash(lock)
    with new_output(output):
        write_json(output / "submission-lock.json", lock)
        values = {"submission-published-uid.csv": raw, "submission-monthly-uid.csv": monthly_test}
        sample_ids = np.load(prepared / "sample-ids.npy", allow_pickle=False)
        test_ids = keys["ids"][evaluate]
        order = pd.Index(test_ids).get_indexer(sample_ids)
        if len(sample_ids) != len(evaluate) or not np.all(order >= 0) or len(np.unique(order)) != len(evaluate):
            raise ValueError("sample order is not a permutation of official test IDs")
        submissions = {}
        for filename, seed in values.items():
            combined = (1 - beta) * seed + beta * numeric_test
            if rule["seed_score"] == "reference":
                combined = _reference_scores(combined, labels, keys, slice(0, start), slice(start, None), prior_lock["recipe"])
            pred = postprocess(combined, labels, links, rule["order"], weight=rule["weight"],
                               preserve_train=rule["preserve_train"], homogeneous=rule["homogeneous"])
            path = output / filename
            write_submission(path, sample_ids, pred[order])
            verify_submission(path, sample_ids, pred[order])
            submissions[filename] = {"sha256": file_hash(path), "rows": len(pred)}
        report = {
            "schema_version": "p3.published-uid-report.v1", "protocol": PROTOCOL,
            "submission_lock_hash": lock["manifest_hash"],
            "selected": selected, "validation": summary, "trials": trials, "trials_count": len(trials),
            "exact_neurips_recipe_on_current_xgb": trials[0], "numeric_lgbm_validation": numeric_report["validation"],
            "monthly": monthly_report, "sources": source, "submissions": submissions,
            "test_rows": len(evaluate), "test_labels_read": False, "private_scores": None,
        }
        report["manifest_hash"] = content_hash(report)
        write_json(output / "report.json", report)
    return {"report": str(output / "report.json"), "selection": selected, "comparison": summary,
            "monthly_oof_auc": monthly_report["raw_oof_auc"], "submissions": submissions}
