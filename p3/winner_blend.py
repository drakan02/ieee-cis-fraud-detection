"""Select a P0 ensemble and UID postprocessing on forward validation only."""
from hashlib import sha256
from pathlib import Path
from time import perf_counter

import numpy as np
import pyarrow.parquet as pq
from scipy.stats import rankdata
from sklearn.metrics import average_precision_score, roc_auc_score

from p3.ablation import _checked_json
from p3.competition import PRIVATE_ROC_AUC_TARGET, verify_submission, write_submission
from p3.dataset import content_hash, file_hash, new_output, write_json
from p3.winner_features import PROTOCOL, SECONDS_PER_DAY, SMOOTHING_KEYS, factor, group_codes
from p3.winner_train import FAMILIES, forward_splits, load_features

ARMS = (*FAMILIES, "equal", "cat-lgb", "uid-aware", "rank-equal")


def uid_evidence(group, train, target, evaluate):
    if len(train) != len(target):
        raise ValueError("UID evidence requires aligned fit-only labels")
    n_groups = int(group.max()) + 1 if len(group) else 0
    fit = train >= 0
    frequency = np.bincount(train[fit], minlength=n_groups)
    positives = np.bincount(train[fit], weights=target[fit], minlength=n_groups)
    available = evaluate >= 0
    support = np.zeros(len(evaluate), dtype=np.int64)
    rate = np.zeros(len(evaluate), dtype=np.float64)
    support[available] = frequency[evaluate[available]]
    known = available & (support > 0)
    rate[known] = positives[evaluate[known]] / support[known]
    return support, rate


def _prior(keys, train_rows, evaluate, y):
    evidence = {
        name: uid_evidence(keys[name], keys[name][train_rows], y[train_rows], keys[name][evaluate])
        for name in SMOOTHING_KEYS
    }
    broad_count, broad_rate = evidence["uid"]
    strict_count, strict_rate = evidence["strict_uid"]
    # Use the stricter proxy when it exists in the permitted labeled training window.
    strict = strict_count > 0
    support = np.where(strict, strict_count, broad_count)
    rates = np.where(strict, strict_rate, broad_rate)
    # A mixed-label proxy is ambiguous, so it supplies no direct label vote.
    return np.where((rates == 0) | (rates == 1), support, 0), rates


def supplemental_uid(matrix, names, times):
    def get(name):
        return matrix[:, names.index(name)]

    common = {name: factor(get(name)) for name in ("card1", "card2", "card3", "card5", "addr1")}
    first_anchor = factor(np.floor(times / SECONDS_PER_DAY - get("D1")))
    left_anchor = factor(np.floor(-get("D10")))
    right_anchor = factor(np.floor(-get("D15")))
    return (
        group_codes([common[name] for name in ("card1", "card2", "card3", "card5")] + [first_anchor]),
        group_codes([common["card1"], common["addr1"], left_anchor, right_anchor]),
    )


def _prior_candidates(keys, supplemental, train, evaluate, y):
    count, rate = _prior(keys, train, evaluate, y)
    primary = (count, rate)
    evidence = [uid_evidence(group, group[train], y[train], group[evaluate]) for group in supplemental]
    (left, left_rate), (right, right_rate) = evidence
    left = np.where((left_rate == 0) | (left_rate == 1), left, 0)
    right = np.where((right_rate == 0) | (right_rate == 1), right, 0)
    consistent = (left == 0) | (right == 0) | (left_rate == right_rate)
    extended_count = np.where(consistent, np.maximum(left, right), 0)
    extended_rate = np.where(left >= right, left_rate, right_rate)
    extended = (np.where(count > 0, count, extended_count), np.where(count > 0, rate, extended_rate))
    return {"primary": primary, "extended": extended}


def smooth_uid(values, groups):
    valid = groups >= 0
    result = values.copy()
    if valid.any():
        distinct, inverse = np.unique(groups[valid], return_inverse=True)
        counts = np.bincount(inverse, minlength=len(distinct))
        totals = np.bincount(inverse, weights=values[valid], minlength=len(distinct))
        result[valid] = (totals / counts)[inverse]
    return result


def _base_arms(scores, support):
    lgbm, xgb, cat = (scores[family] for family in FAMILIES)
    seen = support > 0
    ranks = np.stack([rankdata(scores[name], method="average") for name in FAMILIES])
    return {
        **scores, "equal": (lgbm + xgb + cat) / 3, "cat-lgb": (cat + lgbm) / 2,
        "uid-aware": np.where(seen, .20 * lgbm + .40 * xgb + .40 * cat,
                             .50 * lgbm + .10 * xgb + .40 * cat),
        "rank-equal": ranks.mean(axis=0) / (len(support) + 1),
    }


def _recipes(config):
    blend = config["blend"]
    for arm in ARMS:
        if arm == "rank-equal" and not blend["include_rank_blend"]:
            continue
        for aggregation in (None, *SMOOTHING_KEYS):
            smoothing = [0] if aggregation is None else [value for value in blend["smoothing"] if value > 0]
            for alpha in smoothing:
                for beta in ([0] if arm == "rank-equal" else blend["uid_prior"]):
                    shrinks = (0.5, 1., blend["prior_shrink"]) if beta else (blend["prior_shrink"],)
                    for shrink in shrinks:
                        for family in ("primary", "extended") if beta else ("primary",):
                            yield {"blend": arm, "uid_aggregation": aggregation, "smoothing": alpha,
                                   "uid_prior": beta, "prior_shrink": shrink, "prior_family": family}


def _apply(values, smoothed, alpha, beta, support, rates, shrink):
    if alpha:
        values = (1 - alpha) * values + alpha * smoothed
    if beta:
        weights = beta * (support / (support + shrink))
        values = values + weights * (rates - values)
    return np.clip(values, 0, 1)


def _compare_windows(windows, recipes, config):
    results = []
    for item in windows.values():
        item["smooth"] = {
            (family, arm, uid): smooth_uid(score, item["uid_keys"][uid])
            for family, values in item["bases"].items() for arm, score in values.items()
            for uid in SMOOTHING_KEYS
        }
    for recipe in recipes:
        arm, family = recipe["blend"], recipe["prior_family"]
        scores = {}
        for name, item in windows.items():
            support, rates = item["prior"][family]
            predicted = _apply(
                item["bases"][family][arm], item["smooth"].get((family, arm, recipe["uid_aggregation"])),
                recipe["smoothing"], recipe["uid_prior"], support, rates, recipe["prior_shrink"],
            )
            scores[name] = roc_auc_score(item["labels"], predicted)
        results.append({"recipe": recipe, "auc": scores, "mean_auc": float(np.mean(list(scores.values())))})
    raw = next(item for item in results if item["recipe"] == {
        "blend": "equal", "uid_aggregation": None, "smoothing": 0, "uid_prior": 0,
        "prior_shrink": config["blend"]["prior_shrink"], "prior_family": "primary",
    })
    eligible = [item for item in results
                if all(item["auc"][name] >= raw["auc"][name] - .002 for name in windows)]
    selected = max(eligible, key=lambda item: item["mean_auc"])
    return raw, selected, results


def _load_models(root, feature_manifest, val_keys, test_ids):
    reports, test, validation = {}, {}, {}
    for family in FAMILIES:
        folder = root / family
        card = _checked_json(folder / "family-report.json", "manifest_hash")
        lock = _checked_json(folder / "family-lock.json", "manifest_hash")
        if (card["schema_version"] != "p3.winner-family-report.v1" or card["protocol"] != PROTOCOL
                or card["family"] != family or lock["family"] != family
                or lock["training_code_sha256"] != file_hash(Path(__file__).with_name("winner_train.py"))
                or lock["feature_manifest_hash"] != feature_manifest["manifest_hash"]
                or card["lock_hash"] != lock["manifest_hash"]
                or card["features_hash"] != feature_manifest["manifest_hash"]
                or card["test_ids_sha256"] != sha256(test_ids.tobytes()).hexdigest()
                or card["fit_rows"] != feature_manifest["train_rows"]):
            raise ValueError(f"unregistered family model: {family}")
        for filename, digest in card["artifacts"].items():
            if file_hash(folder / filename) != digest:
                raise ValueError(f"changed artifact: {family}/{filename}")
        rows = pq.read_table(folder / "validation-scores.parquet")
        for column, expected in val_keys.items():
            if not np.array_equal(rows[column].to_numpy(), expected):
                raise ValueError(f"unaligned validation column {family}.{column}")
        test[family] = np.load(folder / "test-scores.npy", allow_pickle=False)
        if test[family].shape != (len(test_ids),) or not np.isfinite(test[family]).all():
            raise ValueError(f"bad official test scores: {family}")
        validation[family] = rows["score"].to_numpy()
        reports[family] = card
    return reports, validation, test


def run(features, models, output):
    started = perf_counter()
    manifest, matrix, labels, keys = load_features(features)
    supplemental = supplemental_uid(matrix, manifest["features"], keys["timestamps"])
    del matrix
    cfg = manifest["recipe"]
    train_rows = len(labels)
    official = slice(train_rows, len(keys["ids"]))
    test_ids = keys["ids"][official]
    splits = list(forward_splits(keys["months"][:train_rows]))
    aligned = {
        "window": np.repeat([name for name, _, _ in splits], [valid.stop - valid.start for _, _, valid in splits]),
        "transaction_id": np.concatenate([keys["ids"][valid] for _, _, valid in splits]),
        "transaction_dt": np.concatenate([keys["timestamps"][valid] for _, _, valid in splits]),
        "is_fraud": np.concatenate([labels[valid] for _, _, valid in splits]),
    }
    reports, validation, test_scores = _load_models(models, manifest, aligned, test_ids)
    windows = {}
    hold = {}
    for name, train, validation_rows in splits:
        prior = _prior_candidates(keys, supplemental, train, validation_rows, labels)
        selected = aligned["window"] == name
        window_scores = {family: validation[family][selected] for family in FAMILIES}
        windows[name] = {
            "bases": {kind: _base_arms(window_scores, count) for kind, (count, _) in prior.items()},
            "uid_keys": {key: keys[key][validation_rows] for key in SMOOTHING_KEYS},
            "prior": prior, "labels": labels[validation_rows],
        }
        support, _ = prior["primary"]
        hold[name] = {
            "table_rows": len(support),
            "known_uid_rows": {kind: int((count > 0).sum()) for kind, (count, _) in prior.items()},
            "train_cutoff": int(keys["timestamps"][train.stop - 1]),
            "validation_start": int(keys["timestamps"][validation_rows.start]),
            "row_control_auc": reports["lightgbm"]["folds"][name]["row_control"]["roc_auc"],
            "uid_feature_auc": reports["lightgbm"]["folds"][name]["batch"]["roc_auc"],
        }
    raw, selected, trials = _compare_windows(windows, list(_recipes(cfg)), cfg)
    recipe = selected["recipe"]
    cv = {}
    for name, item in windows.items():
        model, family = recipe["blend"], recipe["prior_family"]
        support, rates = item["prior"][family]
        values = _apply(
            item["bases"][family][model], item["smooth"].get((family, model, recipe["uid_aggregation"])),
            recipe["smoothing"], recipe["uid_prior"], support, rates, recipe["prior_shrink"],
        )
        cv[name] = {**hold[name], "selected_auc": selected["auc"][name],
                    "selected_ap": average_precision_score(item["labels"], values), "equal_blend_raw_auc": raw["auc"][name],
                    "family_roc_auc": {family: reports[family]["folds"][name]["batch"]["roc_auc"] for family in FAMILIES}}
    release = {
        "schema_version": "p3.winner-submission-lock.v1", "protocol": PROTOCOL,
        "feature_manifest_hash": manifest["manifest_hash"], "recipe_hash": manifest["recipe_hash"],
        "recipe": recipe, "test_labels_read": False,
        "family_manifests": {name: report["manifest_hash"] for name, report in reports.items()},
        "blend_code_sha256": file_hash(Path(__file__)),
        "ranking_metric": "official_private_roc_auc", "historical_target": PRIVATE_ROC_AUC_TARGET,
        "selection_metric": "mean ROC-AUC of the 2-2-2 and 4-1-1 schedules",
        "selection_constraint": "maximum allowed drop of 0.002 AUC against raw equal blend in each window",
        "training_scope": "590540 official labeled train rows",
        "prediction_feature_scope": "official train and test covariates; P0 only",
        "uid_label_prior_scope": "homogeneous proxy labels restricted to each official-train fit window",
        "uid_score_smoothing_scope": "within the current validation window or the official test only",
        "supplemental_uid_definitions": [
            ["card1", "card2", "card3", "card5", "floor(day-D1)"],
            ["card1", "addr1", "floor(day-D10)", "floor(day-D15)"],
        ],
    }
    release["manifest_hash"] = content_hash(release)

    with new_output(output):
        write_json(output / "submission-lock.json", release)
        prior = _prior_candidates(keys, supplemental, slice(0, train_rows), official, labels)
        support, rates = prior[recipe["prior_family"]]
        bases = _base_arms(test_scores, support)
        values = bases[recipe["blend"]]
        groups = keys.get(recipe["uid_aggregation"])
        scores = _apply(values, smooth_uid(values, groups[official]) if groups is not None else None,
                        recipe["smoothing"], recipe["uid_prior"], support, rates, recipe["prior_shrink"])
        sample_ids = np.load(features / "sample-ids.npy", allow_pickle=False)
        order = np.argsort(test_ids)
        positions = np.searchsorted(test_ids[order], sample_ids)
        if (len(sample_ids) != len(test_ids) or np.any(positions >= len(test_ids))
                or not np.array_equal(test_ids[order][positions], sample_ids)):
            raise ValueError("official test predictions do not match sample order")
        values = scores[order[positions]]
        target = output / "submission-winner-cpu.csv"
        write_submission(target, sample_ids, values)
        verify_submission(target, sample_ids, values)
        report = {
            "schema_version": "p3.winner-submission-report.v1", "protocol": PROTOCOL,
            "submission_lock_hash": release["manifest_hash"], "selection": selected, "raw_equal_blend": raw,
            "validation": cv, "compared_recipes": len(trials), "trials": trials,
            "compute": {family: {key: card[key] for key in ("rounds", "elapsed_seconds", "peak_rss_kib")}
                        for family, card in reports.items()},
            "features": len(manifest["features"]), "test_rows": len(scores),
            "test_known_uid_rows": int((support > 0).sum()),
            "test_known_uid_rows_by_prior": {kind: int((count > 0).sum()) for kind, (count, _) in prior.items()},
            "test_missing_uid_rows": int((keys["uid"][official] < 0).sum()),
            "submission": {"path": target.name, "sha256": file_hash(target)},
            "private_roc_auc": None, "uploaded": False, "elapsed_seconds": perf_counter() - started,
        }
        report["manifest_hash"] = content_hash(report)
        write_json(output / "winner-report.json", report)
    return {"report": str(output / "winner-report.json"), "submission": str(target),
            "selection": selected, "validation": cv, "test_rows": len(scores)}
