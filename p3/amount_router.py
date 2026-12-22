"""Explore protected review scores using mature OOF only after the first report."""
from pathlib import Path
import shutil

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.special import expit
from sklearn.metrics import average_precision_score, roc_auc_score
from threadpoolctl import threadpool_limits

from p3.ablation import _checked_json
from p3.baseline import _split_manifest
from p3.bundle import Bundle, add_golden, feature_frames
from p3.dataset import content_hash, file_hash, new_output, write_json
from p3.finalize import COLUMNS, _aligned, _review_mask, _segments, _split_keys, threshold_for_budget
from p3.protocol import KEYS, validate_prepared
from p3.selection import _logits, eligible_meta_rows

AMOUNT_LIMIT = 25.0
GUARDRAIL = 0.02
CONTROL = {"kind": "baseline"}
GRID = [
    {"kind": "amount_blend", "baseline_weight": weight, "logit_offset": offset}
    for weight in (0., .5, 1.) for offset in (0., .15, .3, .45, .6, .9)
] + [{"kind": "preserve_review_band", "pivot": pivot} for pivot in (.10, .20, .30, .40, .50, .60, .70)]


CONSERVATIVE_BANDS = [
    {"kind": "preserve_review_band", "pivot": pivot} for pivot in (.10, .15, .20)
]


def route_scores(rule, baseline, ensemble, amount):
    if rule["kind"] == "baseline":
        return baseline.copy()
    if rule["kind"] == "preserve_review_band":
        pivot = rule["pivot"]
        lower_scores = np.minimum(pivot * ensemble, np.nextafter(pivot, 0.0))
        return np.where(baseline >= pivot, baseline, lower_scores)
    if rule["kind"] != "amount_blend":
        raise ValueError("unknown amount routing rule")
    low = amount < AMOUNT_LIMIT
    weight = rule["baseline_weight"]
    offset = rule["logit_offset"]
    score = ensemble.copy()
    score[low] = weight * baseline[low] + (1 - weight) * ensemble[low]
    if offset:
        score[low] = expit(_logits(score[low]) + offset)
    return score


def _statistics(keys, y, scores, groups):
    reviews = _review_mask(keys, scores, 100)
    segments = {}
    for name, mask in groups.items():
        positives = int(y[mask].sum())
        rows = int(mask.sum())
        if rows >= 200 and min(positives, rows - positives) >= 20:
            segments[name] = int(y[mask & reviews].sum()) / positives
    return {
        "rows": len(y), "positives": int(y.sum()),
        "average_precision": average_precision_score(y, scores), "roc_auc": roc_auc_score(y, scores),
        "recall_at_1pct": int(y[reviews].sum()) / int(y.sum()), "segment_recall": segments,
    }


def _permitted(control, candidate):
    for metric in ("average_precision", "roc_auc", "recall_at_1pct"):
        if candidate[metric] < control[metric]:
            return False
    return all(candidate["segment_recall"][key] >= value - (0 if key == "amount_-inf_to_25" else GUARDRAIL)
               for key, value in control["segment_recall"].items())


def choose_rule(keys, labels, baseline, ensemble, amount, groups, *, preserve_reviews=False):
    if not 0 < labels.sum() < len(labels):
        return CONTROL, []
    control = _statistics(keys, labels, baseline, groups)
    best, best_value, trials = CONTROL, control["average_precision"], []
    grid = CONSERVATIVE_BANDS if preserve_reviews else GRID
    baseline_selection = _review_mask(keys, baseline, 100) if preserve_reviews else None
    for rule in grid:
        scores = route_scores(rule, baseline, ensemble, amount)
        record = _statistics(keys, labels, scores, groups)
        same_selection = (None if baseline_selection is None else
                          np.array_equal(baseline_selection, _review_mask(keys, scores, 100)))
        permitted = _permitted(control, record) and same_selection is not False
        trials.append({"rule": rule, "permitted": permitted, "same_review_ids": same_selection,
                       **{key: record[key] for key in ("average_precision", "roc_auc", "recall_at_1pct")},
                       "low_amount_recall": record["segment_recall"].get("amount_-inf_to_25")})
        if permitted and record["average_precision"] > best_value:
            best, best_value = rule, record["average_precision"]
    return best, trials


class AmountAwareBundle:
    def __init__(self, folder):
        self.folder = Path(folder)
        self.contract = _checked_json(self.folder / "bundle.json", "manifest_hash")
        if (self.contract["schema_version"] != "p3.amount-router-bundle.v1"
                or self.contract["source_sha256"] != file_hash(Path(__file__))
                or self.contract["amount_limit"] != AMOUNT_LIMIT
                or self.contract["golden_sha256"] != file_hash(self.folder / "golden.parquet")):
            raise ValueError("amount routing bundle integrity check failed")
        self.models = {role: Bundle(self.folder / role) for role in ("baseline", "candidate")}
        if any(model.contract["manifest_hash"] != self.contract["base_hashes"][role]
               for role, model in self.models.items()):
            raise ValueError("router base model does not match the registered hash")

    def rank(self, table):
        profiles = {item["recipe"]["profile"] for model in self.models.values()
                    for item in model.contract["components"]}
        frames = feature_frames(table, profiles)
        baseline, ensemble = (self.models[role].rank_frames(frames) for role in ("baseline", "candidate"))
        return route_scores(self.contract["rule"], baseline, ensemble, table["TransactionAmt"].to_numpy())


def verify_amount_bundle(folder):
    bundle = AmountAwareBundle(folder)
    fixture = pq.read_table(folder / "golden.parquet")
    expected = fixture["expected_score"].to_numpy()
    actual = bundle.rank(fixture.drop_columns(["expected_score"]))
    np.testing.assert_allclose(actual, expected, atol=1e-7, rtol=0)
    return {"manifest_hash": bundle.contract["manifest_hash"], "golden_rows": len(expected),
            "max_abs_delta": float(np.max(np.abs(actual - expected))),
            "fresh_validation_required": True}


def run(prepared, splits, selection, frozen, out, *, preserve_reviews=False):
    prepared_info = validate_prepared(prepared)
    split = _split_manifest(splits, prepared_info)
    decision = _checked_json(selection / "selection.json", "manifest_hash")
    lock = _checked_json(frozen / "report-lock.json", "manifest_hash")
    paired = selection / "paired_development_oof.parquet"
    if (decision["split_manifest_hash"] != split["manifest_hash"]
            or decision["prepared_manifest_hash"] != prepared_info["manifest_hash"]
            or lock["selection_hash"] != decision["manifest_hash"]
            or decision["selected_arm"] != "blend-equal" or file_hash(paired) != decision["oof_sha256"]):
        raise ValueError("amount route requires the registered B2 and equal-blend OOF")
    oof = pq.read_table(paired)
    keys = oof.select(KEYS)
    times = keys["transaction_dt"].to_numpy()
    cutoff, delay = split["cutoffs"]["calibration_start"], split["config"]["label_delay_seconds"]
    if times[-1] + delay > cutoff:
        raise ValueError("immature or out-of-cohort OOF labels")
    events = _aligned(prepared / "events.parquet", COLUMNS, keys)
    group = dict(_segments(prepared, keys, events))
    amount = events["TransactionAmt"].to_numpy()
    del events
    labels = oof["is_fraud"].to_numpy()
    fold_ids = oof["fold"].to_numpy()
    baseline, ensemble = (oof[name].to_numpy() for name in ("score_b2", "score_blend-equal"))
    values = np.empty(len(keys), dtype=np.float64)
    by_fold = []
    for fold, entry in enumerate(split["folds"]):
        train = eligible_meta_rows(fold_ids, times, fold, entry["outer_cutoff_dt"], delay)
        test = (fold_ids == fold)
        rule, trials = choose_rule(
            keys.filter(train), labels[train], baseline[train], ensemble[train], amount[train],
            {name: mask[train] for name, mask in group.items()},
            preserve_reviews=preserve_reviews,
        )
        values[test] = route_scores(rule, baseline[test], ensemble[test], amount[test])
        by_fold.append({"fold": fold, "fit_rows": int(train.sum()), "rule": rule, "trials": trials})
    rule, trials = choose_rule(keys, labels, baseline, ensemble, amount, group, preserve_reviews=preserve_reviews)
    exact_review_ids = np.array_equal(_review_mask(keys, baseline, 100), _review_mask(keys, values, 100))
    final_values = route_scores(rule, baseline, ensemble, amount)
    warm = (fold_ids > 0)
    report = {
        "schema_version": "p3.amount-route-development.v1", "scope": "exploratory_post_report_development",
        "selection_manifest_hash": decision["manifest_hash"], "previous_report_lock_hash": lock["manifest_hash"],
        "retrospective_targets_used": False, "fresh_validation_required": True,
        "grid": CONSERVATIVE_BANDS if preserve_reviews else GRID,
        "source_sha256": file_hash(Path(__file__)), "requires_exact_review_ids": preserve_reviews,
        "same_temporal_review_ids": exact_review_ids,
        "fixed_rule_in_sample": _statistics(keys, labels, final_values, group),
        "amount_limit": AMOUNT_LIMIT, "final_rule": rule, "final_rule_trials": trials,
        "by_fold": by_fold,
        "all_folds": {name: _statistics(keys, labels, p, group)
                      for name, p in (("baseline", baseline), ("blend", ensemble), ("router", values))},
        "post_warmup_folds": {
            name: _statistics(keys.filter(warm), labels[warm], p[warm],
                              {key: mask[warm] for key, mask in group.items()})
            for name, p in (("baseline", baseline), ("blend", ensemble), ("router", values))
        },
    }
    report["temporal_dev_guardrails_met"] = (
        (not preserve_reviews or exact_review_ids)
        and _permitted(report["post_warmup_folds"]["baseline"], report["post_warmup_folds"]["router"])
    )
    with new_output(out), threadpool_limits(limits=decision["config"]["threads"]):
        pq.write_table(keys.append_column("fold", oof["fold"]).append_column("is_fraud", oof["is_fraud"])
                       .append_column("score_b2", pa.array(baseline)).append_column("score_blend", pa.array(ensemble))
                       .append_column("score_amount_router", pa.array(values)),
                       out / "development_oof.parquet", compression="zstd")
        report["oof_sha256"] = file_hash(out / "development_oof.parquet")
        if rule["kind"] != "baseline" and report["temporal_dev_guardrails_met"]:
            folder = out / "provisional-bundle"
            folder.mkdir()
            models = {role: Bundle(frozen / role) for role in ("baseline", "candidate")}
            if any(model.contract["manifest_hash"] != lock["bundle_hashes"][role]
                   for role, model in models.items()):
                raise ValueError("router base models differ from the frozen lock")
            for role in models:
                shutil.copytree(frozen / role, folder / role)
            fixtures = {role: pq.read_table(frozen / role / "golden.parquet") for role in models}
            golden = fixtures["baseline"].drop_columns(["expected_score"])
            if not golden.equals(fixtures["candidate"].drop_columns(["expected_score"])):
                raise ValueError("frozen bundle golden inputs differ")
            expected = route_scores(rule, fixtures["baseline"]["expected_score"].to_numpy(),
                                    fixtures["candidate"]["expected_score"].to_numpy(),
                                    golden["TransactionAmt"].to_numpy())
            add_golden(folder, golden, expected)
            policy_keys = _split_keys(splits, split, "policy")
            policy = _aligned(prepared / "events.parquet", COLUMNS, policy_keys)
            prediction = route_scores(rule, models["baseline"].rank(policy), models["candidate"].rank(policy),
                                      policy["TransactionAmt"].to_numpy())
            threshold = threshold_for_budget(prediction, 100)
            payload = {
                "schema_version": "p3.amount-router-bundle.v1", "status": "research_pending_fresh_validation",
                "source_sha256": file_hash(Path(__file__)), "rule": rule, "amount_limit": AMOUNT_LIMIT,
                "base_hashes": lock["bundle_hashes"], "golden_sha256": file_hash(folder / "golden.parquet"),
                "probability": None, "policy": {"threshold": threshold, "operator": ">=", "target_budget_bps": 100},
                "selection_manifest_hash": decision["manifest_hash"],
            }
            payload["manifest_hash"] = content_hash(payload)
            write_json(folder / "bundle.json", payload)
            report["bundle_verification"] = verify_amount_bundle(folder)
        report["manifest_hash"] = content_hash(report)
        write_json(out / "amount_route_report.json", report)
    return {"report": str(out / "amount_route_report.json"), "final_rule": rule,
            "temporal_dev_guardrails_met": report["temporal_dev_guardrails_met"],
            "post_warmup": report["post_warmup_folds"], "fresh_validation_required": True}
