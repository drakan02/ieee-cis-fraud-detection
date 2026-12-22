"""Freeze pre-calibration tree bundles and evaluate one registered P2 contrast."""
import fcntl
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
import platform
from time import perf_counter

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.special import expit
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, log_loss
from threadpoolctl import threadpool_limits

from p3.ablation import HISTORY_COLUMNS, _checked_json, _delta, chronological_history
from p3.baseline import _metrics, _split_manifest
from p3.bootstrap import paired_ap_interval
from p3.bundle import Bundle, add_golden, feature_frames, finalize_manifest, verify_bundle, write_component
from p3.dataset import content_hash, file_hash, id_bytes, new_output, write_json
from p3.derived import profile_spec
from p3.estimators import score
from p3.features import SECONDS_PER_DAY, source_columns
from p3.history import WINDOWS, history_spec
from p3.protocol import KEYS, ORDER, validate_prepared
from p3.search import train_recipe
from p3.selection import BASELINE, _logits, apply_meta

COLUMNS = list(dict.fromkeys([*KEYS, *source_columns(profile_spec("snapshot"))]))
ROLES = ("baseline", "candidate")
BUNDLE_CODE = ("bundle.py", "derived.py", "estimators.py", "features.py", "selection.py")
EVAL_CODE = (*BUNDLE_CODE, "finalize.py", "ranking.py", "bootstrap.py", "history.py", "ablation.py")
GUARDRAILS = {
    "primary_metric": "average_precision",
    "minimum_segment_rows": 200, "minimum_segment_class": 20,
    "maximum_segment_recall_drop": 0.02,
    "review_budget_bps": 100, "required_coverage": 1,
    "block_days": 7, "resamples": 2_000,
}


def _hash_sources(names):
    return {name: file_hash(Path(__file__).with_name(name)) for name in names}


def _split_keys(folder, manifest, name):
    filename = f"{name}.parquet"
    path = folder / filename
    item = manifest["artifacts"][filename]
    if file_hash(path) != item["sha256"]:
        raise ValueError(f"locked split differs: {filename}")
    table = pq.read_table(path, columns=KEYS)
    if len(table) != item["rows"] or sha256(id_bytes(table["transaction_id"])).hexdigest() != item["transaction_ids_sha256"]:
        raise ValueError(f"wrong locked cohort: {filename}")
    return table


def _read_range(path, columns, minimum, maximum):
    return pq.read_table(path, columns=columns,
                         filters=[("transaction_dt", ">=", minimum), ("transaction_dt", "<=", maximum)]).sort_by(ORDER)


def _aligned(path, columns, keys):
    times = keys["transaction_dt"]
    table = _read_range(path, columns, times[0].as_py(), times[-1].as_py())
    if not table.select(KEYS).equals(keys):
        raise ValueError(f"rows differ from split cohort: {path.name}")
    return table


def _labels(prepared, keys):
    labels = _aligned(prepared / "labels/train.parquet", [*KEYS, "is_fraud"], keys)["is_fraud"]
    values = labels.to_numpy()
    if labels.null_count or not np.isin(values, [0, 1]).all() or not 0 < values.sum() < len(values):
        raise ValueError("expected mature binary labels from both classes")
    return values


def _golden_input(table):
    sample = table.slice(0, 16)
    for name in ("ProductCD", "DeviceInfo"):
        old = sample[name]
        values = old.to_pylist()
        novel = f"__p3_golden_unknown_{name}__"
        values[0], values[1] = novel, None
        sample = sample.set_column(sample.schema.get_field_index(name), name, pa.array(values, type=old.type))
    old = sample["V1"]
    sample = sample.set_column(sample.schema.get_field_index("V1"), "V1",
                               pa.array([None, *old.to_pylist()[1:]], type=old.type))
    return sample


def _prob_metrics(y, values):
    return {"brier": brier_score_loss(y, values), "log_loss": log_loss(y, values, labels=[0, 1])}


def _fit_sigmoid(values, labels):
    model = LogisticRegression(C=1, max_iter=500, random_state=42)
    model.fit(_logits(values).reshape(-1, 1), labels)
    return {"kind": "sigmoid", "slope": float(model.coef_[0, 0]), "intercept": float(model.intercept_[0])}


def apply_probability(spec, ranking):
    if spec["kind"] == "score_only":
        return None
    if spec["kind"] == "sigmoid" and spec["slope"] > 0:
        return expit(spec["slope"] * _logits(ranking) + spec["intercept"])
    raise ValueError("invalid probability contract")


def calibrate(scores, labels, previous_scores, previous_labels, fit_before_dt):
    # Development OOF fits the method before calibration; mature calibration scores check it.
    result = {"kind": "score_only", "method_fit_scope": "mature_development_oof",
              "fit_before_dt": fit_before_dt, "method_fit_rows": len(previous_labels),
              "method_check_rows": len(labels)}
    if not 0 < previous_labels.sum() < len(previous_labels):
        return {**result, "reason": "insufficient_mature_class_support"}
    test = _fit_sigmoid(previous_scores, previous_labels)
    raw = _prob_metrics(labels, scores)
    candidate = apply_probability(test, scores) if test["slope"] > 0 else None
    measured = _prob_metrics(labels, candidate) if candidate is not None else None
    ranking_preserved = (candidate is not None and
                         len(np.unique(candidate)) == len(np.unique(scores)))
    result.update(raw=raw, sigmoid=measured, ranking_preserved=bool(ranking_preserved))
    if not ranking_preserved or not all(measured[key] < raw[key] for key in raw):
        return {**result, "reason": "sigmoid_did_not_pass_calibration_and_rank_checks"}
    final = _fit_sigmoid(scores, labels)
    if final["slope"] <= 0 or len(np.unique(apply_probability(final, scores))) != len(np.unique(scores)):
        return {**result, "reason": "final_calibrator_did_not_preserve_ranking"}
    return {**result, **final, "final_fit_rows": len(labels)}


def threshold_for_budget(scores, budget):
    limit = len(scores) * budget // 10_000
    if not limit:
        return float(np.nextafter(1., np.inf))
    boundary = np.partition(scores, len(scores) - limit)[len(scores) - limit]
    return float(np.nextafter(boundary, np.inf) if np.count_nonzero(scores >= boundary) > limit else boundary)


def _policy_results(ranking, threshold, y):
    review = ranking >= threshold
    tp, fp = int(y[review].sum()), int(review.sum() - y[review].sum())
    fn, tn = int(y.sum() - tp), int(len(y) - y.sum() - fp)
    return {"rows": len(y), "review_rate": float(review.mean()), "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "recall": tp / (tp + fn), "precision": tp / (tp + fp) if tp + fp else None, "fpr": fp / (fp + tn)}


def _freeze_role(folder, fitted, meta, config, fit_y, fit_frames, golden, shared):
    folder.mkdir()
    golden_frames = feature_frames(golden, {component["recipe"]["profile"] for component in fitted})
    golden_scores, records = [], []
    for index, component in enumerate(fitted):
        family, recipe = component["family"], component["recipe"]
        profile = recipe["profile"]
        started = perf_counter()
        model, encoder, warnings = train_recipe(family, fit_frames[profile], fit_y, config, recipe, component["rounds"])
        golden_scores.append(score(family, model, encoder.transform(golden_frames[profile])))
        records.append({**write_component(folder, index, component, model, encoder), "fit_warnings": warnings,
                        "refit_seconds": perf_counter() - started})
        del model, encoder
    add_golden(folder, golden, apply_meta(meta, np.column_stack(golden_scores)))
    for profile in sorted({item["recipe"]["profile"] for item in fitted}):
        write_json(folder / f"features-{profile}.json", profile_spec(profile))
    initial = {**shared, "schema_version": "p3.tree-bundle.v1", "threads": config["threads"],
               "components": records, "meta": meta, "ranking_score": "native_tree_score_or_frozen_meta_score",
               "inference_code_sha256": _hash_sources(BUNDLE_CODE)}
    finalize_manifest(folder, initial)
    return initial


def freeze(prepared, split_path, selection_path, out):
    decision = _checked_json(selection_path / "selection.json", "manifest_hash")
    prepared_info = validate_prepared(prepared)
    split = _split_manifest(split_path, prepared_info)
    if (decision["schema_version"] != "p3.development-selection.v1"
            or decision["prepared_manifest_hash"] != prepared_info["manifest_hash"]
            or decision["split_manifest_hash"] != split["manifest_hash"]
            or decision["retrospective_report_labels_read"] is not False
            or decision["code_sha256"] != _hash_sources(decision["code_sha256"])
            or file_hash(selection_path / "paired_development_oof.parquet") != decision["oof_sha256"]):
        raise ValueError("development selection does not match prepared inputs and code")
    runtime = decision["runtime"]
    if runtime["python"] != platform.python_version() or any(version(n) != v for n, v in runtime["packages"].items()):
        raise ValueError("freeze runtime differs from development runtime")
    config = decision["config"]
    calibration = split["cutoffs"]["calibration_start"]
    delay = split["config"]["label_delay_seconds"]
    development = _split_keys(split_path, split, "development")
    times = development["transaction_dt"].to_numpy()
    fit_keys = development.filter((times < calibration) & (times + delay <= calibration))
    fit_y = _labels(prepared, fit_keys)
    event_file = prepared / "events.parquet"
    cal_keys = _split_keys(split_path, split, "calibration-mature-before-next")
    policy_keys = _split_keys(split_path, split, "policy")
    policy_mature_keys = _split_keys(split_path, split, "policy-mature-before-next")
    cal_y = _labels(prepared, cal_keys)
    policy_y = _labels(prepared, policy_mature_keys)
    policy_length = len(policy_mature_keys)
    if not policy_keys.slice(0, policy_length).equals(policy_mature_keys):
        raise ValueError("policy maturity must select a chronological prefix")
    cal_events = _aligned(event_file, COLUMNS, cal_keys)
    golden = _golden_input(cal_events)
    slots = ROLES if decision["selected_arm"] != BASELINE else ROLES[:1]
    profiles = {component["recipe"]["profile"] for role in slots
                for component in decision[f"{role}_refit"]["components"]}
    shared = {
        "development_selection_hash": decision["manifest_hash"],
        "prepared_manifest_hash": prepared_info["manifest_hash"], "split_manifest_hash": split["manifest_hash"],
        "runtime": runtime, "fit_rows": len(fit_keys), "fit_positives": int(fit_y.sum()),
        "fit_ids_sha256": sha256(id_bytes(fit_keys["transaction_id"])).hexdigest(),
        "fit_mature_before_dt": calibration, "defer_missing_score": True,
    }

    past_oof = pq.read_table(selection_path / "paired_development_oof.parquet")
    past_dt = past_oof["transaction_dt"].to_numpy()
    past_mature = (past_dt < calibration) & (past_dt + delay <= calibration)
    past_y = past_oof["is_fraud"].to_numpy()[past_mature]
    previous = {role: past_oof[f"score_{BASELINE if role == 'baseline' else decision['selected_arm']}"]
                .to_numpy()[past_mature] for role in slots}
    with new_output(out), threadpool_limits(limits=config["threads"]):
        fit_frames = feature_frames(_aligned(event_file, COLUMNS, fit_keys), profiles)
        manifests = {}
        for role in slots:
            recipe = decision[f"{role}_refit"]
            manifests[role] = _freeze_role(out / role, recipe["components"], recipe["meta"], config,
                                           fit_y, fit_frames, golden, {**shared, "role": role})
        del fit_frames
        policy_events = _aligned(event_file, COLUMNS, policy_keys)
        cal_frames, policy_frames = feature_frames(cal_events, profiles), feature_frames(policy_events, profiles)
        del cal_events, policy_events
        locked = {}
        for role in slots:
            folder = out / role
            bundle = Bundle(folder)
            cal_scores = bundle.rank_frames(cal_frames)
            calibration_record = calibrate(cal_scores, cal_y, previous[role], past_y, calibration)
            policy_scores = bundle.rank_frames(policy_frames)
            target = GUARDRAILS["review_budget_bps"]
            threshold = threshold_for_budget(policy_scores, target)
            policy = {"threshold": threshold, "operator": "ranking_score_greater_or_equal",
                      "target_budget_bps": target, "policy_rows": len(policy_scores),
                      "actual_full_policy_review_rate": float((policy_scores >= threshold).mean()),
                      "mature_policy_results": _policy_results(policy_scores[:policy_length], threshold, policy_y)}
            record = finalize_manifest(folder, {**manifests[role], "calibration": calibration_record, "policy": policy})
            verified = verify_bundle(folder)
            write_json(out / f"verify-{role}.json", verified)
            locked[role] = record["manifest_hash"]

        preregistration = {
            "schema_version": "p3.retrospective-lock.v1", "selection_hash": decision["manifest_hash"],
            "prepared_manifest_hash": prepared_info["manifest_hash"], "split_manifest_hash": split["manifest_hash"],
            "selected_development_arm": decision["selected_arm"],
            "baseline": decision["baseline_refit"], "candidate": decision["candidate_refit"],
            "bundle_hashes": locked, "contrast": "candidate_minus_baseline" if "candidate" in slots else None,
            "guardrails": GUARDRAILS, "bootstrap_seed": config["seed"], "daily_budget_bps": config["daily_budget_bps"],
            "code_sha256": _hash_sources(EVAL_CODE), "retrospective_report_labels_read": False,
        }
        preregistration["manifest_hash"] = content_hash(preregistration)
        write_json(out / "report-lock.json", preregistration)
    return {"report_lock": str(out / "report-lock.json"), "selection": decision["selected_arm"], "bundles": locked}


def _review_mask(keys, scores, budget):
    ids = keys["transaction_id"].to_numpy()
    days = keys["transaction_dt"].to_numpy() // SECONDS_PER_DAY
    order = np.lexsort((ids, -scores, days))
    _, starts, spans = np.unique(days[order], return_index=True, return_counts=True)
    selected = np.zeros(len(keys), dtype=bool)
    for start, span in zip(starts, spans, strict=True):
        limit = int(span) * budget // 10_000
        selected[order[start:start + limit]] = True
    return selected


def _segments(prepared, keys, events):
    times = keys["transaction_dt"].to_numpy()
    warmup = _read_range(prepared / "events.parquet", [*KEYS, *HISTORY_COLUMNS[2:]],
                         max(0, int(times[0]) - max(WINDOWS)), int(times[-1]))
    prefix = int(np.searchsorted(warmup["transaction_dt"].to_numpy(), times[0]))
    if not warmup.slice(prefix).select(KEYS).equals(keys):
        raise ValueError("segment warmup does not align to the report cohort")
    _, history = chronological_history(warmup, history_spec())
    yield from ((name, history[prefix:] == i)
                for i, name in enumerate(("proxy_missing", "proxy_cold_7d", "proxy_warm_7d")))
    identity = events["identity_present"].to_numpy()
    yield "identity_present", identity
    yield "identity_missing", ~identity
    products = events["ProductCD"].to_pandas().fillna("<missing>").to_numpy()
    for value in sorted(set(products)):
        yield f"product_{value}", products == value
    amount = events["TransactionAmt"].to_numpy()
    bins = [-np.inf, 25, 75, 200, np.inf]
    for left, right in zip(bins[:-1], bins[1:], strict=True):
        yield f"amount_{left:g}_to_{right:g}", (amount >= left) & (amount < right)
    yield "amount_missing", np.isnan(amount)
    weeks = (times - times[0]) // (7 * SECONDS_PER_DAY)
    for week in np.unique(weeks):
        yield f"relative_week_{week}", weeks == week


def _segment_results(prepared, keys, events, labels, reviews, guardrails):
    result = {}
    for name, mask in _segments(prepared, keys, events):
        positives, rows = int(labels[mask].sum()), int(mask.sum())
        segment = {"rows": rows, "positives": positives}
        if (rows >= guardrails["minimum_segment_rows"]
                and min(positives, rows - positives) >= guardrails["minimum_segment_class"]):
            segment["recall_at_global_daily_budget"] = {
                role: int(labels[mask & review].sum()) / positives for role, review in reviews.items()
            }
            if "candidate" in reviews:
                r = segment["recall_at_global_daily_budget"]
                segment["recall_delta"] = r["candidate"] - r["baseline"]
        else:
            segment["reason"] = "insufficient_class_support"
        result[name] = segment
    return result


def _guardrail_decision(metrics, delta, interval, segments, guardrails):
    failed = [
        name for name, value in (
            ("average_precision", delta["average_precision"]), ("roc_auc", delta["roc_auc"]),
            ("recall_at_1pct", delta["daily_budget_delta"]["100"]["recall"]),
        ) if value < 0
    ]
    if interval["interval_95_percent"] is None or interval["interval_95_percent"][0] <= 0:
        failed.append("paired_ap_ci_lower_bound")
    if any(values["coverage"] != guardrails["required_coverage"] for values in metrics.values()):
        failed.append("coverage")
    failed.extend(name for name, segment in segments.items()
                  if segment.get("recall_delta", 0) < -guardrails["maximum_segment_recall_drop"])
    return failed


def evaluate(prepared, split_path, frozen, out):
    lock = _checked_json(frozen / "report-lock.json", "manifest_hash")
    prepared_info = validate_prepared(prepared)
    split = _split_manifest(split_path, prepared_info)
    if (lock["schema_version"] != "p3.retrospective-lock.v1"
            or lock["prepared_manifest_hash"] != prepared_info["manifest_hash"]
            or lock["split_manifest_hash"] != split["manifest_hash"]
            or lock["retrospective_report_labels_read"] is not False
            or lock["code_sha256"] != _hash_sources(EVAL_CODE)):
        raise ValueError("report preregistration does not match current data and code")
    bundles = {role: Bundle(frozen / role) for role in lock["bundle_hashes"]}
    for role, bundle in bundles.items():
        expected = bundle.contract
        if expected["manifest_hash"] != lock["bundle_hashes"][role] or expected["role"] != role:
            raise ValueError("frozen model differs from preregistered hash")
    keys = _split_keys(split_path, split, "retrospective_report")
    events = _aligned(prepared / "events.parquet", COLUMNS, keys)
    guardrails = lock["guardrails"]

    if out.exists() and any(out.iterdir()) and not (out / ".evaluation.lock").is_file():
        raise ValueError("evaluation output must be new or belong to this report opening")
    out.mkdir(parents=True, exist_ok=True)
    with (out / ".evaluation.lock").open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _evaluate_locked(prepared, frozen, out, lock, bundles, keys, events, guardrails)


def _evaluate_locked(prepared, frozen, out, lock, bundles, keys, events, guardrails):
    # Bind the opening to the registered models and output folder before reading target rows.
    mark = {"report_lock_hash": lock["manifest_hash"], "report_rows": len(keys),
            "prepared_manifest_hash": lock["prepared_manifest_hash"], "cohort": "retrospective_report",
            "output": str(out.resolve())}
    opening = frozen / "report-opening.json"
    access = out / "report-access.json"
    for path in (opening, access):
        if not path.exists():
            write_json(path, mark)
        elif _checked_opening(path) != mark:
            raise ValueError("this report lock or output is bound to another evaluation")
    if (out / "model_report.json").exists():
        raise ValueError("this locked report has already completed")
    labels = _labels(prepared, keys)

    frames = feature_frames(events, {item["recipe"]["profile"] for bundle in bundles.values()
                                     for item in bundle.contract["components"]})
    metrics, scores, reviews, probability, policies = {}, {}, {}, {}, {}
    with threadpool_limits(limits=next(iter(bundles.values())).threads):
        for role, bundle in bundles.items():
            ranking = bundle.rank_frames(frames)
            scores[role] = ranking
            metrics[role] = _metrics(labels, ranking, keys, lock["daily_budget_bps"], daily=True)
            reviews[role] = _review_mask(keys, ranking, guardrails["review_budget_bps"])
            calibrated = apply_probability(bundle.contract["calibration"], ranking)
            probability[role] = _prob_metrics(labels, calibrated) if calibrated is not None else None
            policies[role] = _policy_results(ranking, bundle.contract["policy"]["threshold"], labels)
        del frames
        segments = _segment_results(prepared, keys, events, labels, reviews, guardrails)
        if "candidate" in scores:
            delta = _delta(metrics["baseline"], metrics["candidate"])
            interval = paired_ap_interval(
                labels, scores["baseline"], scores["candidate"], keys["transaction_dt"].to_numpy() // SECONDS_PER_DAY,
                block_days=guardrails["block_days"], resamples=guardrails["resamples"], seed=lock["bootstrap_seed"],
            )
            failed = _guardrail_decision(metrics, delta, interval, segments, guardrails)
        else:
            delta, interval, failed = None, None, ["no_eligible_development_challenger"]

    champion = "baseline" if failed else "candidate"
    scores_table = keys.append_column("is_fraud", pa.array(labels))
    for role, ranking in scores.items():
        scores_table = scores_table.append_column(f"score_{role}", pa.array(ranking))
    output_scores = out / "retrospective_scores.parquet"
    temporary = out / "retrospective_scores.tmp"
    pq.write_table(scores_table, temporary, compression="zstd")
    temporary.replace(output_scores)
    report = {
        "schema_version": "p3.retrospective-model-report.v1", "report_lock_hash": lock["manifest_hash"],
        "scope": "P2_retrospective", "selected_development_arm": lock["selected_development_arm"],
        "comparison": metrics, "paired_delta": delta, "paired_ap_interval": interval,
        "segments": segments, "policy_results": policies, "probability_metrics": probability,
        "champion_role": champion, "champion_bundle_sha256": lock["bundle_hashes"][champion],
        "failed_guardrails": failed, "g_adv": "PASS" if not failed else "FAIL",
        "g_top1": "BLOCKED", "g_paper": "NOT_RUN",
        "scores_sha256": file_hash(output_scores),
    }
    report["manifest_hash"] = content_hash(report)
    model = metrics[champion]
    budget = model["daily_budgets_bps"]["100"]
    bundle_name = Path(bundles[champion].folder).name
    family_names = ", ".join(item["family"] for item in bundles[champion].contract["components"])
    scope = (
        "# Model card: IEEE-CIS Fraud Detection Pipeline\n\n"
        f"Bundle được chọn là `{bundle_name}` với {family_names}. SHA-256 `{report['champion_bundle_sha256']}`.\n\n"
        f"Đánh giá P2 hồi cứu gồm {model['rows']:,} giao dịch, {model['positives']:,} nhãn gian lận. "
        f"AP {model['average_precision']:.6f}, ROC-AUC {model['roc_auc']:.6f}, "
        f"Recall@1% mỗi ngày {budget['recall']:.2%}.\n\n"
        "Snapshot sử dụng các trường ẩn danh và identity theo giả định chúng có sẵn lúc chấm. "
        "Giao dịch, điểm và nhãn thuộc protocol P2 với độ trễ nhãn mô phỏng.\n\n"
        f"Chế độ xác suất `{bundles[champion].contract['calibration']['kind']}`. "
        "Policy điều tra dùng ngưỡng cố định trên ranking score.\n\n"
        f"G-ADV `{report['g_adv']}`, G-TOP1 `{report['g_top1']}` và G-PAPER `{report['g_paper']}`. "
        "Trạng thái từng guardrail được ghi trong báo cáo.\n"
    )
    (out / "MODEL_CARD.md").write_text(scope)
    write_json(out / "model_report.json", report)
    return {"report": str(out / "model_report.json"), "champion_role": champion,
            "g_adv": report["g_adv"], "failed_guardrails": failed, "paired_delta": delta, "paired_ap_interval": interval}


def _checked_opening(path):
    import json

    return json.loads(path.read_text())
