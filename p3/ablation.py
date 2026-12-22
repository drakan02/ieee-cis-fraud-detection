"""A1 on locked P2 folds: append History A to the M1 B2 control."""
from importlib.metadata import version
import json
from pathlib import Path
import platform
import resource
import sys
from time import perf_counter

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from threadpoolctl import threadpool_limits

from p3.baseline import _fold_slices, _metrics, _run_arm, _split_manifest
from p3.bootstrap import paired_ap_interval
from p3.dataset import PROTOCOL, content_hash, file_hash, new_output, write_json
from p3.features import SECONDS_PER_DAY, build_profile, feature_spec, source_columns
from p3.history import HistoryEvent, HistoryReference, WINDOWS, history_spec
from p3.protocol import KEYS, ORDER, validate_prepared

ARM = "snapshot-xgboost-history-a"
CONTROL = "snapshot-xgboost"
HISTORY_COLUMNS = ["transaction_dt", "transaction_id", "card1", "addr1", "TransactionAmt"]
BLOCK_DAYS, RESAMPLES = 7, 2_000
MIN_SEGMENT_ROWS, MIN_SEGMENT_CLASS = 200, 20
SEGMENTS = {0: "missing_proxy", 1: "cold_7d", 2: "warm_7d"}


def chronological_history(table, spec):
    """Compute numeric features before adding the current event to replay state."""
    names = [feature["name"] for feature in spec["features"]]
    reference = HistoryReference()
    matrix = np.empty((len(table), len(names)), dtype=np.float32)
    previous = None
    events = zip(*(table[name].to_pylist() for name in HISTORY_COLUMNS), strict=True)
    for i, values in enumerate(events):
        event = HistoryEvent(*values)
        if previous is not None and event.key <= previous:
            raise ValueError("history input must be strictly ordered by (transaction_dt, transaction_id)")
        previous = event.key
        result = reference.observe(event)
        if result["status"] != "FEATURES_READY":
            raise ValueError(f"unexpected chronological replay status: {result['status']}")
        matrix[i] = [result["features"][name] for name in names]
    count = matrix[:, names.index(f"history_{max(WINDOWS)}s_count")]
    segment = np.where(np.isnan(count), 0, np.where(count == 0, 1, 2)).astype(np.int8)
    return pd.DataFrame(matrix, columns=names, copy=False), segment


def _checked_json(path, hash_field):
    result = json.loads(path.read_text())
    if result[hash_field] != content_hash({k: v for k, v in result.items() if k != hash_field}):
        raise ValueError(f"invalid {hash_field}: {path}")
    return result


def _load_control(path, prepared, split, snapshot):
    report = _checked_json(path / "baseline_report.json", "manifest_hash")
    spec = _checked_json(path / "run-spec.json", "run_identity_hash")
    arm = report["arms"][CONTROL]
    if (report["schema_version"] != "p3.baseline-report.v1" or spec["schema_version"] != "p3.baseline-run.v1"
            or report["protocol"] != PROTOCOL or spec["protocol"] != PROTOCOL
            or report["b2"]["arm"] != CONTROL or report["retrospective_report_labels_read"] is not False
            or report["run_identity_hash"] != spec["run_identity_hash"]
            or spec["prepared_manifest_hash"] != prepared["manifest_hash"]
            or spec["split_manifest_hash"] != split["manifest_hash"]
            or spec["feature_spec_hashes"]["snapshot"] != snapshot["spec_hash"]
            or report["b2"]["feature_spec_hash"] != snapshot["spec_hash"]
            or report["b2"]["config_hash"] != spec["config_hash"]
            or spec["config_hash"] != content_hash(spec["config"])
            or report["b2"]["oof_parquet_sha256"] != arm["oof_parquet_sha256"]):
        raise ValueError("the supplied M1 B2 does not match this P2 run")
    if (spec["runtime"]["python"] != platform.python_version()
            or any(version(name) != pin for name, pin in spec["runtime"]["packages"].items())):
        raise ValueError("the runtime differs from the locked B2 environment")
    for filename in ("baseline.py", "features.py", "estimators.py", "ranking.py", "protocol.py", "dataset.py"):
        if file_hash(Path(__file__).with_name(filename)) != spec["code_sha256"][filename]:
            raise ValueError(f"shared B2 implementation differs: {filename}")
    path_control = path / CONTROL
    if (file_hash(path_control / "oof.parquet") != arm["oof_parquet_sha256"]
            or file_hash(path_control / "metrics.json") != arm["metrics_sha256"]):
        raise ValueError("B2 OOF or metrics checksum differs")
    return (
        spec, report, pq.read_table(path_control / "oof.parquet"),
        json.loads((path_control / "metrics.json").read_text()),
    )


def _delta(control, candidate):
    return {
        name: candidate[name] - control[name] for name in ("average_precision", "roc_auc")
    } | {
        "daily_budget_delta": {
            budget: {
                name: (treatment[name] - control["daily_budgets_bps"][budget][name]
                       if treatment[name] is not None and control["daily_budgets_bps"][budget][name] is not None
                       else None)
                for name in ("recall", "precision")
            }
            for budget, treatment in candidate["daily_budgets_bps"].items()
        },
    }


def _compare(labels, left, right, keys, budgets):
    control = _metrics(labels, left, keys, budgets)
    candidate = _metrics(labels, right, keys, budgets)
    return {"baseline": control, "candidate": candidate, "delta": _delta(control, candidate)}


def _segments(labels, left, right, keys, segment, budgets):
    report = {}
    for code, name in SEGMENTS.items():
        mask = segment == code
        count = int(mask.sum())
        positive = int(labels[mask].sum())
        result = {"rows": count, "positives": positive, "fraction_of_oof": count / len(labels)}
        if count >= MIN_SEGMENT_ROWS and min(positive, count - positive) >= MIN_SEGMENT_CLASS:
            result["comparison"] = _compare(labels[mask], left[mask], right[mask], keys.filter(mask), budgets)
        else:
            result["reason"] = "insufficient_rows_or_class_support"
        report[name] = result
    return report


def run(prepared, split_path, baseline_path, output):
    started = perf_counter()
    prepared_manifest = validate_prepared(prepared)
    split = _split_manifest(split_path, prepared_manifest)
    snapshot, history = feature_spec("snapshot"), history_spec()
    b2_identity, b2_report, baseline_oof, baseline_metrics = _load_control(
        baseline_path, prepared_manifest, split, snapshot,
    )
    config = b2_identity["config"]
    calibration = split["cutoffs"]["calibration_start"]
    delay = split["config"]["label_delay_seconds"]
    filters = [("transaction_dt", "<", calibration), ("transaction_dt", "<=", calibration - delay)]
    labeled = pq.read_table(prepared / "labels/train.parquet", columns=[*KEYS, "is_fraud"],
                            filters=filters).sort_by(ORDER)
    if any(labeled[column].null_count for column in labeled.column_names):
        raise ValueError("null key, timestamp or target in development")
    keys, labels = labeled.select(KEYS), labeled["is_fraud"].to_numpy()
    folds = list(_fold_slices(split_path, split, keys, labels))
    oof_rows = np.concatenate([
        np.arange(parts["outer_validation"].start, parts["outer_validation"].stop) for parts in folds
    ])
    fold_index = np.repeat(np.arange(len(folds), dtype=np.int16),
                           [parts["outer_validation"].stop - parts["outer_validation"].start for parts in folds])
    match_cols = [*KEYS, "fold", "is_fraud"]
    expected_oof = keys.take(oof_rows).append_column("fold", pa.array(fold_index))
    expected_oof = expected_oof.append_column("is_fraud", pa.array(labels[oof_rows]))
    if not expected_oof.equals(baseline_oof.select(match_cols)):
        raise ValueError("B2 predictions are not aligned with the locked outer labels and IDs")

    spec = {k: v for k, v in snapshot.items() if k != "spec_hash"}
    spec.update(profile="snapshot+history-a", state_version=history["state_version"],
                snapshot_spec_hash=snapshot["spec_hash"], history_spec_hash=history["spec_hash"],
                features=[*snapshot["features"], *history["features"]])
    spec["spec_hash"] = content_hash(spec)
    identity = {
        "schema_version": "p3.history-a-ablation.v1",
        "protocol": PROTOCOL, "evaluation_scope": "mature_development_outer_validation_only",
        "baseline": CONTROL, "candidate": ARM, "baseline_manifest_hash": b2_report["manifest_hash"],
        "prepared_manifest_hash": prepared_manifest["manifest_hash"], "split_manifest_hash": split["manifest_hash"],
        "baseline_oof_sha256": b2_report["b2"]["oof_parquet_sha256"],
        "config_hash": b2_identity["config_hash"], "config": config, "runtime": b2_identity["runtime"],
        "candidate_spec_hash": spec["spec_hash"],
        "code_sha256": {name: file_hash(Path(__file__).with_name(name))
                        for name in ("ablation.py", "bootstrap.py", "history.py")},
        "arrival_order": ["transaction_dt", "transaction_id"],
        "history_scope": "unlabeled chronological prefix including pending rows and earlier validation events",
        "development_label_end": min(calibration - 1, calibration - delay),
        "bootstrap": {"block_days": BLOCK_DAYS, "resamples": RESAMPLES, "seed": config["seed"]},
        "segment_support": {"rows": MIN_SEGMENT_ROWS, "per_class": MIN_SEGMENT_CLASS},
        "exploratory": True,
    }
    identity["run_identity_hash"] = content_hash(identity)
    with new_output(output):
        write_json(output / "run-spec.json", identity)
        write_json(output / "features-snapshot-history-a.json", spec)
        clock = perf_counter()
        columns = list(dict.fromkeys([*KEYS, *source_columns(snapshot)]))
        table = pq.read_table(prepared / "events.parquet", columns=columns, filters=filters)
        if not table.select(KEYS).equals(keys):
            table = table.sort_by(ORDER)
        if not table.select(KEYS).equals(keys):
            raise ValueError("prepared event IDs differ from the development labels")
        snapshot_frame = build_profile(table, snapshot)
        history_clock = perf_counter()
        history_frame, segment = chronological_history(table, history)
        history_seconds = perf_counter() - history_clock
        del table
        frame = pd.DataFrame({name: values for part in (snapshot_frame, history_frame)
                              for name, values in part.items()}, copy=False)
        del snapshot_frame, history_frame
        feature_seconds = perf_counter() - clock
        print(f"History A computed for {len(frame)} events in {history_seconds:.1f}s", file=sys.stderr, flush=True)
        with threadpool_limits(limits=config["threads"]):
            candidate = _run_arm(output, ARM, "xgboost", spec["profile"], frame, spec, keys, labels, folds, config)
        del frame
        candidate_oof = pq.read_table(output / ARM / "oof.parquet")
        if (not expected_oof.equals(candidate_oof.select(match_cols))
                or candidate["oof_transaction_ids_sha256"] != b2_report["oof_transaction_ids_sha256"]):
            raise ValueError("candidate OOF IDs or labels differ from B2")
        left, right = (table["score"].to_numpy() for table in (baseline_oof, candidate_oof))
        oof_segment = segment[oof_rows]
        paired = expected_oof.append_column("baseline_score", pa.array(left))
        paired = paired.append_column("candidate_score", pa.array(right))
        paired = paired.append_column("history_segment", pa.array([SEGMENTS[code] for code in oof_segment]))
        paired_path = output / "paired_oof.parquet"
        pq.write_table(paired, paired_path, compression="zstd")
        clock = perf_counter()
        days = paired["transaction_dt"].to_numpy() // SECONDS_PER_DAY
        interval = paired_ap_interval(paired["is_fraud"].to_numpy(), left, right, days, **identity["bootstrap"])
        bootstrap_seconds = perf_counter() - clock
        baseline_pooled, candidate_pooled = (metrics["pooled"] for metrics in (baseline_metrics, candidate))
        delta = _delta(baseline_pooled, candidate_pooled)
        report = {
            "schema_version": "p3.history-a-report.v1",
            "run_identity_hash": identity["run_identity_hash"],
            "scope": "exploratory_development_oof",
            "baseline_arm": CONTROL, "candidate_arm": ARM,
            "oof_transaction_ids_sha256": candidate["oof_transaction_ids_sha256"],
            "paired_oof": {"path": paired_path.name, "sha256": file_hash(paired_path)},
            "candidate_metrics": {"path": f"{ARM}/metrics.json", "sha256": file_hash(output / ARM / "metrics.json")},
            "pooled_baseline": {k: baseline_pooled[k] for k in ("rows", "positives", "coverage", "average_precision", "roc_auc")},
            "pooled_candidate": {k: candidate_pooled[k] for k in ("rows", "positives", "coverage", "average_precision", "roc_auc")},
            "pooled_budgets": {
                arm: {budget: {k: v for k, v in values.items() if k != "daily"}
                      for budget, values in metrics["daily_budgets_bps"].items()}
                for arm, metrics in (("baseline", baseline_pooled), ("candidate", candidate_pooled))
            },
            "pooled_delta": delta,
            "folds": [
                {"fold": original["fold"], "delta": _delta(original["metrics"], modified["metrics"]),
                 "baseline_rounds": original["fit"]["selected_rounds"],
                 "candidate_rounds": modified["fit"]["selected_rounds"]}
                for original, modified in zip(baseline_metrics["folds"], candidate["folds"], strict=True)
            ],
            "paired_ap_interval": interval,
            "segments": _segments(labels[oof_rows], left, right, expected_oof, oof_segment, config["daily_budget_bps"]),
            "cost": {
                "history_replay_seconds": history_seconds, "candidate_features_seconds": feature_seconds,
                "baseline_arm_seconds": baseline_metrics["elapsed_seconds"],
                "candidate_arm_seconds": candidate["elapsed_seconds"],
                "bootstrap_seconds": bootstrap_seconds,
                "run_elapsed_seconds": perf_counter() - started,
                "process_peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            },
            "retrospective_report_labels_read": False,
        }
        report["manifest_hash"] = content_hash(report)
        write_json(output / "ablation_report.json", report)
    return {"report": str(output / "ablation_report.json"), "pooled_delta": delta, "paired_ap_interval": interval}
