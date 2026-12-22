"""Train the M1 controls on the locked P2 development folds."""
from hashlib import sha256
from importlib.metadata import version
import json
from pathlib import Path
import platform
import resource
import sys
from time import perf_counter

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from sklearn.metrics import average_precision_score
from threadpoolctl import threadpool_limits

from p3.dataset import PROTOCOL, content_hash, file_hash, id_bytes, new_output, write_json
from p3.estimators import FAMILIES, TREE_FAMILIES, FitEncoder, estimator, fit, fitted_iterations, score
from p3.features import PROFILES, build_profile, check_profiles, feature_spec, source_columns
from p3.protocol import KEYS, ORDER, validate_prepared
from p3.ranking import ranking_metrics

FOLD_PARTITIONS = ("inner_fit", "inner_stop", "outer_refit", "outer_validation")


def _load_config(path):
    config = json.loads(path.read_text())
    rounds, budgets = config["round_candidates"], config["daily_budget_bps"]
    if (config["schema_version"] != "p3.baseline-config.v1" or config["protocol"] != PROTOCOL
            or config["primary_metric"] != "average_precision"
            or type(config["threads"]) is not int or config["threads"] < 1
            or type(config["seed"]) is not int
            or not rounds or any(type(n) is not int or n < 1 for n in rounds)
            or rounds != sorted(set(rounds))
            or 100 not in budgets or any(type(n) is not int or not 0 < n <= 10_000 for n in budgets)
            or budgets != sorted(set(budgets))):
        raise ValueError("invalid baseline configuration")
    return config


def _split_manifest(path, prepared):
    result = json.loads((path / "split_manifest.json").read_text())
    if (result["schema_version"] != "p3.split.v1" or result["protocol"] != PROTOCOL
            or result["prepared_manifest_hash"] != prepared["manifest_hash"]
            or result["manifest_hash"] != content_hash({k: v for k, v in result.items() if k != "manifest_hash"})
            or result["config_hash"] != content_hash(result["config"])
            or result["report_labels_read"] is not False or len(result["folds"]) < 3
            or not 0 < result["cutoffs"]["calibration_start"] < result["cutoffs"]["report_start"]
            < prepared["holdout_cutoff_dt"]):
        raise ValueError("split manifest does not match the sealed P2 data")
    return result


def _fold_slices(path, split, keys, labels):
    delay = split["config"]["label_delay_seconds"]
    times = keys["transaction_dt"].to_numpy()
    ids = keys["transaction_id"].to_numpy()
    if not len(labels) or not np.isin(labels, [0, 1]).all():
        raise ValueError("development labels must be binary")
    if len(np.unique(ids)) != len(ids):
        raise ValueError("duplicate transaction ID in development")
    previous_outer_end = None
    for fold_number, entry in enumerate(split["folds"]):
        parts = {}
        inner, outer = entry["inner_cutoff_dt"], entry["outer_cutoff_dt"]
        for partition in FOLD_PARTITIONS:
            name = entry[partition]
            if name != f"fold-{fold_number}-{partition.replace('_', '-')}.parquet":
                raise ValueError(f"unexpected fold path: {name}")
            expected = split["artifacts"][name]
            if file_hash(path / name) != expected["sha256"]:
                raise ValueError(f"fold artifact differs from manifest: {name}")
            rows = pq.read_table(path / name)
            stamps = rows["transaction_dt"].to_numpy()
            available = rows["label_available_dt"].to_numpy()
            start = int(np.searchsorted(times, stamps[0]))
            end = start + len(rows)
            selected = slice(start, end)
            positive = int(labels[selected].sum())
            if (len(rows) != expected["rows"] or stamps[0] != expected["min_transaction_dt"]
                    or stamps[-1] != expected["max_transaction_dt"]
                    or not keys.slice(start, len(rows)).equals(rows.select(KEYS))
                    or sha256(id_bytes(rows["transaction_id"])).hexdigest() != expected["transaction_ids_sha256"]
                    or not np.array_equal(available, stamps + delay)
                    or not 0 < positive < len(rows) or positive != expected["positive_labels"]):
                raise ValueError(f"fold rows or labels disagree with the locked cohort: {name}")
            parts[partition] = selected

        inner_fit, stop, refit, validation = (parts[key] for key in FOLD_PARTITIONS)
        if (inner_fit != slice(0, int(np.searchsorted(times, min(inner - 1, inner - delay), side="right")))
                or refit != slice(0, int(np.searchsorted(times, min(outer - 1, outer - delay), side="right")))
                or not inner_fit.stop <= stop.start < stop.stop == refit.stop <= validation.start
                or times[stop.start] != inner or times[validation.start] != outer
                or (previous_outer_end is not None and validation.start != previous_outer_end)):
            raise ValueError(f"fold {fold_number} violates nested fit/label maturity or outer time order")
        previous_outer_end = validation.stop
        yield parts

    if previous_outer_end != len(times):
        raise ValueError("final validation does not reach the locked development maturity boundary")


def _metrics(labels, scores, keys, budgets, *, daily=False):
    return ranking_metrics(
        labels, scores, keys["transaction_id"].to_numpy(), keys["transaction_dt"].to_numpy(),
        budgets, daily=daily,
    )


def _fit_fold(family, frame, labels, parts, categories, config):
    selection = None
    fit_warnings = []
    selected_rounds = None
    inner_seconds = None
    if family in TREE_FAMILIES:
        start = perf_counter()
        initial, stop = parts["inner_fit"], parts["inner_stop"]
        encoder = FitEncoder(family, categories, config)
        matrix = encoder.fit_transform(frame.iloc[initial])
        inner_model = estimator(family, config, categories, config["round_candidates"][-1])
        fit_warnings.extend(fit(inner_model, matrix, labels[initial]))
        del matrix
        trained = fitted_iterations(family, inner_model)
        stop_matrix = encoder.transform(frame.iloc[stop])
        candidate_rounds = sorted({min(rounds, trained) for rounds in config["round_candidates"]})
        selection = [
            {"rounds": rounds, "average_precision": average_precision_score(
                labels[stop], score(family, inner_model, stop_matrix, rounds),
            )}
            for rounds in candidate_rounds
        ]
        selected_rounds = max(selection, key=lambda item: (item["average_precision"], -item["rounds"]))["rounds"]
        inner_seconds = perf_counter() - start
        del inner_model, stop_matrix, encoder

    start = perf_counter()
    refit, validation = parts["outer_refit"], parts["outer_validation"]
    if family == "prevalence":
        values = np.full(validation.stop - validation.start, labels[refit].mean(), dtype=np.float64)
        return values, {"outer_refit_seconds": perf_counter() - start}

    encoder = FitEncoder(family, categories, config)
    matrix = encoder.fit_transform(frame.iloc[refit])
    outer_model = estimator(family, config, categories, selected_rounds)
    fit_warnings.extend(fit(outer_model, matrix, labels[refit]))
    refit_seconds = perf_counter() - start
    del matrix
    start = perf_counter()
    values = score(family, outer_model, encoder.transform(frame.iloc[validation]))
    return values, {
        "inner_candidates": selection, "inner_seconds": inner_seconds, "selected_rounds": selected_rounds,
        "outer_iterations": fitted_iterations(family, outer_model), "outer_refit_seconds": refit_seconds,
        "outer_score_seconds_with_transform": perf_counter() - start, "fit_warnings": fit_warnings,
    }


def _run_arm(output, name, family, profile, frame, spec, keys, labels, folds, config):
    categories = [item["name"] for item in spec["features"] if item["dtype"] == "categorical_utf8"] if spec else []
    budgets = config["daily_budget_bps"]
    score_tables, fold_stats = [], []
    started = perf_counter()
    for index, parts in enumerate(folds):
        scores, fit_stats = _fit_fold(family, frame, labels, parts, categories, config)
        validation = parts["outer_validation"]
        y = labels[validation]
        selected = keys.slice(validation.start, len(y))
        metrics = _metrics(y, scores, selected, budgets)
        score_tables.append(selected.append_column("fold", pa.array(np.full(len(y), index, dtype=np.int16)))
                            .append_column("is_fraud", pa.array(y)).append_column("score", pa.array(scores)))
        fold_stats.append({
            "fold": index, "fit": fit_stats, "metrics": metrics,
            "validation_transaction_ids_sha256": sha256(id_bytes(selected["transaction_id"])).hexdigest(),
        })
        print(f"{name} fold={index} AP={metrics['average_precision']:.6f}", file=sys.stderr, flush=True)

    arm_output = output / name
    oof = pa.concat_tables(score_tables)
    with new_output(arm_output):
        path = arm_output / "oof.parquet"
        pq.write_table(oof, path, compression="zstd")
        pooled = _metrics(oof["is_fraud"].to_numpy(), oof["score"].to_numpy(), oof, budgets, daily=True)
        result = {
            "arm": name, "family": family, "profile": profile, "feature_spec_hash": spec["spec_hash"] if spec else None,
            "folds": fold_stats, "pooled": pooled, "elapsed_seconds": perf_counter() - started,
            "process_peak_rss_kib_so_far": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "oof_transaction_ids_sha256": sha256(id_bytes(oof["transaction_id"])).hexdigest(),
            "oof_parquet_sha256": file_hash(path),
        }
        write_json(arm_output / "metrics.json", result)
    return result


def run(prepared, split_path, config_path, output):
    check_profiles()
    config = _load_config(config_path)
    prepared_manifest = validate_prepared(prepared)
    split = _split_manifest(split_path, prepared_manifest)
    calibration = split["cutoffs"]["calibration_start"]
    delay = split["config"]["label_delay_seconds"]
    filters = [("transaction_dt", "<", calibration), ("transaction_dt", "<=", calibration - delay)]
    labeled = pq.read_table(prepared / "labels/train.parquet", columns=[*KEYS, "is_fraud"], filters=filters).sort_by(ORDER)
    if any(labeled[column].null_count for column in labeled.column_names):
        raise ValueError("null key, timestamp or target in development")
    keys, labels = labeled.select(KEYS), labeled["is_fraud"].to_numpy()
    folds = list(_fold_slices(split_path, split, keys, labels))
    specs = {profile: feature_spec(profile) for profile in PROFILES}
    packages = ("pyarrow", "numpy", "pandas", "scikit-learn", "scipy", "catboost", "lightgbm", "xgboost-cpu", "threadpoolctl")
    source_dir = Path(__file__).parent
    source_files = ("baseline.py", "features.py", "estimators.py", "ranking.py", "protocol.py", "dataset.py")
    identity = {
        "schema_version": "p3.baseline-run.v1",
        "protocol": PROTOCOL,
        "evaluation_scope": "mature_development_outer_validation_only",
        "prepared_manifest_hash": prepared_manifest["manifest_hash"],
        "split_manifest_hash": split["manifest_hash"],
        "config": config, "config_hash": content_hash(config),
        "code_sha256": {name: file_hash(source_dir / name) for name in source_files},
        "feature_spec_hashes": {profile: spec["spec_hash"] for profile, spec in specs.items()},
        "runtime": {"python": platform.python_version(), "packages": {name: version(name) for name in packages}},
        "label_frame_upper_dt_exclusive": calibration,
        "maximum_evaluation_label_available_dt": int(keys["transaction_dt"][-1].as_py()) + delay,
        "round_selection": "maximize inner average precision on a fixed tree-prefix grid, ties to fewer rounds, then refit",
        "label_cutoffs": split["folds"],
    }
    output.mkdir(parents=True, exist_ok=False)
    identity["run_identity_hash"] = content_hash(identity)
    write_json(output / "run-spec.json", identity)
    for profile, spec in specs.items():
        write_json(output / f"features-{profile}.json", spec)

    results = []
    with threadpool_limits(limits=config["threads"]):
        results.append(_run_arm(output, "prevalence", "prevalence", None, None, None, keys, labels, folds, config))
        for profile, spec in specs.items():
            columns = list(dict.fromkeys([*KEYS, *source_columns(spec)]))
            table = pq.read_table(prepared / "events.parquet", columns=columns, filters=filters)
            if not table.select(KEYS).equals(keys):
                table = table.sort_by(ORDER)
            if not table.select(KEYS).equals(keys):
                raise ValueError(f"{profile} event IDs or order disagree with development labels")
            frame = build_profile(table, spec)
            del table
            for family in FAMILIES:
                name = f"{profile}-{family}"
                results.append(_run_arm(output, name, family, profile, frame, spec, keys, labels, folds, config))
            del frame

    ids_hashes = {result["oof_transaction_ids_sha256"] for result in results}
    if len(ids_hashes) != 1:
        raise ValueError("OOF transaction IDs differ between baseline arms")
    eligible = [result for result in results if result["family"] in TREE_FAMILIES]
    b2 = min(eligible, key=lambda item: (-item["pooled"]["average_precision"], -item["pooled"]["roc_auc"], item["arm"]))
    summary = {
        "schema_version": "p3.baseline-report.v1", "protocol": PROTOCOL,
        "run_identity_hash": identity["run_identity_hash"], "oof_transaction_ids_sha256": ids_hashes.pop(),
        "retrospective_report_labels_read": False,
        "b2": {"arm": b2["arm"], "feature_spec_hash": b2["feature_spec_hash"],
               "family": b2["family"], "profile": b2["profile"], "config_hash": identity["config_hash"],
               "oof_parquet_sha256": b2["oof_parquet_sha256"],
               "selection": "highest pooled AP among Core and Snapshot trees, ties to ROC-AUC then arm name"},
        "arms": {
            result["arm"]: {
                "rows": result["pooled"]["rows"], "positives": result["pooled"]["positives"],
                "coverage": result["pooled"]["coverage"], "average_precision": result["pooled"]["average_precision"],
                "roc_auc": result["pooled"]["roc_auc"],
                "recall_at_daily_1pct": result["pooled"]["daily_budgets_bps"]["100"]["recall"],
                "precision_at_daily_1pct": result["pooled"]["daily_budgets_bps"]["100"]["precision"],
                "metrics_path": f"{result['arm']}/metrics.json",
                "metrics_sha256": file_hash(output / result["arm"] / "metrics.json"),
                "oof_path": f"{result['arm']}/oof.parquet", "oof_parquet_sha256": result["oof_parquet_sha256"],
            } for result in results
        },
    }
    summary["manifest_hash"] = content_hash(summary)
    write_json(output / "baseline_report.json", summary)
    return {"report": str(output / "baseline_report.json"), **summary}
