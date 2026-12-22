"""Select tree hyperparameters and rounds entirely within each locked inner fold."""
from hashlib import sha256
import json
from pathlib import Path
import resource
import sys
from time import perf_counter, process_time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from sklearn.metrics import average_precision_score
from threadpoolctl import threadpool_limits

from p3.ablation import _load_control
from p3.baseline import _fold_slices, _metrics, _split_manifest
from p3.dataset import PROTOCOL, content_hash, file_hash, id_bytes, new_output, write_json
from p3.derived import profile_frames, profile_spec
from p3.estimators import TREE_FAMILIES, FitEncoder, estimator, fit, fitted_iterations, score
from p3.features import source_columns
from p3.protocol import KEYS, ORDER, validate_prepared


def search_config(path):
    value = json.loads(path.read_text())
    rounds = value["rounds"]
    groups = value["families"]
    if (value["version"] != "p3.nested-tree-search.v1" or set(groups) != set(TREE_FAMILIES)
            or not rounds or any(type(n) is not int or n < 1 for n in rounds) or rounds != sorted(set(rounds))
            or len({len(trials) for trials in groups.values()}) != 1):
        raise ValueError("invalid nested search configuration or unequal budgets")
    for trials in groups.values():
        if not 1 <= len(trials) <= 20 or len({trial["name"] for trial in trials}) != len(trials):
            raise ValueError("invalid number of unique search trials")
        for trial in trials:
            profile_spec(trial["profile"])
    return value


def _trial_config(base, family, recipe):
    return {**base, family: {**base[family], **recipe["params"]}}


def _categories(profile):
    return [item["name"] for item in profile_spec(profile)["features"] if item["dtype"] == "categorical_utf8"]


def _inner_trial(family, frame, labels, initial, stop, config, recipe, grid):
    started = perf_counter()
    categories = _categories(recipe["profile"])
    setting = _trial_config(config, family, recipe)
    encoder = FitEncoder(family, categories, setting)
    train = encoder.fit_transform(frame.iloc[initial])
    model = estimator(family, setting, categories, grid[-1])
    warnings = fit(model, train, labels[initial])
    del train
    validation = encoder.transform(frame.iloc[stop])
    iterations = fitted_iterations(family, model)
    candidates = [
        {"rounds": n, "average_precision": average_precision_score(labels[stop], score(family, model, validation, n))}
        for n in sorted({min(n, iterations) for n in grid})
    ]
    best = max(candidates, key=lambda item: (item["average_precision"], -item["rounds"]))
    return {"recipe": recipe, "inner_candidates": candidates, **best,
            "elapsed_seconds": perf_counter() - started, "fit_warnings": warnings}


def train_recipe(family, frame, labels, config, recipe, rounds):
    categories = _categories(recipe["profile"])
    setting = _trial_config(config, family, recipe)
    encoder = FitEncoder(family, categories, setting)
    matrix = encoder.fit_transform(frame)
    model = estimator(family, setting, categories, rounds)
    warnings = fit(model, matrix, labels)
    return model, encoder, warnings


def _search_fold(family, frames, labels, parts, config, trials, rounds):
    inner = []
    for recipe in trials:
        result = _inner_trial(family, frames[recipe["profile"]], labels, parts["inner_fit"],
                              parts["inner_stop"], config, recipe, rounds)
        print(f"{family} inner {recipe['name']} AP={result['average_precision']:.6f} "
              f"rounds={result['rounds']}", file=sys.stderr, flush=True)
        inner.append(result)
    best = max(inner, key=lambda trial: (trial["average_precision"], -trial["rounds"]))
    frame = frames[best["recipe"]["profile"]]
    before = perf_counter()
    model, encoder, warnings = train_recipe(
        family, frame.iloc[parts["outer_refit"]], labels[parts["outer_refit"]],
        config, best["recipe"], best["rounds"],
    )
    seconds = perf_counter() - before
    before = perf_counter()
    predictions = score(family, model, encoder.transform(frame.iloc[parts["outer_validation"]]))
    return predictions, {
        "trials": inner, "selected_recipe": best["recipe"], "selected_rounds": best["rounds"],
        "outer_iterations": fitted_iterations(family, model), "outer_fit_seconds": seconds,
        "outer_score_seconds": perf_counter() - before, "outer_warnings": warnings,
    }


def run(prepared, split_path, baseline, config_path, family, output):
    started, process_started = perf_counter(), process_time()
    search = search_config(config_path)
    trials = search["families"][family]
    prepared_info = validate_prepared(prepared)
    split = _split_manifest(split_path, prepared_info)
    snapshot = profile_spec("snapshot")
    b2, report, control, _ = _load_control(baseline, prepared_info, split, snapshot)
    config = b2["config"]
    calibration = split["cutoffs"]["calibration_start"]
    delay = split["config"]["label_delay_seconds"]
    filters = [("transaction_dt", "<", calibration), ("transaction_dt", "<=", calibration - delay)]
    labeled = pq.read_table(prepared / "labels/train.parquet", columns=[*KEYS, "is_fraud"],
                            filters=filters).sort_by(ORDER)
    if any(labeled[column].null_count for column in labeled.column_names):
        raise ValueError("null key, timestamp or target in development")
    keys, labels = labeled.select(KEYS), labeled["is_fraud"].to_numpy()
    folds = list(_fold_slices(split_path, split, keys, labels))
    identity = {
        "schema_version": "p3.nested-tree-run.v1", "protocol": PROTOCOL, "family": family,
        "prepared_manifest_hash": prepared_info["manifest_hash"], "split_manifest_hash": split["manifest_hash"],
        "baseline_manifest_hash": report["manifest_hash"], "baseline_run_identity": b2["run_identity_hash"],
        "baseline_config": config, "search_config": search, "search_config_hash": content_hash(search),
        "profiles": {k: profile_spec(k)["spec_hash"] for k in ("snapshot", "snapshot-derived")},
        "code_sha256": {n: file_hash(Path(__file__).with_name(n)) for n in ("search.py", "derived.py")},
        "runtime": b2["runtime"], "retrospective_report_labels_read": False,
    }
    identity["run_identity_hash"] = content_hash(identity)
    with new_output(output):
        write_json(output / "run-spec.json", identity)
        table = pq.read_table(prepared / "events.parquet",
                              columns=list(dict.fromkeys([*KEYS, *source_columns(snapshot)])), filters=filters)
        if not table.select(KEYS).equals(keys):
            table = table.sort_by(ORDER)
        if not table.select(KEYS).equals(keys):
            raise ValueError("event keys differ from development labels")
        frames = profile_frames(table)
        del table
        for profile, frame in frames.items():
            spec = profile_spec(profile)
            if list(frame) != [item["name"] for item in spec["features"]]:
                raise ValueError(f"frame does not match {profile} feature order")
            write_json(output / f"features-{profile}.json", spec)
        fold_reports, tables = [], []
        with threadpool_limits(limits=config["threads"]):
            for index, parts in enumerate(folds):
                values, result = _search_fold(family, frames, labels, parts, config, trials, search["rounds"])
                val = parts["outer_validation"]
                cohort = keys.slice(val.start, val.stop - val.start)
                metrics = _metrics(labels[val], values, cohort, config["daily_budget_bps"])
                result.update(fold=index, metrics=metrics)
                fold_reports.append(result)
                table = cohort.append_column("fold", pa.array(np.full(len(cohort), index, dtype=np.int16)))
                table = table.append_column("is_fraud", pa.array(labels[val])).append_column("score", pa.array(values))
                tables.append(table)
                print(f"{family} fold={index} outer AP={metrics['average_precision']:.6f}", file=sys.stderr, flush=True)
        oof = pa.concat_tables(tables)
        keys_and_label = [*KEYS, "fold", "is_fraud"]
        if not oof.select(keys_and_label).equals(control.select(keys_and_label)):
            raise ValueError("search OOF IDs or labels differ from B2")
        pq.write_table(oof, output / "oof.parquet", compression="zstd")
        pooled = _metrics(oof["is_fraud"].to_numpy(), oof["score"].to_numpy(), oof,
                          config["daily_budget_bps"], daily=True)
        metrics = {
            "schema_version": "p3.nested-tree-metrics.v1", "run_identity_hash": identity["run_identity_hash"],
            "family": family, "folds": fold_reports, "pooled": pooled,
            "trials_per_fold": len(trials), "elapsed_seconds": perf_counter() - started,
            "cpu_seconds": process_time() - process_started,
            "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "oof_sha256": file_hash(output / "oof.parquet"),
            "oof_id_sha256": sha256(id_bytes(oof["transaction_id"])).hexdigest(),
        }
        metrics["manifest_hash"] = content_hash(metrics)
        write_json(output / "metrics.json", metrics)
    return {"report": str(output / "metrics.json"), "family": family,
            "average_precision": pooled["average_precision"], "roc_auc": pooled["roc_auc"]}
