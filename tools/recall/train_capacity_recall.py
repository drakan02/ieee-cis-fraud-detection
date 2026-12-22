"""Train and select fraud rankers with a fixed per-day review capacity."""

from __future__ import annotations

import argparse
from datetime import date, timedelta
import json
from pathlib import Path
from time import perf_counter

import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pyarrow.csv as pcsv
from sklearn.metrics import average_precision_score
import xgboost as xgb

from p3.ablation import chronological_history
from p3.dataset import file_hash
from p3.features import feature_spec
from p3.history import history_spec
from p3.review_policy import top_mask, TRANSACTIONS_K

EPOCH = date(2018, 1, 1)
CAPACITY = TRANSACTIONS_K
CAPACITIES = (200, CAPACITY, 300)
# Chronological v1 comparison windows. The last window has previously been evaluated.
DATES = {
    "fit_end_exclusive": "2018-04-24", "early_stop_start": "2018-05-01",
    "selection_start": "2018-05-11", "selection_end_exclusive": "2018-05-25",
    "retrospective_start": "2018-06-01",
}
BUNDLE = Path("bundles/live-recall-v1")
RAW = Path("data/raw/ieee_cis/train_transaction.csv")
THREADS = 4
SEED = 2026
FAMILIES = {
    "lightgbm-snapshot": ("lightgbm", False),
    "lightgbm-causal-history": ("lightgbm", True),
    "xgboost-causal-history": ("xgboost", True),
}
BLENDS = {
    "blend-lgbm-xgb-history": {"lightgbm-causal-history": .5, "xgboost-causal-history": .5},
    "blend-lgbm-incumbent": {"lightgbm-causal-history": .5, "incumbent": .5},
}


def day_number(iso):
    return (date.fromisoformat(iso) - EPOCH).days


def day_label(value):
    return (EPOCH + timedelta(days=int(value))).isoformat()


def input_data(cache, work):
    ids_times = np.load(cache / "labels.npz")
    matrix = np.load(cache / "matrix.npy", mmap_mode="r")
    cols = {
        "TransactionID": pa.int64(), "TransactionDT": pa.int64(), "TransactionAmt": pa.float64(),
        "card1": pa.float64(), "addr1": pa.float64(), "D1": pa.float64(), "D2": pa.float64(),
        "D4": pa.float64(), "D10": pa.float64(), "D11": pa.float64(), "D15": pa.float64(),
    }
    csv = pcsv.read_csv(
        RAW, read_options=pcsv.ReadOptions(use_threads=False),
        convert_options=pcsv.ConvertOptions(include_columns=list(cols), column_types=cols, null_values=[""]),
    )
    assert np.array_equal(csv["TransactionID"].to_numpy(), ids_times["ids"])
    assert np.array_equal(csv["TransactionDT"].to_numpy(), ids_times["clocks"])
    assert (matrix.shape[0] == len(csv) and np.unique(ids_times["ids"]).size == len(csv)
            and np.all(np.diff(ids_times["clocks"]) >= 0))
    spec = feature_spec("snapshot")
    names = [feature["name"] for feature in spec["features"]]
    category = [feature["name"] for feature in spec["features"] if feature["dtype"] == "categorical_utf8"]
    assert matrix.shape[1] == len(names)
    clock = ids_times["clocks"]
    amount = csv["TransactionAmt"].to_numpy()
    rows = csv.select(["TransactionDT", "TransactionID", "card1", "addr1", "TransactionAmt"])
    rows = rows.rename_columns(["transaction_dt","transaction_id","card1","addr1","TransactionAmt"])
    history, history_state = chronological_history(rows, history_spec())
    anchor = {f"{name}_anchor_day": np.floor(clock / 86400 - csv[name].to_numpy())
              for name in ("D1", "D2", "D4", "D10", "D11", "D15")}
    anchor["amount_fraction"] = amount - np.floor(amount)
    anchor["day_of_week"] = (clock // 86400 + EPOCH.weekday()) % 7
    extras = np.column_stack([history.to_numpy(), *anchor.values()]).astype(np.float32)
    enriched = np.lib.format.open_memmap(work / "snapshot-with-history.npy", "w+", dtype=np.float32,
                                           shape=(len(matrix), matrix.shape[1] + extras.shape[1]))
    enriched[:, :len(names)] = matrix
    enriched[:, len(names):] = extras
    enriched.flush()
    return {
        "matrices": {False: matrix, True: enriched},
        "names": {False: names, True: [*names, *history.columns, *anchor.keys()]},
        "categories": category, "amount": amount, "history_state": history_state,
        "ids": ids_times["ids"], "clocks": clock, "day": clock // 86400, "labels": ids_times["labels"],
    }


def cutoff(data, name):
    return int(np.searchsorted(data["day"], day_number(DATES[name])))


def train(name, family, data, enriched, work, fit, early):
    matrix = data["matrices"][enriched]
    labels = data["labels"]
    features = data["names"][enriched]
    cats = data["categories"]
    print(f"Training {name} on {fit.stop:,} transactions with {len(features)} features.", flush=True)
    if family == "lightgbm":
        params = {"objective": "binary", "metric": "average_precision", "num_leaves": 48,
                  "max_bin": 63, "min_data_in_leaf": 60, "learning_rate": .08,
                  "bagging_fraction": .9, "bagging_freq": 1, "feature_fraction": .86,
                  "lambda_l2": 5, "seed": SEED, "num_threads": THREADS,
                  "force_col_wise": True, "verbosity": -1}
        train_set = lgb.Dataset(matrix[fit], label=labels[fit], feature_name=features,
                                categorical_feature=cats, params=params)
        valid_set = lgb.Dataset(matrix[early], label=labels[early], reference=train_set)
        model = lgb.train(params, train_set, num_boost_round=350, valid_sets=[valid_set],
                          callbacks=[lgb.early_stopping(28), lgb.log_evaluation(35)])
        model.save_model(str(work / f"{name}.txt"))
        return model, params, model.best_iteration
    params = {"tree_method": "hist", "max_bin": 64, "objective": "binary:logistic",
              "eval_metric": "aucpr", "nthread": THREADS, "max_depth": 7, "min_child_weight": 10,
              "eta": .12, "lambda": 5, "subsample": .9, "colsample_bytree": .82,
              "max_cat_to_onehot": 4, "max_cat_threshold": 32, "seed": SEED}
    kwargs = dict(feature_names=features, feature_types=["c" if f in cats else "q" for f in features],
                  nthread=THREADS, max_bin=64, enable_categorical=True)
    train_set = xgb.QuantileDMatrix(matrix[fit], label=labels[fit], **kwargs)
    valid_set = xgb.QuantileDMatrix(matrix[early], label=labels[early], ref=train_set, **kwargs)
    all_rounds = xgb.train(params, train_set, num_boost_round=220, evals=[(valid_set, "validation")],
                           early_stopping_rounds=25, verbose_eval=30)
    model = all_rounds[:all_rounds.best_iteration + 1]
    model.save_model(str(work / f"{name}.ubj"))
    return model, params, model.num_boosted_rounds()


def measure(labels, amount, flags):
    truth = labels == 1
    matched = truth & flags
    positives, tp, alerts = (int(mask.sum()) for mask in (truth, matched, flags))
    fraud_amount, captured = float(amount[truth].sum()), float(amount[matched].sum())
    return {
        "rows": len(labels), "fraud": positives, "alerts": alerts, "true_positives": tp,
        "recall": tp / positives if positives else None, "precision": tp / alerts if alerts else None,
        "fraud_amount": fraud_amount, "flagged_fraud_amount": captured,
        "amount_recall": captured / fraud_amount if fraud_amount else None,
        "false_positive_rate": (alerts - tp) / (len(labels) - positives) if len(labels) > positives else None,
    }


def scores_for(data, window, models):
    raw = data["matrices"][False][window]
    model_dir = BUNDLE
    m = json.loads((model_dir / "bundle.json").read_text())
    current = np.zeros(len(raw), dtype=np.float64)
    for c, weight in zip(m["components"], m["meta"]["weights"], strict=True):
        model = xgb.Booster({"nthread": THREADS}, model_file=model_dir / c["filename"])
        current += model.inplace_predict(raw, validate_features=False).astype(np.float64) * weight
    scores = {"incumbent": current}
    for name, (model, _, _) in models.items():
        family, history = FAMILIES[name]
        matrix = data["matrices"][history][window]
        if family == "lightgbm":
            scores[name] = model.predict(matrix, num_threads=THREADS)
        else:
            scores[name] = model.inplace_predict(matrix, validate_features=False).astype(np.float64)
    for name, weights in BLENDS.items():
        scores[name] = sum(scores[member] * weight for member, weight in weights.items())
    return scores


def evaluate(data, window, scores):
    labels, amounts, days, ids = (data[name][window] for name in ("labels","amount","day","ids"))
    result = {}
    for name, estimates in scores.items():
        assert np.isfinite(estimates).all()
        result[name] = {
            "ap": float(average_precision_score(labels, estimates)),
            "fixed_capacity": {str(k): measure(labels, amounts, top_mask(estimates, days, ids, k)) for k in CAPACITIES},
        }
    return result


def holdout_detail(data, window, scores, winner):
    labels, amounts, days, ids = (data[name][window] for name in ("labels","amount","day","ids"))
    flags = {name: top_mask(scores[name], days, ids, CAPACITY) for name in (winner, "incumbent")}
    unique_days = np.unique(days)
    weekly = []
    for start in range(int(unique_days[0]), int(unique_days[-1])+1, 7):
        within = (days >= start) & (days < start+7)
        weekly.append({"start": day_label(start), "end": day_label(min(start+6, unique_days[-1])),
                       **{name: measure(labels[within], amounts[within], selected[within])
                          for name, selected in flags.items()}})
    segments = {}
    for name, mask in {
        "amount_below_25": amounts < 25, "amount_25_to_74": (amounts >= 25) & (amounts < 75),
        "amount_75_to_199": (amounts >= 75) & (amounts < 200), "amount_200_up": amounts >= 200,
        "missing_proxy": data["history_state"][window] == 0, "cold_proxy": data["history_state"][window] == 1,
        "warm_proxy": data["history_state"][window] == 2,
    }.items():
        segments[name] = {method: measure(labels[mask], amounts[mask], chosen[mask])
                          for method, chosen in flags.items()}
    positions = np.searchsorted(unique_days, days)
    positives = np.bincount(positions, weights=labels)
    tp = {name: np.bincount(positions, weights=labels * chosen) for name, chosen in flags.items()}
    blocks = np.random.default_rng(SEED).integers(0, len(unique_days), size=(2000, int(np.ceil(len(unique_days)/7))))
    samples = ((blocks[:, :, None] + np.arange(7)) % len(unique_days)).reshape(len(blocks), -1)[:, :len(unique_days)]
    delta = (tp[winner][samples].sum(axis=1) - tp["incumbent"][samples].sum(axis=1)) / positives[samples].sum(axis=1)
    return {"by_week": weekly, "by_segment": segments, "paired_recall_delta_interval": np.quantile(delta,[.025,.975]).tolist()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--cache", type=Path, required=True)
    global RAW, BUNDLE
    parser.add_argument("--incumbent",type=Path,default=BUNDLE)
    parser.add_argument("--raw",type=Path,default=RAW)
    args = parser.parse_args()
    RAW, BUNDLE = args.raw, args.incumbent
    args.work.mkdir(parents=True, exist_ok=True)
    t0 = perf_counter()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(1)
    d = input_data(args.cache, args.work)
    print(f"Prepared point-in-time features in {perf_counter()-t0:.1f}s.", flush=True)
    fit = slice(0, cutoff(d,"fit_end_exclusive"))
    usable = day_number(DATES["selection_start"])*86400 - 7*86400
    early = slice(cutoff(d,"early_stop_start"), int(np.searchsorted(d["clocks"], usable, side="right")))
    selection = slice(cutoff(d,"selection_start"), cutoff(d,"selection_end_exclusive"))
    test = slice(cutoff(d,"retrospective_start"), None)
    recipes = {}
    for name,(family,enriched) in FAMILIES.items():
        recipes[name] = train(name, family, d, enriched, args.work, fit, early)
    selection_predictions = scores_for(d, selection, recipes)
    selection_report = evaluate(d, selection, selection_predictions)
    def rank(name):
        metrics = selection_report[name]["fixed_capacity"][str(CAPACITY)]
        return (metrics["true_positives"], metrics["flagged_fraud_amount"], selection_report[name]["ap"])
    winner = max(selection_report, key=rank)
    frozen = {
        "protocol":"full_train_demo", "label_delay_seconds":604800,
        "early_stop_rows":early.stop-early.start, "winner":winner,"capacity":CAPACITY,"secondary_capacities":list(CAPACITIES),
        "selection_rule":"maximize captured labeled fraud at fixed daily capacity; tie break captured amount then AP",
        "dates_utc":DATES,"candidates":{name:{"parameters":params,"rounds":rounds}
                                      for name,(_,params,rounds) in recipes.items()},
        "blends":BLENDS,"incumbent_artifacts":json.loads((BUNDLE/"bundle.json").read_text())["artifacts"],
        "selection":selection_report,"training_rows":fit.stop,
        "retrospective_scope":"June to July labeled replay already used in earlier work; official test labels unavailable.",
        "history_rule":"History A reads previous ordered events only; label-free transactions during maturation gaps remain observable.",
        "feature_contract":{str(key):value for key,value in d["names"].items()},
        "inputs": {"train_csv_sha256":file_hash(RAW),"code_sha256":file_hash(Path(__file__))},
    }
    with (args.work/"selection.json").open("x") as handle:
        json.dump(frozen,handle,indent=2)
        handle.write("\n")
    if winner == "blend-lgbm-xgb-history":
        from shutil import copyfile
        candidate = args.work/"candidate"
        candidate.mkdir()
        members = []
        for name, weight in BLENDS[winner].items():
            family = FAMILIES[name][0]
            filename = name+(".txt" if family=="lightgbm" else ".ubj")
            copyfile(args.work/filename, candidate/filename)
            members.append({"model":filename,"family":family,"weight":weight,
                            "sha256":file_hash(candidate/filename),"feature_names":d["names"][True]})
        vocab = json.loads((args.cache/"labels-source.json").read_text())
        manifest = {"name":winner,"members":members,"protocol":"full_train_demo",
                    "selection_sha256":file_hash(args.work/"selection.json"),
                    "inference_sources":{"base_vocabulary":vocab}}
        (candidate/"manifest.json").write_text(json.dumps(manifest,indent=2))
    print("Frozen selection:", winner, json.dumps(selection_report[winner]["fixed_capacity"][str(CAPACITY)]), flush=True)

    test_predictions = scores_for(d, test, recipes)
    retrospective = evaluate(d, test, test_predictions)
    details = holdout_detail(d, test, test_predictions, winner)
    summary = {**frozen,"retrospective":retrospective,"winner_check":details,
               "elapsed_seconds":perf_counter()-t0}
    (args.work/"report.json").write_text(json.dumps(summary,indent=2)+"\n")
    np.savez(args.work/"retrospective-scores.npz", transaction_id=d["ids"][test], day=d["day"][test],
             truth=d["labels"][test], amount=d["amount"][test], **test_predictions)
    for name, result in retrospective.items():
        print(name, round(result["ap"],4), json.dumps(result["fixed_capacity"][str(CAPACITY)]), flush=True)
    print("Total", summary["elapsed_seconds"], flush=True)


if __name__ == "__main__":
    main()
