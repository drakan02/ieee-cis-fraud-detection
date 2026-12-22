"""Package the selected history ensemble and refresh dashboard aggregates from the training CSV."""

import argparse
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile

import numpy as np

from p3.capacity import CapacityEnsemble, PROFILE, capacity_feature_spec
from p3.dataset import content_hash, file_hash

MODEL_VERSION = "blend-lgbm-xgb-history"
EPOCH = date(2018, 1, 1)
SELECTION_START = "2018-05-11"
SELECTION_END = "2018-05-25"
RETROSPECTIVE_START = "2018-06-01"
TARGET_PER_DAY = 250


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def day_number(iso):
    return (date.fromisoformat(iso) - EPOCH).days


def metrics(scores, days, labels, threshold):
    flagged = scores >= threshold
    alerts = int(flagged.sum())
    fraud = int(labels.sum())
    caught = int((flagged & labels).sum())
    unique, groups = np.unique(days, return_inverse=True)
    per_day = np.bincount(groups[flagged], minlength=len(unique))
    return {"rows": len(scores), "days": len(unique), "alerts": alerts, "fraud": fraud,
            "caught": caught, "recall": caught / fraud, "precision": caught / alerts,
            "mean_alerts_per_day": float(per_day.mean()), "min_alerts_per_day": int(per_day.min()),
            "max_alerts_per_day": int(per_day.max())}


def golden_requests(matrix, scores, ids, items, vocabulary, state_version, snapshots):
    cols = {item["name"]: i for i, item in enumerate(items)}
    gap = matrix[:, cols["history_604800s_gap_seconds"]]
    count = matrix[:, cols["history_604800s_count"]]
    # Use distinct labeled source windows plus both missing and populated state cases.
    indices = sorted({
        0, 1, 100, 10_000, len(ids) - 1, int(np.flatnonzero(gap == 0)[0]),
        int(np.flatnonzero(count > 3)[0]), int(np.flatnonzero(np.isnan(count))[0]),
        int(np.nanargmax(count)),
    })
    raw = snapshots.iloc[indices]
    for i, row in zip(indices, raw.to_dict(orient="records"), strict=True):
        values = [
            None if np.isnan(value) else
            vocabulary[item["name"]][int(value)] if item["dtype"] == "categorical_utf8" else float(value)
            for item, value in zip(items, matrix[i], strict=True)
        ]
        status = "MISSING_PROXY" if np.isnan(count[i]) else "AVAILABLE" if count[i] else "NO_PRIOR_EVENTS"
        fingerprint = None
        if status != "MISSING_PROXY":
            key = json.dumps([int(row["card1"]), int(row["addr1"])], separators=(",", ":"))
            fingerprint = sha256(key.encode()).hexdigest()
        yield {"request": {"schema_version": "p3.feature.v1", "dataset_id": "ieee-cis-2019",
                           "run_id": "golden", "event_id": f"ieee-cis-2019:train:{ids[i]}",
                           "state_version": state_version, "history_policy": "STREAM_PRIOR_ONLY",
                           "warmup_status": status, "entity_proxy": fingerprint, "values": values,
                           "missing_mask": [value is None for value in values]},
               "expected_score": float(scores[i])}


def dashboard(stage, prior, dates, labels, scores, threshold, digest):
    days = prior["days"]
    for month, rows in days.items():
        for row in rows:
            left, right = np.searchsorted(dates, [day_number(f"{month}-{row[0]:02d}"),
                                                  day_number(f"{month}-{row[0]:02d}") + 1])
            assert row[1] == row[5] == right - left and row[6] == int(labels[left:right].sum())
            flagged = scores[left:right] >= threshold
            row[3] = row[1]
            row[4] = int(flagged.sum())
            row[7] = int((flagged & labels[left:right]).sum())
    july_first = dates == day_number("2018-07-01")
    assert july_first.sum() == 2739 and labels[july_first].sum() == 122
    july_flags = july_first & (scores >= threshold)
    july_alerts = int(july_flags.sum())
    july_caught = int((july_flags & labels).sum())
    write_json(stage / "runs/capacity-model-v2/dashboard-aggregates.json",
               {"days": days, "model_manifest_hash": digest, "threshold": threshold,
                "august_first_source": "2018-07-01", "august_first_alerts": july_alerts,
                "august_first_detected": july_caught})
    data = "\n".join(
        f'    "{month}": [\n' +
        "\n".join("      " + ", ".join(json.dumps(row, separators=(",", ":")) for row in rows[i:i+4]) + ","
                   for i in range(0, len(rows), 4)) + "\n    ],"
        for month, rows in days.items()
    )
    js = Path("dashboard/business.js").read_text()
    start = js.index("  // UTC CSV totals and retrospective scores")
    end = js.index("  let newestMonth", start)
    js = js[:start] + f"""  // UTC CSV totals and retrospective scores from {MODEL_VERSION} at the fixed release threshold.
  // [day, unique IDs, value × 1000, scored, alerts, labeled, confirmed fraud, detected fraud]
  const historyDays = {{
{data}
  }};
  // 1 July reference is separate from the August ledger and series.
  const augustReference = {{value: 422578.544, transactions: 2739, alerted: {july_alerts}}};
""" + js[end:]
    (stage / "dashboard").mkdir(exist_ok=True)
    (stage / "dashboard/business.js").write_text(js)
    return {"alerts": july_alerts, "caught": july_caught}


def main():
    import pyarrow.csv as pcsv

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--matrix", type=Path, required=True, help="Enriched matrix produced by train_capacity_recall.py")
    parser.add_argument("--labels", type=Path, required=True, help="Row IDs, source clock and labels from features_cache.py")
    parser.add_argument("--stage", type=Path, required=True, help="Destination for the candidate release files")
    parser.add_argument("--raw",type=Path,default=Path("data/raw/ieee_cis/train_transaction.csv"))
    parser.add_argument("--candidate",type=Path,required=True)
    args = parser.parse_args()
    raw_file, candidate = args.raw,args.candidate
    source = json.loads((candidate / "manifest.json").read_text())
    if (source.get("name") != MODEL_VERSION or source.get("protocol") != "full_train_demo"
            or source.get("selection_sha256") != file_hash(candidate.parent/"selection.json")):
        raise ValueError("Expected frozen full-train demo selection and history ensemble")
    source_vocab = source["inference_sources"]["base_vocabulary"]
    baseline = Path(source_vocab["path"])
    if file_hash(baseline) != source_vocab["sha256"]:
        raise ValueError("Snapshot vocabulary differs from the candidate's")
    vocabulary = json.loads(baseline.read_text())["components"][0]["vocabulary"]
    spec = capacity_feature_spec()
    names = [item["name"] for item in spec["features"]]
    matrix = np.load(args.matrix, mmap_mode="r")
    labels_file = np.load(args.labels)
    dates, labels, ids = labels_file["clocks"] // 86_400, labels_file["labels"].astype(bool), labels_file["ids"]
    raw = pcsv.read_csv(raw_file, convert_options=pcsv.ConvertOptions(
        include_columns=["TransactionID", "TransactionDT", "isFraud", "TransactionAmt", "card1", "addr1"]))
    np.testing.assert_array_equal(ids, raw["TransactionID"].to_numpy())
    np.testing.assert_array_equal(labels_file["clocks"], raw["TransactionDT"].to_numpy())
    np.testing.assert_array_equal(labels, raw["isFraud"].to_numpy())
    assert matrix.shape == (len(ids), len(names)) and np.all(np.diff(dates) >= 0)
    model = CapacityEnsemble(candidate, source["members"], names, threads=3)
    scores = np.empty(len(matrix), dtype=np.float64)
    for index in range(0, len(matrix), 32_768):
        rows = matrix[index:index + 32_768]
        scores[index:index + len(rows)] = model.predict(rows)

    selection = (dates >= day_number(SELECTION_START)) & (dates < day_number(SELECTION_END))
    target = TARGET_PER_DAY * (day_number(SELECTION_END) - day_number(SELECTION_START))
    threshold = float(np.partition(scores[selection], -target)[-target])
    retro = dates >= day_number(RETROSPECTIVE_START)
    policy = {"threshold": threshold, "operator": "ranking_score_greater_or_equal",
              "method": "fixed_threshold_from_selection_window_alert_volume",
              "target_alerts_per_day_in_selection": TARGET_PER_DAY,
              "selection_window_utc": {"start": SELECTION_START, "end_exclusive": SELECTION_END},
              "selection": metrics(scores[selection], dates[selection], labels[selection], threshold),
              "retrospective": metrics(scores[retro], dates[retro], labels[retro], threshold),
              "retrospective_start_utc": RETROSPECTIVE_START}

    bundle = args.stage / "bundles/live-capacity-history-v2"
    bundle.mkdir(parents=True, exist_ok=True)
    spec_path = bundle / "features-snapshot.json"
    golden_path = bundle / "golden.json"
    write_json(spec_path, spec)
    write_json(golden_path, list(golden_requests(matrix, scores, ids, spec["features"], vocabulary,
                                                spec["state_version"], raw.select(["card1", "addr1"]).to_pandas())))
    for member in source["members"]:
        copyfile(candidate / member["model"], bundle / member["model"])
    contract = {"schema_version": "p3.capacity-bundle.v1", "model_version": MODEL_VERSION,
                "protocol":{"protocol":"full_train_demo"}, "candidate_manifest_sha256": file_hash(candidate / "manifest.json"),
                "policy": policy, "members": source["members"], "vocabulary": vocabulary,
                "golden_sha256": file_hash(golden_path)}
    digest = content_hash(contract)
    write_json(bundle / "bundle.json", {**contract, "manifest_hash": digest})
    lock = json.loads(Path("configs/s1-recall.json").read_text())
    lock.update({"scorer": PROFILE, "model_version": MODEL_VERSION, "bundle_manifest_hash": digest,
                 "feature_spec_hash": spec["spec_hash"], "feature_spec_file_sha256": file_hash(spec_path),
                 "feature_order_hash": content_hash(names)})
    write_json(args.stage / "configs/s1-capacity-history.json", lock)
    write_json(args.stage / "configs/live-model.json",
               {"bundle": str(bundle.relative_to(args.stage)), "lock": "configs/s1-capacity-history.json"})
    prior = {"days":{}}
    amount = raw["TransactionAmt"].to_numpy()
    for day in np.unique(dates):
        iso = date.fromordinal(EPOCH.toordinal()+int(day)).isoformat()
        if iso >= "2018-07-01":
            continue
        mask = dates == day
        rows = int(mask.sum())
        prior["days"].setdefault(iso[:7],[]).append([int(iso[-2:]),rows,int(round(amount[mask].sum()*1000)),
                                                  rows,0,rows,int(labels[mask].sum()),0])
    july = dashboard(args.stage, prior, dates, labels, scores, threshold, digest)
    write_json(args.stage / "runs/capacity-model-v2/live-policy.json",
               {"model_manifest_hash": digest, "rows_scored": len(scores), "july_first": july, **policy})
    print(json.dumps({"manifest_hash": digest, **policy, "july_first": july}, indent=2))


if __name__ == "__main__":
    main()
