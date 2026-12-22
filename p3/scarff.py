"""SCARFF-inspired review disclosure and independent learner snapshots for P2 replay."""

import argparse
from collections import defaultdict
import json
from pathlib import Path

import joblib
import numpy as np
import pyarrow.parquet as pq
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.tree import DecisionTreeClassifier

from p3.bundle import Bundle
from p3.dataset import content_hash, file_hash
from p3.features import build_profile, feature_spec, source_columns
from p3.replay_s1 import DATASET, transaction
from p3.review_policy import DEFAULT_K, POLICY, top_proxies

DAY = 86_400
SEED = 42
CHANNELS = ("review-feedback", "delayed-labels")


def ndjson(path):
    with path.open() as handle:
        for line in handle:
            yield json.loads(line)


def write_rows(path, rows):
    with path.open("x") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n")


def write_json(path, body):
    with path.open("x") as handle:
        json.dump(body, handle, ensure_ascii=False, indent=2, allow_nan=False)
        handle.write("\n")


def sample(args):
    if not 1 <= args.per_day <= 200 or not 22 <= args.days <= 60 or args.start_day < 0:
        raise ValueError("sample 1 to 200 events/day over 22 to 60 days")
    event_file = args.prepared / "events.parquet"
    manifest = json.loads((args.prepared / "dataset_manifest.json").read_text())
    bundle = Bundle(args.bundle)
    if (file_hash(event_file) != manifest["artifacts"]["events.parquet"]["sha256"]
            or manifest["manifest_hash"] != bundle.contract["prepared_manifest_hash"]):
        raise ValueError("event file differs from the B2 lineage")
    if args.start_day * DAY < bundle.contract["fit_mature_before_dt"]:
        raise ValueError("review simulation must start after the frozen B2 fit cutoff")
    times = pq.read_table(event_file, columns=["transaction_dt", "transaction_id"])
    dt = times["transaction_dt"].to_numpy()
    ids = times["transaction_id"].to_numpy()
    order = np.lexsort((ids, dt))
    days = dt[order] // DAY
    selected_ids = []
    for day in range(args.start_day, args.start_day + args.days):
        indices = order[np.searchsorted(days, day):np.searchsorted(days, day + 1)]
        if len(indices):
            selected_ids.extend(ids[indices[np.linspace(
                0, len(indices) - 1, min(len(indices), args.per_day), dtype=np.int64)]].tolist())
    spec = feature_spec("snapshot")
    fields = ["event_id", "transaction_id", *source_columns(spec)]
    cohort = pq.read_table(event_file, columns=fields, filters=[("transaction_id", "in", selected_ids)])
    cohort = cohort.sort_by([("transaction_dt", "ascending"), ("transaction_id", "ascending")])
    if len(cohort) != len(selected_ids):
        raise ValueError("sample count mismatch")
    args.out.mkdir(parents=True, exist_ok=False)
    pq.write_table(cohort, args.out / "events-sample.parquet", compression="zstd")
    write_rows(args.out / "input.ndjson", (
        transaction(row, spec, args.run_id, offset) for offset, row in enumerate(cohort.to_pylist())))
    write_json(args.out / "sample.json", {
        "run_id": args.run_id, "rows": len(cohort), "start_day": args.start_day,
        "closed_days_exclusive": args.start_day + args.days, "bundle_manifest_sha256": bundle.contract["manifest_hash"],
        "rows_per_day_max": args.per_day, "prepared_manifest_hash": manifest["manifest_hash"],
        "events_sample_sha256": file_hash(args.out / "events-sample.parquet"),
        "input_sha256": file_hash(args.out / "input.ndjson"),
    })
    print(f"{len(cohort)} label-free events")


def review_records(outcomes, tx_path, budget, closed_days, run, bundle_hash):
    """A finite sample closes only after full terminal and scored-witness coverage."""
    if not 1 <= budget <= DEFAULT_K:
        raise ValueError("invalid proxy budget")
    events = {}
    for row in ndjson(tx_path):
        if row["event_id"] in events or row["run_id"] != run:
            raise ValueError("duplicate event or wrong sample")
        events[row["event_id"]] = row
    decisions = {}
    witnesses = {}
    source_topic = None
    for record in ndjson(outcomes):
        row = record["payload"]
        key = row["event_id"]
        if row["run_id"] != run or key not in events:
            raise ValueError("unexpected outcome in review cohort")
        source = row["source"]
        if source_topic is None:
            source_topic = source["topic"]
        if (not source_topic.endswith(".transactions") or source["topic"] != source_topic
                or source["partition"] != 0 or record["partition"] != 0
                or type(source["offset"]) is not int or source["offset"] < 0
                or row["transaction_id"] != events[key]["transaction_id"]
                or row["transaction_dt"] != events[key]["transaction_dt"]):
            raise ValueError("review source differs from sample")
        prefix = source_topic.removesuffix(".transactions")
        if row["schema_version"] == "p3.decision.v1":
            if (row["decision_status"] not in ("SCORED", "DEFER")
                    or record["topic"] != f"{prefix}.decisions" or record["key"] != row["decision_id"]
                    or row["source_sequence"] != events[key]["source_sequence"]
                    or row["bundle_manifest_hash"] != bundle_hash):
                raise ValueError("unexpected decision in review cohort")
            if key in decisions:
                raise ValueError("repeated terminal decision")
            decisions[key] = row
        elif row["schema_version"] == "p3.history-witness.v1":
            if key in witnesses or record["topic"] != f"{prefix}.history" or record["key"] != key:
                raise ValueError("unexpected or repeated history witness")
            witnesses[key] = row
        else:
            raise ValueError("unexpected record in review capture")
    if set(decisions) != events.keys():
        raise ValueError("terminal decision coverage incomplete")
    # Capture order can differ across output topics. Source offsets must still follow input order.
    offsets = [decisions[key]["source"]["offset"] for key in events]
    if any(a >= b for a, b in zip(offsets, offsets[1:])):
        raise ValueError("source offsets do not follow the review sample")
    grouped = defaultdict(list)
    for event, decision in decisions.items():
        if decision["decision_status"] == "DEFER":
            continue
        score = decision["score"]
        if decision["action"] != "SHADOW" or type(score) not in (float, int) or not 0 <= score <= 1:
            raise ValueError("invalid scored decision")
        witness = witnesses.get(event)
        if not witness or witness["source"] != decision["source"] or witness["transaction_dt"] != decision["transaction_dt"]:
            raise ValueError("missing or mismatched history witness")
        proxy = witness["entity_proxy"]
        attrs = events[event]["attributes"]
        expected = (content_hash([int(attrs["card1"]), int(attrs["addr1"])])
                    if attrs.get("card1") is not None and attrs.get("addr1") is not None else None)
        if expected != proxy:
            raise ValueError("review proxy differs from input")
        day = decision["transaction_dt"] // DAY
        if day < closed_days:
            grouped[day].append({"event_id": event, "entity_proxy": proxy,
                                 "score": score, "model_version": decision["model_version"]})
    selected = {}
    for day in sorted(grouped):
        for winner in top_proxies(grouped[day], budget):
            key = f"{run}/{day}/{winner['entity_proxy']}/{POLICY}"
            selected[key] = {**winner, "schema_version": "p3.review.v1", "dataset_id": DATASET,
                             "run_id": run, "review_id": key, "day": day,
                             "selection_policy": POLICY, "selected_at_dt": (day + 1) * DAY}
    return events, selected


def export_reviews(args):
    manifest = json.loads((args.sample / "sample.json").read_text())
    path = args.sample / "input.ndjson"
    if file_hash(path) != manifest["input_sha256"]:
        raise ValueError("review input differs from the sample")
    run = manifest["run_id"]
    events, selected = review_records(args.outcomes, path, args.budget, manifest["closed_days_exclusive"],
                                      run, manifest["bundle_manifest_sha256"])
    if len(events) != manifest["rows"]:
        raise ValueError("sample size differs from manifest")
    from tempfile import NamedTemporaryFile
    with NamedTemporaryFile(dir=args.out.parent, mode="w", delete=False) as handle:
        tmp = Path(handle.name)
        for key, row in selected.items():
            handle.write(json.dumps({"topic": f"p3.{run}.reviews", "key": key, "payload": row},
                                    sort_keys=True, allow_nan=False) + "\n")
    try:
        if args.out.exists():
            if file_hash(args.out) != file_hash(tmp):
                raise ValueError("different review capture already exists")
        else:
            args.out.hardlink_to(tmp)
    finally:
        tmp.unlink()


def verify_reviews(outcomes, review_capture, tx_path, budget, closed_days, run, bundle_hash):
    events, selected = review_records(outcomes, tx_path, budget, closed_days, run, bundle_hash)
    observed = {}
    duplicates = 0
    for record in ndjson(review_capture):
        key, row = record["key"], record["payload"]
        if record["topic"] != f"p3.{run}.reviews" or key not in selected or row != selected[key]:
            raise ValueError("review differs from top proxy reference")
        duplicates += int(key in observed)
        observed[key] = row
    if observed != selected:
        raise ValueError("review coverage incomplete")
    return events, sorted(observed.values(), key=lambda row: (row["day"], row["rank"])), duplicates


def disclose(args):
    sample_manifest = json.loads((args.sample / "sample.json").read_text())
    run = sample_manifest["run_id"]
    if file_hash(args.sample / "input.ndjson") != sample_manifest["input_sha256"]:
        raise ValueError("review input differs from the sample")
    events, reviews, repeated_reviews = verify_reviews(args.outcomes, args.reviews, args.sample / "input.ndjson",
        args.budget, sample_manifest["closed_days_exclusive"], run, sample_manifest["bundle_manifest_sha256"])
    label_file = args.prepared / "labels/train.parquet"
    manifest = json.loads((args.prepared / "dataset_manifest.json").read_text())
    if (sample_manifest["prepared_manifest_hash"] != manifest["manifest_hash"]
            or manifest["artifacts"]["labels/train.parquet"]["sha256"] != file_hash(label_file)):
        raise ValueError("label file differs from the P2 manifest")
    truth = pq.read_table(label_file, filters=[("event_id", "in", list(events))]).to_pylist()
    if len(truth) != len(events):
        raise ValueError("ground truth incomplete for simulation")
    by_event = {row["event_id"]: row for row in truth}
    review_truth = {row["event_id"]: row for row in reviews}

    def disclose_one(event, channel, available, selected=None):
        actual = by_event[event]
        if actual["transaction_dt"] != events[event]["transaction_dt"] or actual["is_fraud"] not in (0, 1):
            raise ValueError("event and label disagree")
        return {
            "schema_version": "p3.label.v1", "dataset_id": DATASET, "run_id": run, "event_id": event,
            "label_id": content_hash([DATASET, run, event, channel, 0]),
            "source": channel, "revision": 0, "transaction_dt": actual["transaction_dt"],
            "available_dt": available, "is_fraud": actual["is_fraud"],
            "selection_policy": selected["selection_policy"] if selected else None,
            "review_id": selected["review_id"] if selected else None,
        }

    delayed = [disclose_one(key, CHANNELS[1], row["transaction_dt"] + args.delay * DAY)
               for key, row in events.items()]
    feedback = [disclose_one(key, CHANNELS[0], row["selected_at_dt"] + DAY, row)
                for key, row in review_truth.items()]
    args.out.mkdir(parents=True, exist_ok=False)
    for channel, rows in zip(CHANNELS, (feedback, delayed), strict=True):
        write_rows(args.out / f"{channel}.ndjson", sorted(rows, key=lambda row: (row["available_dt"], row["event_id"])))
    by_proxy = defaultdict(bool)
    for event, value in events.items():
        attrs = value["attributes"]
        if attrs["card1"] is not None and attrs["addr1"] is not None:
            proxy = content_hash([int(attrs["card1"]), int(attrs["addr1"])])
            key = value["transaction_dt"] // DAY, proxy
            by_proxy[key] |= bool(by_event[event]["is_fraud"])
    proxy_fraud = sum(by_proxy[(row["day"], row["entity_proxy"])] for row in reviews)
    write_json(args.out / "disclosure.json", {
        "run_id": run, "simulation": "fixed top proxy review on scored and drained days",
        "budget_proxy_per_day": args.budget, "independent_delay_days": args.delay, "feedback_days_after_review": 1,
        "reviews": len(reviews), "review_duplicates_collapsed": repeated_reviews, "review_days": len({r["day"] for r in reviews}),
        "proxy_precision_at_k": proxy_fraud / len(reviews) if reviews else None,
        "simulated_feedback_labels": len(feedback), "simulated_delayed_labels": len(delayed),
        "events_sample_sha256": sample_manifest["events_sample_sha256"], "label_source_sha256": file_hash(label_file),
        "review_capture_sha256": file_hash(args.reviews), "outcomes_capture_sha256": file_hash(args.outcomes),
    })


def available_labels(capture, run, cutoff, delay=7):
    unique = {}
    latest = {}
    repeated = 0
    for record in ndjson(capture):
        row = record["payload"]
        source = row["source"]
        event = row["event_id"]
        label_id = content_hash([DATASET, run, event, source, row["revision"]])
        if (row["run_id"] != run or row["dataset_id"] != DATASET or row["schema_version"] != "p3.label.v1"
                or source not in CHANNELS or record["topic"] != f"p3.{run}.{source}" or record["key"] != event
                or type(row["transaction_dt"]) is not int or row["transaction_dt"] < 0
                or label_id != row["label_id"] or type(row["available_dt"]) is not int
                or type(row["revision"]) is not int or row["revision"] < 0 or type(row["is_fraud"]) is not int
                or row["is_fraud"] not in (0, 1) or row["available_dt"] < row["transaction_dt"]):
            raise ValueError("invalid simulated label contract")
        if source == CHANNELS[0]:
            parts = str(row.get("review_id")).split("/")
            if (row.get("selection_policy") != POLICY or len(parts) != 4 or parts[0] != run
                    or parts[1] != str(row["transaction_dt"] // DAY) or parts[3] != POLICY
                    or len(parts[2]) != 64 or any(c not in "0123456789abcdef" for c in parts[2])):
                raise ValueError("feedback does not identify a review for this day")
        elif row.get("review_id") is not None or row.get("selection_policy") is not None:
            raise ValueError("delayed label carries review metadata")
        earliest = ((row["transaction_dt"] // DAY + 2) * DAY if source == CHANNELS[0]
                    else row["transaction_dt"] + delay * DAY)
        if row["available_dt"] < earliest:
            raise ValueError("label released before its channel permits")
        if label_id in unique:
            if unique[label_id] != row:
                raise ValueError("conflicting label revision")
            repeated += 1
            continue
        unique[label_id] = row
        key = source, event
        if row["available_dt"] <= cutoff and (key not in latest or row["revision"] > latest[key]["revision"]):
            latest[key] = row
    pending = sum((CHANNELS[1], row["event_id"]) not in latest
                  for row in unique.values() if row["source"] == CHANNELS[1] and row["revision"] == 0)
    return latest.values(), pending, repeated


def rank_inputs(frame, names):
    matrix = frame[names].to_numpy(dtype=np.float32, copy=True)
    np.nan_to_num(matrix, copy=False, nan=-999)
    return matrix


def train(args):
    if args.cutoff_day < 21 or args.delay not in (0, 1, 7, 14):
        raise ValueError("training requires a mature cutoff and registered delay")
    cutoff = args.cutoff_day * DAY
    path = args.sample / "events-sample.parquet"
    manifest = json.loads((args.sample / "sample.json").read_text())
    if manifest["events_sample_sha256"] != file_hash(path):
        raise ValueError("sample feature input differs from the replay manifest")
    samples = pq.read_table(path)
    ids = samples["event_id"].to_pylist()
    by_id = {event: index for index, event in enumerate(ids)}
    dt = samples["transaction_dt"].to_pylist()
    features = feature_spec("core")
    frame = build_profile(samples, features)
    names = [item["name"] for item in features["features"] if item["dtype"] == "float32"]
    data = rank_inputs(frame, names)
    visible, pending, repeats = available_labels(args.captured_labels, manifest["run_id"], cutoff, args.delay)
    feedback = []
    delayed = defaultdict(list)
    last = args.cutoff_day - args.delay
    for label in visible:
        day = label["transaction_dt"] // DAY
        index = by_id[label["event_id"]]
        if label["transaction_dt"] != dt[index]:
            raise ValueError("label timestamp differs from feature cohort")
        if label["source"] == CHANNELS[0]:
            values = [samples[name][index].as_py() for name in ("card1", "addr1")]
            if None in values or content_hash(list(map(int, values))) != label["review_id"].split("/")[2]:
                raise ValueError("feedback proxy differs from feature cohort")
        example = index, label["is_fraud"], label["label_id"]
        if label["source"] == CHANNELS[0] and cutoff - 14 * DAY < label["available_dt"] <= cutoff:
            feedback.append(example)
        elif label["source"] == CHANNELS[1] and last - 13 <= day < last:
            delayed[day].append(example)

    def fit(model, examples):
        indexes, labels, _ = zip(*examples, strict=True)
        model.fit(data[list(indexes)], labels)
        return model

    if {label for _, label, _ in feedback} != {0, 1}:
        raise ValueError("feedback learner lacks two classes at this cutoff")
    feedback_model = fit(RandomForestClassifier(n_estimators=48, max_depth=8, n_jobs=2,
                                                 random_state=SEED, class_weight="balanced_subsample"), feedback)
    rng = np.random.default_rng(SEED)
    delayed_models = {}
    used = []
    for day, rows in sorted(delayed.items()):
        fraud = [row for row in rows if row[1]]
        genuine = [row for row in rows if not row[1]]
        if not fraud or not genuine:
            continue
        count = min(len(fraud), len(genuine))
        positives = [fraud[i] for i in rng.choice(len(fraud), count, replace=False)]
        negatives = [genuine[i] for i in rng.choice(len(genuine), count, replace=False)]
        used.extend(positives + negatives)
        delayed_models[day] = fit(DecisionTreeClassifier(max_depth=8, random_state=SEED + day),
                                  positives + negatives)
    if not delayed_models:
        raise ValueError("delayed learner lacks a two-class daily cohort")
    args.out.mkdir(parents=True, exist_ok=False)
    target = args.out / "candidate.joblib"
    joblib.dump({"feedback": feedback_model, "delayed": delayed_models, "features": names, "weights": [0.5, 0.5]}, target)
    reloaded = joblib.load(target)
    probe = data[:min(8, len(data))]
    for original, model in [(feedback_model, reloaded["feedback"]),
                            *((tree, reloaded["delayed"][day]) for day, tree in delayed_models.items())]:
        if not np.array_equal(original.predict_proba(probe), model.predict_proba(probe)):
            raise ValueError("reloaded learner differs on probe")
    cutoff_ids = {row[2] for row in feedback + used}
    write_json(args.out / "candidate.json", {
        "schema_version": "p3.scarff-shadow-candidate.v1", "run_id": manifest["run_id"], "cutoff_day": args.cutoff_day,
        "cutoff_dt": cutoff, "delay_days": args.delay, "pending_delayed_labels": pending, "seed": SEED,
        "duplicate_label_deliveries_collapsed": repeats, "feedback_training_rows": len(feedback),
        "feedback_training_positives": sum(row[1] for row in feedback), "delayed_training_rows": len(used),
        "delayed_tree_days": sorted(delayed_models), "blend_weights": [0.5, 0.5],
        "feature_spec_hash": features["spec_hash"], "feature_names": names, "score_semantics": "ranking_score",
        "events_sample_sha256": manifest["events_sample_sha256"], "label_capture_sha256": file_hash(args.captured_labels),
        "reference_bundle_sha256": manifest["bundle_manifest_sha256"], "reference_start_day": manifest["start_day"],
        "training_label_ids_sha256": content_hash(sorted(cutoff_ids)), "artifact_sha256": file_hash(target),
        "golden_reload_rows": len(probe), "activation": "offline_shadow_candidate",
    })


def evaluate(args):
    """Compare each learner on later transactions that were unavailable at fit cutoff."""
    model_manifest = json.loads((args.candidate / "candidate.json").read_text())
    cutoff = model_manifest["cutoff_dt"]
    end = cutoff + args.days * DAY
    if not 1 <= args.days <= 7:
        raise ValueError("evaluate one to seven days after training cutoff")
    sources = json.loads((args.prepared / "dataset_manifest.json").read_text())
    tree = Bundle(args.bundle)
    if (sources["manifest_hash"] != tree.contract["prepared_manifest_hash"]
            or model_manifest["reference_bundle_sha256"] != tree.contract["manifest_hash"]
            or model_manifest["reference_start_day"] * DAY < tree.contract["fit_mature_before_dt"]):
        raise ValueError("evaluation requires the locked B2 review policy after its fit cutoff")
    artifact = args.candidate / "candidate.joblib"
    paths = [args.prepared / name for name in ("events.parquet", "labels/train.parquet")]
    if (file_hash(artifact) != model_manifest["artifact_sha256"]
            or any(file_hash(path) != sources["artifacts"][path.relative_to(args.prepared).as_posix()]["sha256"]
                   for path in paths)):
        raise ValueError("evaluation artifact or sources differ from their manifest")
    models = joblib.load(artifact)
    filters = [("transaction_dt", ">=", cutoff), ("transaction_dt", "<", end)]
    profile = feature_spec("snapshot")
    columns = ["event_id", "transaction_id", *source_columns(profile)]
    cohort = pq.read_table(paths[0], columns=columns, filters=filters)
    if not len(cohort):
        raise ValueError("evaluation cohort is empty")
    label_table = pq.read_table(paths[1], columns=["event_id", "is_fraud"], filters=filters)
    labels = dict(zip(label_table["event_id"].to_pylist(), label_table["is_fraud"].to_pylist(), strict=True))
    cohort_ids = cohort["event_id"].to_pylist()
    transaction_ids = cohort["transaction_id"].to_pylist()
    if set(cohort_ids) != labels.keys() or len(labels) != len(cohort_ids):
        raise ValueError("held-out evaluation labels and rows differ")
    truth = np.array([labels[event] for event in cohort_ids])
    if len(set(truth)) != 2:
        raise ValueError("evaluation requires both classes")
    core = feature_spec("core")
    if core["spec_hash"] != model_manifest["feature_spec_hash"] or models["features"] != model_manifest["feature_names"]:
        raise ValueError("candidate feature contract changed")
    matrix = rank_inputs(build_profile(cohort, core), models["features"])
    feedback = models["feedback"].predict_proba(matrix)[:, 1]
    delayed = np.mean([tree.predict_proba(matrix)[:, 1] for tree in models["delayed"].values()], axis=0)
    predictions = {"b2_snapshot": tree.rank(cohort), "feedback_only": feedback, "delayed_only": delayed,
                   "scarff_blend": 0.5 * feedback + 0.5 * delayed}
    by_day = defaultdict(list)
    for index, dt in enumerate(cohort["transaction_dt"].to_pylist()):
        by_day[dt // DAY].append(index)
    positives = int(truth.sum())
    reports = {}
    for arm, values in predictions.items():
        reviews = []
        for indexes in by_day.values():
            order = sorted(indexes, key=lambda i: (-values[i], transaction_ids[i]))
            reviews.extend(order[:len(order) // 100])
        hits = int(truth[reviews].sum())
        reports[arm] = {
            "average_precision": float(average_precision_score(truth, values)),
            "roc_auc": float(roc_auc_score(truth, values)),
            "reviewed": len(reviews), "reviewed_fraud": hits, "recall_at_daily_1pct": hits / positives,
            "precision_at_daily_1pct": hits / len(reviews) if reviews else None,
        }
    write_json(args.out, {
        "protocol": "P2_retrospective_scarff_adaptation_pilot", "cutoff_dt": cutoff,
        "end_exclusive_dt": end, "rows": len(cohort), "fraud": positives,
        "delay_days": model_manifest["delay_days"], "candidate_sha256": model_manifest["artifact_sha256"],
        "bundle_manifest_sha256": tree.contract["manifest_hash"], "prepared_manifest_hash": sources["manifest_hash"],
        "results": reports,
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    build = actions.add_parser("sample")
    build.add_argument("--prepared", type=Path, default=Path("runs/prepared-p2-001"))
    build.add_argument("--run-id", required=True)
    build.add_argument("--days", type=int, default=36)
    build.add_argument("--start-day", type=int, default=81)
    build.add_argument("--bundle", type=Path, default=Path("bundles/p2-001/baseline"))
    build.add_argument("--per-day", type=int, default=40)
    build.add_argument("--out", type=Path, required=True)
    build.set_defaults(handler=sample)
    export = actions.add_parser("reviews")
    export.add_argument("--sample", type=Path, required=True)
    export.add_argument("--outcomes", type=Path, required=True)
    export.add_argument("--budget", type=int, default=DEFAULT_K)
    export.add_argument("--out", type=Path, required=True)
    export.set_defaults(handler=export_reviews)
    reveal = actions.add_parser("disclose")
    reveal.add_argument("--sample", type=Path, required=True)
    reveal.add_argument("--prepared", type=Path, default=Path("runs/prepared-p2-001"))
    reveal.add_argument("--outcomes", type=Path, required=True)
    reveal.add_argument("--reviews", type=Path, required=True)
    reveal.add_argument("--budget", type=int, default=100)
    reveal.add_argument("--delay", type=int, choices=(0, 1, 7, 14), default=7)
    reveal.add_argument("--out", type=Path, required=True)
    reveal.set_defaults(handler=disclose)
    fit = actions.add_parser("train")
    fit.add_argument("--sample", type=Path, required=True)
    fit.add_argument("--captured-labels", type=Path, required=True)
    fit.add_argument("--cutoff-day", type=int, required=True)
    fit.add_argument("--delay", type=int, choices=(0, 1, 7, 14), default=7)
    fit.add_argument("--out", type=Path, required=True)
    fit.set_defaults(handler=train)
    compare = actions.add_parser("evaluate")
    compare.add_argument("--candidate", type=Path, required=True)
    compare.add_argument("--prepared", type=Path, default=Path("runs/prepared-p2-001"))
    compare.add_argument("--bundle", type=Path, default=Path("bundles/p2-001/baseline"))
    compare.add_argument("--days", type=int, default=1)
    compare.add_argument("--out", type=Path, required=True)
    compare.set_defaults(handler=evaluate)
    args = parser.parse_args()
    args.handler(args)


if __name__ == "__main__":
    main()
