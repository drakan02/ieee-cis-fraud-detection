"""Prepare label-free S1 replays and audit terminal Kafka outcomes against batch B2."""

import argparse
from hashlib import sha256
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from p3.ablation import _checked_json
from p3.bundle import Bundle
from p3.dataset import content_hash, file_hash
from p3.features import build_profile, feature_spec, source_columns
from p3.serving import update_vector_hash

DATASET = "ieee-cis-2019"
REPLAY_EPOCH_MS = 1_514_764_800_000
ATOL = 1e-7
RTOL = 1e-6
VERSIONS = ("model_version", "bundle_manifest_hash", "feature_spec_hash", "feature_order_hash", "policy_version")


def transaction(row, spec, run_id, sequence):
    return {
        "schema_version": "p3.transaction.v1", "dataset_id": DATASET, "run_id": run_id,
        "event_id": row["event_id"], "source_split": "train", "transaction_id": row["transaction_id"],
        "transaction_dt": row["transaction_dt"], "event_time_ms": REPLAY_EPOCH_MS + row["transaction_dt"] * 1000,
        "source_sequence": sequence, "identity_present": row["identity_present"],
        "attributes": {name: row[name] for name in source_columns(spec)
                       if name not in {"transaction_dt", "identity_present"}},
    }


def snapshot_vector_hash(frame, spec, index):
    fingerprint = sha256()
    for item in spec["features"]:
        value = frame[item["name"]].iat[index]
        update_vector_hash(fingerprint, item["dtype"], None if pd.isna(value) else value)
    return fingerprint.hexdigest()


def prepare(args):
    lock = json.loads(args.lock.read_text())
    bundle = Bundle(args.bundle)
    if bundle.contract["manifest_hash"] != lock["bundle_manifest_hash"]:
        raise ValueError("replay bundle differs from S1 lock")
    spec = feature_spec("snapshot")
    columns = ["event_id", "transaction_id", *source_columns(spec)]
    fixture = args.mode == "fixture"
    if fixture:
        stock = pq.read_table(args.bundle / "golden.parquet", columns=columns)
        table = stock.slice(0, 6)
        position = table.schema.get_field_index("ProductCD")
        products = table["ProductCD"].to_pylist()
        products[3] = "__s1_unseen_product__"
        table = table.set_column(position, "ProductCD", pa.array(products, type=pa.string()))
        lineage = {"golden_parquet_sha256": file_hash(args.bundle / "golden.parquet")}
    else:
        if not 1 <= args.rows <= 128:
            raise ValueError("P2 replay must have 1 to 128 rows")
        manifest = _checked_json(args.prepared / "dataset_manifest.json", "manifest_hash")
        path = args.prepared / "events.parquet"
        if (manifest["protocol"] != "P2_causal_offline"
                or manifest["manifest_hash"] != bundle.contract["prepared_manifest_hash"]
                or manifest["artifacts"]["events.parquet"]["sha256"] != file_hash(path)):
            raise ValueError("prepared P2 artifact differs from bundle lineage")
        table = pa.Table.from_batches([next(pq.ParquetFile(path).iter_batches(
            batch_size=args.rows, columns=columns))])
        if len(table) != args.rows:
            raise ValueError("prepared P2 does not have the requested rows")
        lineage = {"prepared_manifest_hash": manifest["manifest_hash"],
                   "events_parquet_sha256": manifest["artifacts"]["events.parquet"]["sha256"]}

    score_table = table.slice(0, len(table) - 2) if fixture else table
    frames = build_profile(score_table, spec)
    scores = bundle.rank(score_table)
    args.out.mkdir(parents=True, exist_ok=False)
    expected = []
    with (args.out / "input.ndjson").open("x") as handle:
        for index, row in enumerate(table.to_pylist()):
            envelope = transaction(row, spec, args.run_id, index)
            status = "SCORED"
            reason = "SHADOW_SCORE_ONLY"
            action = "SHADOW"
            if fixture and index == 4:
                envelope["attributes"]["TransactionAmt"] = "invalid-amount"
                status, reason, action = "DEFER", "FEATURE_DTYPE", "DEFER"
            if fixture and index == 5:
                envelope["event_id"] = "invalid-event-id"
                status, reason, action = "DIAGNOSTIC", "INVALID_TRANSACTION_IDENTITY", None
            text = json.dumps(envelope, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            handle.write(text + "\n")
            decision_id = content_hash([DATASET, args.run_id, envelope["event_id"],
                                       lock["model_version"], lock["policy_version"]])
            expected.append({
                "event_id": envelope["event_id"], "status": status, "reason": reason, "action": action,
                "decision_id": decision_id, "sequence": index, "transaction_id": envelope["transaction_id"],
                "transaction_dt": envelope["transaction_dt"], "event_time_ms": envelope["event_time_ms"],
                "score": float(scores[index]) if status == "SCORED" else None,
                "feature_vector_sha256": snapshot_vector_hash(frames, spec, index) if status == "SCORED" else None,
                "payload_sha256": sha256(text.encode()).hexdigest(),
            })
    with (args.out / "expected.json").open("x") as handle:
        json.dump({"mode": args.mode, "run_id": args.run_id, "lineage": lineage,
                   "versions": {key: lock[key] for key in VERSIONS}, "rows": expected}, handle, indent=2)


def equal(actual, expected, field, occurrence):
    if type(actual) is not type(expected) or actual != expected:
        raise ValueError(f"{occurrence}: {field} does not match the reference")


def verify(args):
    expected = json.loads((args.replay / "expected.json").read_text())
    captured = [json.loads(line) for line in args.captured.read_text().splitlines()]
    expected_ids = {row["event_id"]: row for row in expected["rows"]}
    seen = set()
    offsets = set()
    deltas = []
    decision_times = []
    count = {"SCORED": 0, "DEFER": 0, "DIAGNOSTIC": 0}
    for record in captured:
        out = record["payload"]
        event_id = out["event_id"]
        if event_id in seen or event_id not in expected_ids:
            raise ValueError(f"duplicate or unexpected outcome for {event_id}")
        seen.add(event_id)
        row = expected_ids[event_id]
        source = out["source"]
        offset = source["offset"]
        equal(source["topic"], args.prefix + ".transactions", "source topic", event_id)
        equal(source["partition"], 0, "source partition", event_id)
        equal(out["run_id"], expected["run_id"], "run ID", event_id)
        if type(offset) is not int or offset < 0 or offset in offsets:
            raise ValueError(f"{event_id}: invalid or duplicate source offset")
        offsets.add(offset)
        status = row["status"]
        count[status] += 1
        if status == "DIAGNOSTIC":
            for field, value in {
                "schema_version": "p3.diagnostic.v1", "occurrence_id": f"{source['topic']}:0:{offset}",
                "reason_code": row["reason"], "stage": "TRANSACTION_VALIDATION",
                "payload_sha256": row["payload_sha256"],
            }.items():
                equal(out[field], value, field, event_id)
            equal(record["key"], out["occurrence_id"], "Kafka key", event_id)
            equal(record["topic"], args.prefix + ".diagnostics", "topic", event_id)
            continue
        equal(record["key"], row["decision_id"], "Kafka key", event_id)
        equal(record["topic"], args.prefix + ".decisions", "topic", event_id)
        for field, value in {
            **expected["versions"], "schema_version": "p3.decision.v1", "dataset_id": DATASET,
            "decision_id": row["decision_id"], "revision": 0, "source_split": "train",
            "transaction_id": row["transaction_id"], "transaction_dt": row["transaction_dt"],
            "event_time_ms": row["event_time_ms"], "source_sequence": row["sequence"],
            "decision_status": status, "action": row["action"], "fraud_probability": None,
            "score_semantics": "ranking_score", "reason_codes": [row["reason"]],
            "feature_vector_sha256": row["feature_vector_sha256"],
        }.items():
            equal(out[field], value, field, event_id)
        if status == "SCORED":
            if (type(out["score"]) not in {float, int} or not 0 <= out["score"] <= 1
                    or not abs(out["score"] - row["score"]) <= ATOL + RTOL * abs(row["score"])):
                raise ValueError(f"{event_id}: score differs from batch")
            if type(out["attempts"]) is not int or not 1 <= out["attempts"] <= 2:
                raise ValueError(f"{event_id}: invalid attempts")
            deltas.append(abs(out["score"] - row["score"]))
            decision_times.append(out["decided_at_ms"] - out["received_at_ms"])
        else:
            equal(out["score"], None, "score", event_id)
            equal(out["attempts"], 0, "attempts", event_id)
    if seen != expected_ids.keys():
        raise ValueError(f"missing terminal outcomes: {sorted(expected_ids.keys() - seen)}")
    if offsets != set(range(min(offsets), min(offsets) + len(expected_ids))):
        raise ValueError("nonconsecutive input offsets in single-partition replay")
    report = {
        "mode": expected["mode"], "run_id": expected["run_id"], "versions": expected["versions"],
        "lineage": expected["lineage"], "topic_prefix": args.prefix, "topic_partitions": 1,
        "tolerance": {"atol": ATOL, "rtol": RTOL}, "input_records": len(expected_ids),
        "terminal_outcomes": count, "features_exact_for_scored": len(deltas),
        "max_abs_score_delta": max(deltas, default=None),
        "flink_decision_elapsed_ms": {
            "samples": len(decision_times), "p95": float(np.quantile(decision_times, .95)),
            "max": max(decision_times),
        },
        "input_ndjson_sha256": file_hash(args.replay / "input.ndjson"),
        "capture_ndjson_sha256": file_hash(args.captured),
    }
    with args.out.open("x") as handle:
        json.dump(report, handle, indent=2, allow_nan=False)
        handle.write("\n")
    print(json.dumps(report, ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    build = sub.add_parser("prepare")
    build.add_argument("--bundle", type=Path, default=Path("bundles/p2-001/baseline"))
    build.add_argument("--lock", type=Path, default=Path("configs/s1-b2.json"))
    build.add_argument("--prepared", type=Path, default=Path("runs/prepared-p2-001"))
    build.add_argument("--mode", choices=("fixture", "p2"), required=True)
    build.add_argument("--run-id", required=True)
    build.add_argument("--rows", type=int, default=32)
    build.add_argument("--out", type=Path, required=True)
    build.set_defaults(handler=prepare)
    audit = sub.add_parser("verify")
    audit.add_argument("--replay", type=Path, required=True)
    audit.add_argument("--captured", type=Path, required=True)
    audit.add_argument("--prefix", default="p3.s1")
    audit.add_argument("--out", type=Path, required=True)
    audit.set_defaults(handler=verify)
    args = parser.parse_args()
    args.handler(args)


if __name__ == "__main__":
    main()
