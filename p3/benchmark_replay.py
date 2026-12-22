"""Build an open-loop P2 load cohort and report observed Kafka and ClickHouse visibility."""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import numpy as np
import pyarrow.parquet as pq

from p3.dataset import file_hash, content_hash
from p3.load_profile import load_check, measured_load, repeats
from p3.features import feature_spec, source_columns
from p3.replay_s1 import transaction
from p3.scarff import ndjson, write_json


def benchmark_config():
    root = Path(__file__).resolve().parents[1]
    return {name: file_hash(root / name) for name in (
        "configs/s3-b2.json", "configs/s1-b2.json", "compose.s1.yaml", "compose.s2.yaml",
        "compose.s3.yaml", "streaming/sql/s2.sql", "streaming/run-s3.sh",
        "p3/benchmark_replay.py", "p3/load_profile.py",
    )}


def prepare(args):
    if args.rows < 1 or args.warmup < 0:
        raise ValueError("invalid benchmark cohort size")
    spec = feature_spec("snapshot")
    names = ["event_id", "transaction_id", *source_columns(spec)]
    event_file = args.prepared / "events.parquet"
    manifest = json.loads((args.prepared / "dataset_manifest.json").read_text())
    expected_sha = manifest["artifacts"]["events.parquet"]["sha256"]
    if file_hash(event_file) != expected_sha:
        raise ValueError("P2 benchmark input hash mismatch")
    args.out.mkdir(parents=True, exist_ok=False)
    target = args.out / "input.ndjson"
    count = 0
    ids = set()
    prior = (0, 0)
    with target.open("x") as writer:
        for batch in pq.ParquetFile(event_file).iter_batches(batch_size=4096, columns=names):
            for row in batch.to_pylist():
                key = row["transaction_dt"], row["transaction_id"]
                if key < prior or row["event_id"] in ids:
                    raise ValueError("input benchmark cohort must be ordered and unique")
                ids.add(row["event_id"])
                prior = key
                writer.write(json.dumps(transaction(row, spec, args.run_id, count), separators=(",", ":"),
                                       ensure_ascii=False, allow_nan=False) + "\n")
                count += 1
                if count == args.rows + args.warmup:
                    break
            if count == args.rows + args.warmup:
                break
    if count != args.rows + args.warmup:
        raise ValueError("insufficient P2 rows")
    write_json(args.out / "cohort.json", {
        "run_id": args.run_id, "rows_total": count, "warmup_rows": args.warmup, "measurement_rows": args.rows,
        "events_sha256": expected_sha, "input_sha256": file_hash(target), "preflight": benchmark_config(),
    })


def observe_analytics(args):
    # Each successful query observes exactly a prefix of storage Kafka offsets.
    # This assumption is only used in the fault-free, one-partition load profile.
    if not args.run_id.replace("-", "").replace("_", "").isalnum() or not args.run_id.isascii():
        raise ValueError("unsupported benchmark run ID")
    user = os.environ.get("S2_CLICKHOUSE_USER", "p3")
    password = os.environ.get("S2_CLICKHOUSE_PASSWORD", "")
    watermark = -1
    total = 0
    expires = time.monotonic() + args.seconds
    with args.out.open("x") as observed:
        while time.monotonic() < expires and total < args.rows:
            query = f"""SELECT decision_id, kafka_offset,
                JSONExtractUInt(payload, 'source', 'offset') AS source_offset
                FROM p3.decisions_canonical
                WHERE run_id = '{args.run_id}' AND kafka_partition = 0 AND kafka_offset > {watermark}
                ORDER BY kafka_offset FORMAT JSONEachRow"""
            request = Request(args.url + "/?" + urlencode({"query": query}),
                              headers={"X-ClickHouse-User": user, "X-ClickHouse-Key": password})
            try:
                with urlopen(request, timeout=3) as response:
                    result = response.read().splitlines()
            except (URLError, TimeoutError):
                time.sleep(args.interval)
                continue
            now = time.time_ns() // 1_000_000
            for item in result:
                row = json.loads(item)
                watermark = int(row["kafka_offset"])
                observed.write(json.dumps({**row, "observed_at_ms": now}) + "\n")
                total += 1
            observed.flush()
            if total < args.rows:
                time.sleep(args.interval)
        if total != args.rows:
            raise ValueError(f"analytics-visible coverage {total}/{args.rows}")


def quantiles(values):
    if not values:
        return None
    q = np.quantile(values, [.5, .95, .99])
    return {"p50": float(q[0]), "p95": float(q[1]), "p99": float(q[2]), "max": max(values),
            "samples": len(values)}


def summarize(args):
    metadata = json.loads((args.cohort / "cohort.json").read_text())
    rows = metadata["rows_total"]
    cut = metadata["warmup_rows"]
    if type(rows) is not int or type(cut) is not int or not 0 <= cut < rows:
        raise ValueError("invalid benchmark row counts")
    config = benchmark_config()
    if "preflight" in metadata and config != metadata["preflight"]:
        raise ValueError("benchmark configuration changed during replay")
    config["flink-job.jar"] = file_hash(args.cohort / "flink-job.jar")
    image = args.cohort / "scorer-image.txt"
    config["scorer_id"] = image.read_text().strip() if image.exists() else ""
    config["observer_interval"] = args.observer_interval
    reproducible = ("preflight" in metadata and bool(re.fullmatch(r"sha256:[0-9a-f]{64}", config["scorer_id"]))
                    and metadata.get("measurement_rows") == rows - cut)
    producer = {}
    if file_hash(args.cohort / "input.ndjson") != metadata["input_sha256"]:
        raise ValueError("input cohort changed during replay")
    for occurrence in ndjson(args.acks):
        offset = occurrence["offset"]
        if (occurrence["partition"] != 0 or type(offset) is not int or offset in producer
                or not 0 <= offset < rows or type(occurrence["producer_ack_ms"]) is not int
                or occurrence["producer_ack_ms"] < occurrence["offered_at_ms"]):
            raise ValueError("producer coverage mismatch")
        producer[offset] = occurrence
    if len({p["key"] for p in producer.values()}) != rows:
        raise ValueError("load requires distinct event IDs and full ACK coverage")
    wall = [producer[i]["offered_at_ms"] for i in range(rows)]
    if all("offer_elapsed_ms" in p for p in producer.values()):
        ticks = [producer[i]["offer_elapsed_ms"] for i in range(rows)]
        load = measured_load(wall, ticks, cut, args.rate, "nanoTime")
    else:
        load = load_check(wall, cut, args.rate)
        reproducible = False
    source_count = 0
    for offset, source in enumerate(ndjson(args.cohort/"input.ndjson")):
        source_count += 1
        if offset not in producer or producer[offset]["key"] != source["event_id"]:
            raise ValueError("ACKs do not match the input cohort")
    if source_count != rows:
        raise ValueError("source cohort has the wrong number of records")
    decisions = {}
    decision_lags = []
    rpc_lags = []
    flink_lags = []
    analytics_lags = []
    counts = Counter()
    reasons = Counter()
    for observation in ndjson(args.decisions):
        payload = observation["payload"]
        offset = payload["source"]["offset"]
        if (payload["source"]["partition"] != 0 or payload["run_id"] != metadata["run_id"]
                or payload["source"]["topic"] != f"p3.{metadata['run_id']}.transactions"
                or observation.get("topic") != f"p3.{metadata['run_id']}.decisions"
                or observation.get("partition") != 0 or observation.get("key") != payload["decision_id"]
                or offset not in producer or offset in decisions or producer[offset]["key"] != payload["event_id"]):
            raise ValueError("unexpected or duplicate terminal decision")
        decisions[offset] = payload["decision_id"]
        if offset >= cut:
            counts[payload["decision_status"]] += 1
            if payload["decision_status"] == "DEFER":
                reasons.update(payload["reason_codes"])
            decision_lags.append(observation["observed_at_ms"] - producer[offset]["producer_ack_ms"])
            if payload.get("intake_at_ms") is not None:
                flink_lags.append(payload["decided_at_ms"] - payload["intake_at_ms"])
            if payload["decision_status"] == "SCORED" and payload.get("rpc_started_at_ms") is not None:
                rpc_lags.append(payload["decided_at_ms"] - payload["rpc_started_at_ms"])
    analytics = set()
    for observed in ndjson(args.analytics):
        offset = int(observed["source_offset"])
        if offset in analytics or decisions.get(offset) != observed["decision_id"]:
            raise ValueError("canonical ClickHouse output differs from committed Kafka")
        analytics.add(offset)
        if offset >= cut:
            analytics_lags.append(observed["observed_at_ms"] - producer[offset]["producer_ack_ms"])
    if (set(producer) != set(range(rows)) or len(decisions) != rows or analytics != decisions.keys()
            or len(set(decisions.values())) != rows or set(counts) - {"SCORED","DEFER"}):
        raise ValueError("Kafka and ClickHouse coverage disagree")
    intervals = [producer[i]["offered_at_ms"] for i in range(cut, rows)]
    seconds = load["seconds"]
    coverage = counts["SCORED"] / len(intervals)
    stats = {"scoring_elapsed_ms": quantiles(rpc_lags), "decision_visible_ms": quantiles(decision_lags),
             "analytics_visible_ms": quantiles(analytics_lags)}
    rpc = stats["scoring_elapsed_ms"]
    decision_visible = stats["decision_visible_ms"]
    analytics_visible = stats["analytics_visible_ms"]
    local_profile = (rpc is not None and decision_visible is not None and analytics_visible is not None
                     and len(rpc_lags) >= counts["SCORED"]
                     and min(rpc_lags + decision_lags + analytics_lags) >= 0
                     and rpc["p95"] <= 200 and decision_visible["p95"] <= 5000 and decision_visible["p99"] <= 10000
                     and analytics_visible["p95"] <= 8000 and analytics_visible["p99"] <= 15000)
    report = {
        "config":config, "unique_ids":len(producer), "acknowledged":len(producer),
        "flink_elapsed_ms":quantiles(flink_lags),
        "schedule_delay_ms":quantiles([p["schedule_delay_us"]/1000 for p in producer.values() if "schedule_delay_us" in p]),
        **metadata, "offered_rate_target": args.rate, "offered_rate_observed": load["observed"],
        "measured_seconds": seconds, "measured_decision_status": dict(counts), "measured_defer_reasons": dict(reasons),
        "scored_coverage": coverage, "committed_kafka_decisions": len(decisions), "canonical_clickhouse_decisions": len(analytics),
        **stats, "meets_latency_thresholds_on_this_run": local_profile,
        "meets_score_coverage_on_this_run": coverage >= .999,
        "load": load, "profile": "s3-b2-clickhouse",
        "config_hash": content_hash(config),
        "configuration_verified": reproducible,
        "accepted_run": reproducible and load["passed"] and local_profile and coverage >= .999,
        "acceptance_duration_reached": load["passed"],
        "analytics_observer_seconds": args.observer_interval,
        "producer_acks_sha256": file_hash(args.acks),
        "kafka_capture_sha256": file_hash(args.decisions),
        "analytics_capture_sha256": file_hash(args.analytics),
    }
    write_json(args.out, report)
    print(json.dumps(report))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    build = commands.add_parser("prepare")
    build.add_argument("--prepared", type=Path, default=Path("runs/prepared-p2-001"))
    build.add_argument("--run-id", required=True)
    build.add_argument("--rows", type=int, required=True)
    build.add_argument("--warmup", type=int, required=True)
    build.add_argument("--out", type=Path, required=True)
    build.set_defaults(handler=prepare)
    observer = commands.add_parser("observe-analytics")
    observer.add_argument("--url", required=True)
    observer.add_argument("--run-id", required=True)
    observer.add_argument("--rows", type=int, required=True)
    observer.add_argument("--seconds", type=int, required=True)
    observer.add_argument("--interval", type=float, default=.25)
    observer.add_argument("--out", type=Path, required=True)
    observer.set_defaults(handler=observe_analytics)
    summary = commands.add_parser("summarize")
    summary.add_argument("--cohort", type=Path, required=True)
    summary.add_argument("--acks", type=Path, required=True)
    summary.add_argument("--decisions", type=Path, required=True)
    summary.add_argument("--analytics", type=Path, required=True)
    summary.add_argument("--out", type=Path, required=True)
    summary.add_argument("--rate", type=int, required=True)
    summary.add_argument("--observer-interval", type=float, default=.25)
    summary.set_defaults(handler=summarize)
    compare = commands.add_parser("repeats")
    compare.add_argument("reports", nargs="+", type=Path)
    def compare_reports(args):
        results = [json.loads(p.read_text()) for p in args.reports]
        passed = repeats(results)
        print(json.dumps({"normal_accepted": passed, "runs": [row["run_id"] for row in results]}))
        if not passed:
            raise SystemExit(1)
    compare.set_defaults(handler=compare_reports)
    args = parser.parse_args()
    args.handler(args)


if __name__ == "__main__":
    main()
