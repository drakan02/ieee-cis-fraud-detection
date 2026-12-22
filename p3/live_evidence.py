"""Validate Flink records before projecting them. SQLite coordinates belong to one run."""
import hashlib
import json
import math
import re

from p3.csv_replay import DATASET, REPLAY_EPOCH_MS, MAX_DT

REVIEW_SCHEMA = """
CREATE TABLE IF NOT EXISTS reviewed_days (day INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS daily_reviews (
    day INTEGER, proxy TEXT, event_id TEXT, review_id TEXT, rank INTEGER, available INTEGER,
    released INTEGER DEFAULT 0, PRIMARY KEY(day,proxy)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS review_due ON daily_reviews(available) WHERE released=0;
"""
SCHEMA = REVIEW_SCHEMA + """
CREATE TABLE IF NOT EXISTS processing (
    offset INTEGER PRIMARY KEY, intake INTEGER, rpc INTEGER, status TEXT, attempts INTEGER
);
CREATE TABLE IF NOT EXISTS evidence (
    offset INTEGER NOT NULL, kind TEXT NOT NULL, fingerprint TEXT NOT NULL, topic TEXT NOT NULL,
    output_offset INTEGER NOT NULL, pending TEXT, threshold REAL, observed INTEGER,
    PRIMARY KEY (offset,kind)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS evidence_pending ON evidence(kind,offset) WHERE pending IS NOT NULL;
CREATE TABLE IF NOT EXISTS quarantine (
    topic TEXT, partition INTEGER, offset INTEGER, hash TEXT, reason TEXT, source_offset INTEGER,
    PRIMARY KEY (topic,partition,offset,hash)
) WITHOUT ROWID;
"""
HASH = re.compile("[0-9a-f]{64}")
HISTORY_KEYS = {f"history_{width}s_{key}" for width in (3600, 86400, 604800)
                for key in ("count", "amount_sum", "amount_mean", "amount_std", "gap_seconds", "amount_missing_count")}
TRANSIENT = {"attempts", "received_at_ms", "decided_at_ms", "scoring_started_at_ms",
             "intake_at_ms", "rpc_started_at_ms", "scoring_finished_at_ms", "rpc_ms", "timing_version"}


def digest(payload):
    return hashlib.sha256(payload or b"").hexdigest()


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def integer(value):
    return type(value) is int and 0 <= value < 2**63 - 1


def load_record(raw):
    def reject(_):
        raise ValueError("NON_FINITE")
    def unique(pairs):
        mapping = dict(pairs)
        require(len(mapping) == len(pairs), "DUPLICATE_KEY")
        return mapping

    def finite(value):
        result = float(value)
        require(math.isfinite(result), "NON_FINITE")
        return result

    body = json.loads(raw.decode("utf-8"), parse_constant=reject, parse_float=finite, object_pairs_hook=unique)
    if b"\\u" in raw:
        json.dumps(body, ensure_ascii=False).encode("utf-8")
    require(isinstance(body, dict), "EXPECTED_OBJECT")
    return body


def output_contract(topic, body, run, policy):
    source = body.get("source")
    require(isinstance(source, dict) and source.get("topic") == f"p3.{run}.transactions"
            and integer(source.get("partition")) and source["partition"] == 0
            and integer(source.get("offset")), "SOURCE_COORDINATES")
    schema = body.get("schema_version")
    require(isinstance(body.get("event_id"), (str, type(None)))
            and isinstance(body.get("model_version"), (str, type(None))), "OUTPUT_TYPES")
    if schema == "p3.diagnostic.v1":
        require(body.get("score") is None and "decision_status" not in body, "DIAGNOSTIC_CONTRACT")
        require(topic == "dlq" and isinstance(body.get("reason_code"), str) and body["reason_code"]
                and integer(body.get("decided_at_ms")) and isinstance(body.get("payload_sha256"), str)
                and HASH.fullmatch(body["payload_sha256"]), "DIAGNOSTIC_CONTRACT")
        require(body.get("run_id") == run or body["reason_code"] in {"RUN_MISMATCH", "INVALID_TRANSACTION_IDENTITY"},
                "RUN_MISMATCH")
    else:
        require(body.get("dataset_id") == DATASET and body.get("run_id") == run, "RUN_MISMATCH")
        require(isinstance(body.get("event_id"), str) and body["event_id"], "EVENT_ID")
        require(integer(body.get("transaction_id")) and integer(body.get("transaction_dt")), "IDENTITY")
        require(body["transaction_id"] > 0 and body["event_id"] in (
            f"{DATASET}:train:{body['transaction_id']}", f"{DATASET}:test:{body['transaction_id']}"), "EVENT_ID")
        if topic == "history":
            require(schema == "p3.history-witness.v1" and body.get("state_version") == "p3.history-a.state.v1"
                    and body.get("feature_spec_hash") == policy["history_spec_hash"]
                    and isinstance(body.get("entity_proxy"), (str, type(None)))
                    and isinstance(body.get("features"), dict) and isinstance(body.get("missing_mask"), dict)
                    and body["features"].keys() == body["missing_mask"].keys() == HISTORY_KEYS, "HISTORY_CONTRACT")
            require(body.get("entity_proxy") is None or HASH.fullmatch(body["entity_proxy"]), "PROXY_CONTRACT")
            for key, value in body["features"].items():
                require(body["missing_mask"][key] is (value is None) and
                        (value is None or type(value) in (int, float) and 0 <= value <= 3.4028234663852886e38),
                        "HISTORY_VALUE")
        else:
            require("reason_code" not in body, "DECISION_CONTRACT")
            scored = topic == "decisions"
            require(schema == "p3.decision.v1" and body.get("decision_status") == ("SCORED" if scored else "DEFER")
                    and integer(body.get("received_at_ms")) and integer(body.get("decided_at_ms"))
                    and isinstance(body.get("reason_codes"), list)
                    and all(isinstance(r, str) for r in body["reason_codes"]), "DECISION_CONTRACT")
            for key in ("model_version", "bundle_manifest_hash", "feature_spec_hash", "feature_order_hash",
                        "policy_version", "score_semantics"):
                require(body.get(key) == policy[key], "WRONG_" + key.upper())
            decision = [DATASET, run, body["event_id"], policy["model_version"], policy["policy_version"]]
            require(body.get("decision_id") == digest(json.dumps(decision, separators=(",", ":")).encode())
                    and integer(body.get("revision")) and body["revision"] == 0
                    and body.get("action") == ("SHADOW" if scored else "DEFER")
                    and body.get("fraud_probability") is None
                    and body.get("source_split") == body["event_id"].split(":")[1], "DECISION_IDENTITY")
            score = body.get("score")
            sha = body.get("feature_vector_sha256")
            if scored:
                require(type(score) in (int, float) and 0 <= score <= 1 and isinstance(sha, str)
                        and HASH.fullmatch(sha) and sha != "0" * 64, "INVALID_SCORE")
            else:
                require(score is None and sha is None, "INVALID_DEFER")
    stable = {k: v for k, v in body.items() if k not in TRANSIENT}
    fingerprint = digest(json.dumps(stable, sort_keys=True, allow_nan=False, separators=(",", ":")).encode())
    return source["offset"], "history" if topic == "history" else "terminal", fingerprint


def match_source(db, offset, body):
    row = db.execute("""
        SELECT e.event_id,e.transaction_id,e.transaction_dt,e.event_time_ms,x.fingerprint
        FROM events e JOIN evidence x USING(offset) WHERE e.offset=? AND x.kind='source'
    """, (offset,)).fetchone()
    if row is None:
        return False
    if body["schema_version"] == "p3.diagnostic.v1":
        require(body["payload_sha256"] == row["fingerprint"], "PAYLOAD_MISMATCH")
        if body["reason_code"] not in {"RUN_MISMATCH", "INVALID_TRANSACTION_IDENTITY"}:
            require(body.get("event_id") == row["event_id"], "EVENT_MISMATCH")
    else:
        require(all(row[k] == body.get(k) for k in ("event_id", "transaction_id", "transaction_dt")),
                "EVENT_MISMATCH")
        if body.get("decision_status") == "SCORED":
            require(row["event_time_ms"] == body.get("event_time_ms") == REPLAY_EPOCH_MS + 1000 * row["transaction_dt"],
                    "TIME_MISMATCH")
    return True


def clock_time(event, run):
    dt = event.get("transaction_dt")
    amount = (event.get("attributes") or {}).get("TransactionAmt") if isinstance(event.get("attributes"), dict) else None
    if (event.get("schema_version") == "p3.transaction.v1" and event.get("run_id") == run
            and event.get("dataset_id") == DATASET and event.get("source_split") in ("train", "test")
            and event.get("event_id") == f"{DATASET}:{event['source_split']}:{event.get('transaction_id')}"
            and integer(dt) and dt <= MAX_DT and integer(event.get("transaction_id")) and event["transaction_id"]
            and integer(event.get("event_time_ms")) and event["event_time_ms"] == REPLAY_EPOCH_MS + 1000 * dt
            and type(amount) in (int, float) and 0 <= amount <= 3.4028234663852886e38 and math.isfinite(amount)):
        return dt


def quarantine(db, topic, partition, offset, fingerprint, reason, source=None):
    return db.execute("INSERT OR IGNORE INTO quarantine VALUES(?,?,?,?,?,?)",
                      (topic, partition, offset, fingerprint, reason, source)).rowcount
