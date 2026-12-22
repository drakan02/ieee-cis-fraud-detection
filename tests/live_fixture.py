import hashlib
import json

POLICY = dict(version="fixture", manifest_hash="a"*64, threshold=.5, model_version="fixture",
              bundle_manifest_hash="a"*64, history_spec_hash="b"*64, feature_spec_hash="c"*64,
              feature_order_hash="d"*64, policy_version="p3.shadow.v1", score_semantics="ranking_score")


def fields(offset, dt=42):
    return dict(run_id="live-test", dataset_id="ieee-cis-2019", event_id=f"ieee-cis-2019:train:{offset+1}",
                transaction_id=offset + 1, transaction_dt=dt, event_time_ms=1514764800000 + 1000 * dt)


def transaction(offset, dt=42):
    return dict(**fields(offset, dt), schema_version="p3.transaction.v1", source_split="train", attributes={"TransactionAmt": 12.5})


def decision(offset, score=.6, dt=42, policy=POLICY):
    keys = ["ieee-cis-2019", "live-test", fields(offset)["event_id"], policy["model_version"], policy["policy_version"]]
    decision_id = hashlib.sha256(json.dumps(keys, separators=(",", ":")).encode()).hexdigest()
    return {**fields(offset, dt), "revision":0, "action":"SHADOW", "decision_id":decision_id,
            "source_split":"train", "schema_version":"p3.decision.v1", "decision_status":"SCORED",
            "score":score, "feature_vector_sha256":"f"*64, "reason_codes":[], "received_at_ms":1018,
            "decided_at_ms":1030, "source":{"topic":"p3.live-test.transactions","partition":0,"offset":offset},
            **{k:policy[k] for k in ("model_version", "bundle_manifest_hash", "feature_spec_hash",
                                      "feature_order_hash", "policy_version", "score_semantics")}}


def diagnostic(offset, raw=None):
    raw = json.dumps(transaction(offset)).encode() if raw is None else raw
    return {"event_id":f"ieee-cis-2019:train:{offset+1}", "schema_version":"p3.diagnostic.v1", "run_id":"live-test",
            "source":{"topic":"p3.live-test.transactions","partition":0,"offset":offset},
            "decided_at_ms":1030, "reason_code":"DUPLICATE", "payload_sha256":hashlib.sha256(raw).hexdigest()}
