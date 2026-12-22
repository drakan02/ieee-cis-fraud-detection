"""Select the versioned scoring bundle used by the live replay stack."""

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SELECTION = ROOT / "configs/live-model.json"
BASE_MODEL = {"bundle": "bundles/p2-001/baseline", "lock": "configs/s1-b2.json"}


def scoring_model(*, baseline=False):
    config = BASE_MODEL if baseline or not SELECTION.is_file() else json.loads(SELECTION.read_text())
    bundle = (ROOT / config["bundle"]).resolve()
    lock = (ROOT / config["lock"]).resolve()
    if not bundle.is_relative_to(ROOT / "bundles") or not lock.is_relative_to(ROOT / "configs"):
        raise ValueError("Bundle hoặc tệp khóa mô hình nằm ngoài thư mục của dự án.")
    contract = json.loads((bundle / "bundle.json").read_text())
    model_lock = json.loads(lock.read_text())
    canonical = json.dumps({k:v for k,v in contract.items() if k != "manifest_hash"},
                           sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    if (hashlib.sha256(canonical.encode()).hexdigest() != contract["manifest_hash"]
            or contract["manifest_hash"] != model_lock["bundle_manifest_hash"]
            or (model_lock.get("scorer") == "capacity_history"
                and contract.get("model_version") != model_lock["model_version"])):
        raise ValueError("Tệp khóa không khớp với bundle đang phục vụ.")
    spec = bundle / "features-snapshot.json"
    if hashlib.sha256(spec.read_bytes()).hexdigest() != model_lock["feature_spec_file_sha256"]:
        raise ValueError("Đặc tả đặc trưng không khớp tệp khóa.")
    history = json.loads((ROOT / "configs/s2-b2.json").read_text())["history_spec_hash"]
    if json.loads(spec.read_text()).get("history_spec_hash", history) != history:
        raise ValueError("History A không khớp cấu hình stream.")
    protocol = contract.get("protocol", {"protocol":"unknown"})
    if contract["manifest_hash"] == "ad1678cbfd8fe014aa6f742360854b71c8f3b5b82f883ab7789ebb01535e510f":
        # This historical release used all labeled training rows, including the former P2 holdout.
        protocol = {"protocol":"full_train_demo", "roles":{
            "fit":{"first":0,"last":113*86400-1}, "early_stop":{"first":120*86400,"last":130*86400-1},
            "selection_policy":{"first":130*86400,"last":144*86400-1},
            "retrospective":{"first":151*86400,"last":183*86400-1}}}
    if not isinstance(protocol,dict):
        raise ValueError("Unknown training protocol")
    return {**model_lock, "protocol": protocol, "history_spec_hash": history, "spec": spec, "bundle": bundle, "lock": lock,
            "version": model_lock["model_version"],
            "manifest_hash": model_lock["bundle_manifest_hash"], "threshold": contract["policy"]["threshold"]}
