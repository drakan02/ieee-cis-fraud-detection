"""Read-only local results register. Never opens label files or uploads predictions."""
from pathlib import Path
from importlib.metadata import version
import argparse
import platform
from shutil import copyfile
import json
from p3.dataset import content_hash, file_hash
from p3.live_model import scoring_model


def verified(path):
    data = json.loads(path.read_text())
    if content_hash({k:v for k,v in data.items() if k != "manifest_hash"}) != data["manifest_hash"]:
        raise ValueError(f"Inconsistent manifest {path}")
    return data


def historical_windows(path):
    """Audit membership using only the original event clock, with no label column."""
    import pyarrow.csv as csv
    from p3.live_review import DAY, OFFICIAL
    if file_hash(path) != OFFICIAL["train"][0]:
        raise ValueError("Unexpected training CSV")
    times = csv.read_csv(path, convert_options=csv.ConvertOptions(
        include_columns=["TransactionDT"])).column(0).to_numpy()
    excluded = times >= 12192900
    stop = (times >= 120*DAY) & (times < 130*DAY)
    return {"source_rows":len(times), "p2":int((~excluded).sum()), "excluded":int(excluded.sum()),
            "fit_overlap":int(((times < 113*DAY) & ~excluded).sum()),
            "early_stop":int(stop.sum()), "early_stop_immature":int((stop & (times+7*DAY > 130*DAY)).sum()),
            "selection_excluded":int((excluded & (times >= 130*DAY) & (times < 144*DAY)).sum()),
            "retrospective_excluded":int((excluded & (times >= 151*DAY)).sum())}


def reference_sources(root, lock, target=None):
    """Verify historical files individually, without importing the old evaluator or opening labels."""
    sources = {}
    for key, expected in lock["code_sha256"].items():
        if Path(key).name != key:
            raise ValueError("Unsafe source path in historical lock")
        source = root/"p3"/key
        if key == "finalize.py":
            source = root/"article/checksums/finalize.p2-001.py.txt"
        if file_hash(source) != expected:
            raise ValueError(f"Missing exact P2 source for {key}")
        sources[key] = source
    bundle = verified(root/"bundles/p2-001/baseline/bundle.json")
    if bundle["manifest_hash"] != lock["bundle_hashes"]["baseline"]:
        raise ValueError("Historical B2 bundle mismatch")
    runtime = bundle["runtime"]
    active = {"python": platform.python_version(), "packages":{k:version(k) for k in runtime["packages"]}}
    record = {"verified_source_count":len(sources), "runtime_matches":active == runtime,
              "source_sha256":lock["code_sha256"], "runtime":runtime, "observed_runtime":active,
              "lock":lock["manifest_hash"], "dataset":lock["prepared_manifest_hash"], "split":lock["split_manifest_hash"],
              "selection":lock["selection_hash"], "bundles":lock["bundle_hashes"]}
    if target:
        target.mkdir(parents=True,exist_ok=False)
        (target/"p3").mkdir()
        for name,source in sources.items():
            copyfile(source,target/"p3"/name)
        (target/"reference.json").write_text(json.dumps(record,indent=2)+"\n")
    return record


def registry(root=Path("."), target=None):
    runs = root/"runs"
    lock = verified(root/"bundles/p2-001/report-lock.json")
    report = verified(runs/"model-report-p2-001/model_report.json")
    if report["report_lock_hash"] != lock["manifest_hash"]:
        raise ValueError("P2 report does not belong to lock")
    differences = {key:{"expected":value,"observed":file_hash(root/"p3"/key)}
                   for key,value in lock["code_sha256"].items() if file_hash(root/"p3"/key) != value}
    entries = [{"protocol":"P2","scope":report["scope"],"artifact":report["champion_bundle_sha256"],
                "lock":report["report_lock_hash"],"report":report["manifest_hash"],
                "guardrails":report["failed_guardrails"], "G-ADV":report["g_adv"],"G-TOP1":report["g_top1"],
                "runtime_differences":differences, "historical_reference":reference_sources(root,lock,target)},
               {"protocol":"P1","scope":"paper reproduction","G-PAPER":report["g_paper"]}]
    for path in sorted(runs.glob("*/submission-*-kaggle.json")):
        data = json.loads(path.read_text())
        csv = path.parent/data["filename"]
        record = data["latest"]
        if (csv.parent != path.parent or file_hash(csv) != data["submission_sha256"]
                or record["fileName"] != csv.name or record["totalBytes"] != csv.stat().st_size
                or record["status"] != "complete" or data["competition"] != "ieee-fraud-detection"):
            raise ValueError(f"Unverified submission receipt {path}")
        entries.append({"protocol":"P0","source":str(path),"csv_sha256":data["submission_sha256"],
                        "artifact":data.get("bundle_hash") or data["model_manifest_hash"],
                        "date":record["date"],"private_roc_auc":record["privateScore"],
                        "scope":"snapshot" if "bundle_hash" in data else "competition_batch_future_features_allowed",
                        "reference":data["private_roc_auc_reference"]})
    raw = root/"data/raw/ieee_cis/train_transaction.csv"
    if raw.exists():
        entries.append({"protocol":"full_train_demo","legacy_windows":historical_windows(raw)})
    model = scoring_model()
    entries.append({"protocol":"P3","scope":"technical replay","artifact":model["manifest_hash"],
                    "training_protocol":model["protocol"]["protocol"],
                    "receipts":[row["source"] for row in entries if row["protocol"]=="P0"
                                and row["artifact"] == model["manifest_hash"]]})
    return entries


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export-reference",type=Path)
    args = parser.parse_args()
    print(json.dumps(registry(target=args.export_reference),ensure_ascii=False,indent=2))
