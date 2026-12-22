"""Package the locked recall estimator and verify its online representation."""
from pathlib import Path
import json
import shutil

import numpy as np
import pyarrow.parquet as pq
import xgboost as xgb

from p3.bundle import Bundle, add_golden, finalize_manifest, verify_bundle
from p3.dataset import file_hash
from p3.features import build_profile, feature_spec
from p3.serving import SnapshotScorer
from features_cache import ROOT

STAGE = ROOT / "release"
(STAGE / "configs").mkdir(parents=True, exist_ok=True)
MODEL_VERSION = "recall-xgb-blend-v1"
BASE = Path("bundles/p2-001/baseline")
report = json.loads((ROOT / "recall-report.json").read_text())
assert report["holdout_metrics"]["chosen"]["recall"] > .5
baseline = Bundle(BASE)
original_component = baseline.contract["components"][0]

folder = STAGE / "bundles/live-recall-v1"
folder.mkdir(parents=True)
shutil.copy(BASE / "features-snapshot.json", folder)
source = pq.read_table(BASE / "golden.parquet").drop_columns(["expected_score"])
encoder = baseline.models[0][3]
frame = encoder.transform(build_profile(source, feature_spec("snapshot")))
numeric = np.empty((len(frame), len(frame.columns)), dtype=np.float32)
for i, name in enumerate(frame.columns):
    if name in encoder.vocabulary:
        a = frame[name].cat.codes.to_numpy(dtype=np.float32, copy=True)
        a[a < 0] = np.nan
        numeric[:, i] = a
    else:
        numeric[:, i] = frame[name].to_numpy()
expected = np.zeros(len(source), dtype=np.float64)
components = []
for i, (name, weight) in enumerate(report["weights"].items()):
    output = f"tree-{i}.ubj"
    model_path = BASE / original_component["filename"] if name == "b2" else ROOT / f"{name}.ubj"
    shutil.copy(model_path, folder / output)
    booster = xgb.Booster({"nthread": 2}, model_file=model_path)
    expected += booster.inplace_predict(numeric, validate_features=False).astype(np.float64) * weight
    components.append({
        "family": "xgboost", "categories": original_component["categories"], "vocabulary": original_component["vocabulary"],
        "feature_spec_hash": original_component["feature_spec_hash"], "filename": output,
        "recipe": {"name": name, "profile": "snapshot",
                   "params": report["training_recipes"].get(name, {}).get("params", {})},
        "rounds": booster.num_boosted_rounds(),
    })
add_golden(folder, source, expected)
manifest = finalize_manifest(folder, {
    "schema_version": "p3.tree-bundle.v1", "role": "live-recall",
    "threads": 2, "components": components, "meta": {"kind": "weights", "weights": list(report["weights"].values())},
    "ranking_score": baseline.contract["ranking_score"],
    "runtime": baseline.contract["runtime"],
    "inference_code_sha256": baseline.contract["inference_code_sha256"],
    "calibration": {"kind": "score_only"}, "evaluation": report["scope"],
    "evaluation_report_sha256": file_hash(ROOT / "recall-report.json"),
    "policy": {"threshold": report["threshold"], "operator": "ranking_score_greater_or_equal",
               "target_recall": report["policy_recall_target"], "selection": report["selection_rule"]},
})
old_lock = json.loads(Path("configs/s1-b2.json").read_text())
lock = STAGE / "configs/s1-recall.json"
lock.write_text(json.dumps({**old_lock, "model_version": MODEL_VERSION,
                            "bundle_manifest_hash": manifest["manifest_hash"]}, indent=2) + "\n")
active = STAGE / "configs/live-model.json"
active.write_text(json.dumps({"bundle": "bundles/live-recall-v1", "lock": "configs/s1-recall.json"}, indent=2) + "\n")
quality = verify_bundle(folder)
scorer = SnapshotScorer(folder, lock)
print(json.dumps({"version": scorer.versions, "verification": quality}, indent=2), flush=True)
