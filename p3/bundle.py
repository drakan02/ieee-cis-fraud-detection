"""Persist tree models and their fit-only vocabularies with a reload check."""
import json
from pathlib import Path
from time import perf_counter

from catboost import CatBoostClassifier
from lightgbm import Booster
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from xgboost import XGBClassifier

from p3.ablation import _checked_json
from p3.dataset import content_hash, file_hash, write_json
from p3.derived import derived_frame, profile_spec
from p3.estimators import FitEncoder
from p3.features import build_profile
from p3.selection import apply_meta

SUFFIX = {"xgboost": ".ubj", "lightgbm": ".txt", "catboost": ".cbm"}


def feature_frames(table, profiles):
    snapshot = build_profile(table, profile_spec("snapshot"))
    frames = {"snapshot": snapshot}
    if "snapshot-derived" in profiles:
        frames["snapshot-derived"] = derived_frame(table, snapshot)
    return frames


def write_component(folder, index, component, model, encoder):
    family = component["family"]
    filename = f"tree-{index}{SUFFIX[family]}"
    if family == "lightgbm":
        model.booster_.save_model(str(folder / filename))
    else:
        model.save_model(str(folder / filename))
    return {
        **component, "filename": filename, "categories": encoder.categories,
        "vocabulary": {name: dtype.categories.tolist()
                       for name, dtype in getattr(encoder, "vocabulary", {}).items()},
        "feature_spec_hash": profile_spec(component["recipe"]["profile"])["spec_hash"],
    }


class Bundle:
    def __init__(self, folder, *, verify=True):
        self.folder = Path(folder)
        self.contract = (_checked_json(self.folder / "bundle.json", "manifest_hash")
                         if verify else json.loads((self.folder / "bundle.json").read_text()))
        spec = self.contract
        if spec["schema_version"] != "p3.tree-bundle.v1":
            raise ValueError("unknown tree bundle version")
        if verify:
            for filename, checksum in spec["artifacts"].items():
                if Path(filename).name != filename or file_hash(self.folder / filename) != checksum:
                    raise ValueError(f"bundle artifact differs: {filename}")
            for name, digest in spec["inference_code_sha256"].items():
                if file_hash(Path(__file__).with_name(name)) != digest:
                    raise ValueError(f"bundle inference implementation differs: {name}")
        self.threads = spec["threads"]
        self.models = []
        for data in spec["components"]:
            family = data["family"]
            profile = data["recipe"]["profile"]
            if data["feature_spec_hash"] != profile_spec(profile)["spec_hash"]:
                raise ValueError("component feature contract differs")
            filename = str(self.folder / data["filename"])
            encoder = FitEncoder(family, data["categories"], {})
            if family == "xgboost":
                model = XGBClassifier(n_jobs=self.threads)
                model.load_model(filename)
                model.set_params(n_jobs=self.threads)
            elif family == "lightgbm":
                model = Booster(model_file=filename)
            elif family == "catboost":
                model = CatBoostClassifier(thread_count=self.threads)
                model.load_model(filename)
            else:
                raise ValueError(f"unknown model in bundle: {family}")
            encoder.vocabulary = {
                name: pd.CategoricalDtype(pd.Index(pd.array(values, dtype="string")))
                for name, values in data["vocabulary"].items()
            }
            self.models.append((family, profile, model, encoder))

    def rank_frames(self, frames):
        scores = []
        for family, profile, model, encoder in self.models:
            matrix = encoder.transform(frames[profile])
            if family == "lightgbm":
                values = model.predict(matrix, num_threads=self.threads)
            elif family == "catboost":
                values = model.predict_proba(matrix, thread_count=self.threads)[:, 1]
            else:
                values = model.predict_proba(matrix)[:, 1]
            scores.append(np.asarray(values, dtype=np.float64))
        result = apply_meta(self.contract["meta"], np.column_stack(scores))
        if not np.isfinite(result).all() or (result < 0).any() or (result > 1).any():
            raise ValueError("bundle emitted an invalid ranking score")
        return result

    def rank(self, table):
        return self.rank_frames(feature_frames(table, {profile for _, profile, _, _ in self.models}))


def add_golden(folder, table, expected):
    pq.write_table(table.append_column("expected_score", pa.array(expected)),
                   folder / "golden.parquet", compression="zstd")


def verify_bundle(folder):
    started = perf_counter()
    bundle = Bundle(folder)
    load_seconds = perf_counter() - started
    fixture = pq.read_table(folder / "golden.parquet")
    values = fixture.drop_columns(["expected_score"])
    expected = fixture["expected_score"].to_numpy()
    actual = bundle.rank(values)
    np.testing.assert_allclose(actual, expected, rtol=0, atol=1e-7)
    latency = {}
    for batch in (1, min(16, len(values))):
        table = values.slice(0, batch)
        times = []
        for _ in range(20):
            began = perf_counter()
            bundle.rank(table)
            times.append((perf_counter() - began) * 1000)
        latency[str(batch)] = {"median_ms": float(np.median(times)), "p95_ms": float(np.quantile(times, .95)),
                               "max_ms": max(times), "samples": len(times)}
    return {
        "manifest_hash": bundle.contract["manifest_hash"], "golden_rows": len(values),
        "max_abs_delta": float(np.max(np.abs(actual - expected))), "cold_load_seconds": load_seconds,
        "local_rank_latency": latency,
        "bytes": sum((folder / name).stat().st_size for name in bundle.contract["artifacts"]),
    }


def finalize_manifest(folder, payload):
    artifacts = {path.name: file_hash(path) for path in sorted(folder.iterdir()) if path.name != "bundle.json"}
    result = {**payload, "artifacts": artifacts}
    result["manifest_hash"] = content_hash(result)
    path = folder / "bundle.json"
    if path.exists():
        path.unlink()
    write_json(path, result)
    return result
