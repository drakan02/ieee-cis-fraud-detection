"""Serve a locked scoring bundle over the internal S1 HTTP contract."""

import argparse
from concurrent.futures import Future
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from queue import Empty, Full, Queue
from struct import pack
from threading import BoundedSemaphore, Thread
from time import monotonic

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from p3.bundle import Bundle
from p3.dataset import content_hash, file_hash
from p3.features import build_profile, feature_spec

MAX_BODY_BYTES = 65536
FEATURE_FIELDS = {
    "schema_version", "dataset_id", "run_id", "event_id", "model_version", "bundle_manifest_hash",
    "feature_spec_hash", "feature_order_hash", "state_version", "history_policy", "warmup_status",
    "entity_proxy", "values", "missing_mask",
}
SNAPSHOT_STATE = {"state_version": None, "history_policy": "NONE", "warmup_status": "NOT_APPLICABLE",
                  "entity_proxy": None}


class InvalidFeature(ValueError):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


class WireScorer:
    def set_metadata(self):
        self.versions = {name: self.lock[name] for name in (
            "model_version", "bundle_manifest_hash", "feature_spec_hash", "feature_order_hash")}
        self.metadata = {"schema_version": "p3.model-metadata.v1", **self.versions,
                         "score_semantics": "ranking_score", "feature_count": len(self.items),
                         "policy_version": self.lock["policy_version"]}

    def decode(self, payload):
        if (not isinstance(payload, dict) or set(payload) != FEATURE_FIELDS
                or payload["schema_version"] != "p3.feature.v1"
                or payload["dataset_id"] != "ieee-cis-2019"
                or any(not isinstance(payload[key], str) or not payload[key]
                       for key in ("run_id", "event_id"))
                or not self.valid_state(payload)):
            raise InvalidFeature("FEATURE_CONTRACT")
        if any(payload[key] != value for key, value in self.versions.items()):
            raise InvalidFeature("FEATURE_VERSION_MISMATCH")
        values, mask = payload["values"], payload["missing_mask"]
        if (not isinstance(values, list) or not isinstance(mask, list)
                or len(values) != len(self.items) or len(mask) != len(self.items)):
            raise InvalidFeature("FEATURE_VECTOR_LENGTH")
        fingerprint = sha256()
        for item, value, missing in zip(self.items, values, mask, strict=True):
            if type(missing) is not bool or missing != (value is None):
                raise InvalidFeature("FEATURE_MISSING_MASK")
            if value is None and item["missing_policy"] == "non_null":
                raise InvalidFeature("FEATURE_REQUIRED_VALUE")
            if item["dtype"] == "categorical_utf8":
                if value is not None and not isinstance(value, str):
                    raise InvalidFeature("FEATURE_DTYPE")
            elif value is not None and (type(value) not in (int, float)
                                        or not -FLOAT32_MAX <= value <= FLOAT32_MAX):
                raise InvalidFeature("FEATURE_DTYPE")
            try:
                update_vector_hash(fingerprint, item["dtype"], value)
            except UnicodeError as exc:
                raise InvalidFeature("FEATURE_DTYPE") from exc
        return payload["event_id"], values, fingerprint.hexdigest()

    def valid_state(self, payload):
        return all(payload[key] == value for key, value in SNAPSHOT_STATE.items())

    def rank_decoded(self, decoded):
        # XGBoost's frozen trees use the encoder's fitted category codes.
        # Unknown categories and source nulls are both missing at inference.
        rows = [list(values) for _, values, _ in decoded]
        for row in rows:
            for index, vocabulary in self.category_codes.items():
                row[index] = vocabulary.get(row[index], np.nan)
        matrix = np.asarray(rows, dtype=np.float32)
        scores = self.predict_matrix(matrix)
        if not np.isfinite(scores).all() or (scores < 0).any() or (scores > 1).any():
            raise ValueError("invalid score")
        return [
            {"schema_version": "p3.score.v1", "event_id": event, **self.versions,
             "score_semantics": "ranking_score", "score": float(score), "fraud_probability": None,
             "feature_vector_sha256": fingerprint}
            for (event, _, fingerprint), score in zip(decoded, scores, strict=True)
        ]

    def predict(self, payload):
        return self.rank_decoded([self.decode(payload)])[0]


class SnapshotScorer(WireScorer):
    def __init__(self, bundle_folder, lock_path):
        self.lock = json.loads(Path(lock_path).read_text())
        self.bundle = Bundle(bundle_folder)
        self.spec = feature_spec("snapshot")
        self.items = self.spec["features"]
        meta = self.bundle.contract["meta"]
        weights = np.asarray(meta["weights"], dtype=np.float64)
        if (not self.bundle.models or any(m[:2] != ("xgboost", "snapshot") for m in self.bundle.models)
                or self.bundle.contract["manifest_hash"] != self.lock["bundle_manifest_hash"]
                or self.bundle.contract["calibration"]["kind"] != "score_only"
                or meta["kind"] != "weights" or weights.shape != (len(self.bundle.models),)
                or not np.isfinite(weights).all() or (weights < 0).any() or not np.isclose(weights.sum(), 1.0)
                or self.spec["spec_hash"] != self.lock["feature_spec_hash"]
                or file_hash(Path(bundle_folder) / "features-snapshot.json") != self.lock["feature_spec_file_sha256"]
                or content_hash([item["name"] for item in self.items]) != self.lock["feature_order_hash"]
                or self.lock["score_semantics"] != "ranking_score"):
            raise ValueError("Scoring lock does not match the Snapshot bundle")
        _, _, _, encoder = self.bundle.models[0]
        names = [item["name"] for item in self.items]
        self.models = []
        for _, _, model, member_encoder in self.bundle.models:
            if list(model.feature_names_in_) != names or member_encoder.vocabulary != encoder.vocabulary:
                raise ValueError("Snapshot members must share feature order and category codes")
            self.models.append(model)
        self.weights = weights
        self.category_codes = {
            index: {value: code for code, value in enumerate(encoder.vocabulary[item["name"]].categories)}
            for index, item in enumerate(self.items) if item["dtype"] == "categorical_utf8"
        }
        self.set_metadata()
        golden = pq.read_table(Path(bundle_folder) / "golden.parquet")
        columns = build_profile(golden, self.spec)
        actual = [self.predict(self.request_for_frame(columns, i, event_id))["score"]
                  for i, event_id in enumerate(golden["event_id"].to_pylist())]
        np.testing.assert_allclose(actual, golden["expected_score"].to_numpy(), atol=1e-7, rtol=1e-6)
        decoded = [self.decode(self.request_for_frame(columns, i, event_id))
                   for i, event_id in enumerate(golden["event_id"].to_pylist())]
        np.testing.assert_allclose([row["score"] for row in self.rank_decoded(decoded)],
                                   golden["expected_score"].to_numpy(), atol=1e-7, rtol=1e-6)

    def request_for_frame(self, frame, index, event_id):
        """Build a Python reference request for the golden and replay checks."""
        row = frame.iloc[index]
        values = [None if pd.isna(value) else value.item() if isinstance(value, np.generic) else value
                  for value in row]
        return {"schema_version": "p3.feature.v1", "dataset_id": "ieee-cis-2019",
                "run_id": "golden", "event_id": event_id, **self.versions, **SNAPSHOT_STATE,
                "values": values, "missing_mask": [value is None for value in values]}

    def predict_matrix(self, matrix):
        member_scores = [model.predict_proba(matrix, validate_features=False)[:, 1] for model in self.models]
        return np.clip(np.column_stack(member_scores) @ self.weights, 0, 1)


class CapacityHistoryScorer(WireScorer):
    def __init__(self, bundle_folder, lock_path):
        from p3.capacity import CapacityEnsemble, capacity_feature_spec

        folder = Path(bundle_folder)
        self.lock = json.loads(Path(lock_path).read_text())
        contract = json.loads((folder / "bundle.json").read_text())
        spec_path = folder / "features-snapshot.json"
        spec = capacity_feature_spec()
        self.items = spec["features"]
        names = [item["name"] for item in self.items]
        digest = self.lock["bundle_manifest_hash"]
        if (contract.pop("manifest_hash") != digest or content_hash(contract) != digest
                or contract["schema_version"] != "p3.capacity-bundle.v1"
                or contract["model_version"] != self.lock["model_version"]
                or self.lock["score_semantics"] != "ranking_score"
                or spec["spec_hash"] != self.lock["feature_spec_hash"]
                or file_hash(spec_path) != self.lock["feature_spec_file_sha256"]
                or json.loads(spec_path.read_text()) != spec
                or content_hash(names) != self.lock["feature_order_hash"]):
            raise ValueError("Scoring lock does not match the causal-history bundle")
        self.state_version = spec["state_version"]
        self.category_codes = {
            index: {category: code for code, category in enumerate(contract["vocabulary"][item["name"]])}
            for index, item in enumerate(self.items) if item["dtype"] == "categorical_utf8"
        }
        self.ensemble = CapacityEnsemble(folder, contract["members"], names)
        self.set_metadata()
        golden_path = folder / "golden.json"
        if file_hash(golden_path) != contract["golden_sha256"]:
            raise ValueError("Golden fixture does not match the causal-history bundle")
        golden = json.loads(golden_path.read_text())
        requests = [self.decode({**item["request"], **self.versions}) for item in golden]
        scores = [item["score"] for item in self.rank_decoded(requests)]
        expected = [item["expected_score"] for item in golden]
        np.testing.assert_allclose(scores, expected, atol=1e-7, rtol=1e-6)
        self.verification = {"manifest_hash": digest, "golden_rows": len(scores),
                             "max_absolute_error": float(np.max(np.abs(np.array(scores) - expected)))}

    def valid_state(self, payload):
        if (payload["state_version"] != self.state_version
                or payload["history_policy"] != "STREAM_PRIOR_ONLY"):
            return False
        proxy = payload["entity_proxy"]
        status = payload["warmup_status"]
        if status == "MISSING_PROXY":
            return proxy is None
        return (status in ("AVAILABLE", "NO_PRIOR_EVENTS") and isinstance(proxy, str)
                and len(proxy) == 64 and all(char in "0123456789abcdef" for char in proxy))

    def predict_matrix(self, matrix):
        return self.ensemble.predict(matrix)


class BatchScoring:
    def __init__(self, scorer, size, wait_ms, pending):
        self.scorer = scorer
        self.size = size
        self.wait_seconds = wait_ms / 1000
        self.pending = Queue(maxsize=pending)
        self.worker = Thread(target=self.run, daemon=True, name="score-batch")
        self.worker.start()

    def predict(self, payload):
        decoded = self.scorer.decode(payload)
        result = Future()
        self.pending.put_nowait((decoded, result))
        try:
            return result.result(timeout=1.5)
        except TimeoutError:
            result.cancel()
            raise

    def close(self):
        self.pending.put(None)
        self.worker.join()

    def run(self):
        while (first := self.pending.get()) is not None:
            batch = [first]
            deadline = monotonic() + self.wait_seconds
            closed = False
            while len(batch) < self.size:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    break
                try:
                    item = self.pending.get(timeout=remaining)
                except Empty:
                    break
                if item is None:
                    closed = True
                    break
                batch.append(item)
            active = [(row, result) for row, result in batch if result.set_running_or_notify_cancel()]
            if active:
                try:
                    scores = self.scorer.rank_decoded([row for row, _ in active])
                    for (_, result), score in zip(active, scores, strict=True):
                        result.set_result(score)
                except Exception as exc:
                    for _, result in active:
                        if not result.done():
                            result.set_exception(exc)
            if closed:
                return


FLOAT32_MAX = float(np.finfo(np.float32).max)


def update_vector_hash(digest, dtype, value):
    # Canonical by spec order. A missing marker is followed by no data.
    if value is None:
        digest.update(b"\x00")
    elif dtype == "categorical_utf8":
        encoded = value.encode("utf-8")
        digest.update(b"\x01" + pack(">I", len(encoded)) + encoded)
    else:
        digest.update(b"\x01" + pack(">f", value))


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


class ScoreHandler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(3)

    def reply(self, status, payload):
        data = json.dumps(payload, allow_nan=False, separators=(",", ":")).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        scorer = self.server.scorer
        if self.path == "/health/live":
            self.reply(200, {"live": True})
        elif self.path == "/health/ready":
            self.reply(200, {"ready": True, **scorer.metadata})
        elif self.path == f"/v1/models/{scorer.lock['model_version']}/metadata":
            self.reply(200, scorer.metadata)
        else:
            self.reply(404, {"reason_code": "NOT_FOUND"})

    def do_POST(self):
        if self.path != "/v1/predict":
            self.reply(404, {"reason_code": "NOT_FOUND"})
            return
        if self.headers.get_content_type() != "application/json":
            self.reply(415, {"reason_code": "EXPECTED_JSON"})
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            size = 0
        if not 0 < size <= MAX_BODY_BYTES:
            self.reply(413, {"reason_code": "INVALID_BODY_SIZE"})
            return
        if not self.server.slots.acquire(blocking=False):
            self.reply(429, {"reason_code": "SCORER_BUSY"})
            return
        try:
            try:
                body = self.rfile.read(size)
                payload = json.loads(body, object_pairs_hook=unique_object)
            except (ValueError, TimeoutError, RecursionError):
                self.reply(400, {"reason_code": "INVALID_JSON"})
                return
            try:
                self.reply(200, self.server.predict(payload))
            except Full:
                self.reply(429, {"reason_code": "SCORER_BUSY"})
            except TimeoutError:
                self.reply(504, {"reason_code": "SCORER_TIMEOUT"})
            except InvalidFeature as exc:
                status = 409 if exc.code == "FEATURE_VERSION_MISMATCH" else 422
                self.reply(status, {"reason_code": exc.code})
            except Exception as exc:
                self.log_error("scoring failure (%s)", type(exc).__name__)
                self.reply(500, {"reason_code": "SCORER_ERROR"})
        finally:
            self.server.slots.release()


class ScoreServer(ThreadingHTTPServer):
    request_queue_size = 64

    def __init__(self, address, scorer, *, batch_size=1, batch_wait_ms=0, max_pending=2):
        self.scorer = scorer
        self.slots = BoundedSemaphore(max_pending)
        self.batching = None
        super().__init__(address, ScoreHandler)
        if batch_size > 1:
            self.batching = BatchScoring(scorer, batch_size, batch_wait_ms, max_pending)

    def predict(self, payload):
        backend = self.batching or self.scorer
        return backend.predict(payload)

    def server_close(self):
        super().server_close()
        if self.batching is not None:
            self.batching.close()
            self.batching = None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, default=Path("bundles/p2-001/baseline"))
    parser.add_argument("--lock", type=Path, default=Path("configs/s1-b2.json"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8088)
    parser.add_argument("--batch-size", type=int, default=1)
    parser.add_argument("--batch-wait-ms", type=int, default=0)
    parser.add_argument("--max-pending", type=int, default=2)
    args = parser.parse_args()
    if not 1 <= args.batch_size <= args.max_pending <= 128 or not 0 <= args.batch_wait_ms <= 100:
        parser.error("invalid batch size, pending limit or wait")
    lock = json.loads(args.lock.read_text())
    implementation = CapacityHistoryScorer if lock.get("scorer") == "capacity_history" else SnapshotScorer
    scorer = implementation(args.bundle, args.lock)
    with ScoreServer((args.host, args.port), scorer, batch_size=args.batch_size,
                     batch_wait_ms=args.batch_wait_ms, max_pending=args.max_pending) as server:
        print(f"{scorer.lock['model_version']} ready on {args.host}:{server.server_port}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
