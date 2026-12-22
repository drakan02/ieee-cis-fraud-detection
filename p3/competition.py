"""Generate local IEEE-CIS submission files from registered, frozen bundles."""
import csv
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
import platform
import sys
from time import perf_counter

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from threadpoolctl import threadpool_limits

from p3.ablation import _checked_json
from p3.amount_router import AmountAwareBundle, route_scores
from p3.bundle import feature_frames
from p3.dataset import (
    ACQUISITION_URL, EXPECTED_ROWS, ID, LABEL, MAX_EVENT_DT, MAX_INTEROPERABLE_ID, TIME,
    check_finite, content_hash, csv_columns, csv_reader, file_hash, id_bytes, new_output, validate_integer,
    write_json,
)

TRANSACTIONS = "test_transaction.csv"
IDENTITIES = "test_identity.csv"
SAMPLE = "sample_submission.csv"
ARMS = ("b2", "equal-ensemble", "review-preserved")
SCORE_COLUMNS = tuple(f"score_{arm.replace('-', '_')}" for arm in ARMS)
PRIVATE_ROC_AUC_TARGET = 0.945884
PROTOCOL = "P0_official_test_frozen_bundles"


def _verified_test_sources(raw):
    receipt = _checked_json(raw / "acquisition.json", "manifest_hash")
    if (receipt["schema_version"], receipt["source_url"], receipt["source_type"]) != (
        "acquisition.v1", ACQUISITION_URL, "official_competition_authenticated_api",
    ):
        raise ValueError("unexpected Kaggle acquisition source")
    sources = {entry["file"]: entry for entry in receipt["files"]}
    if len(sources) != len(receipt["files"]):
        raise ValueError("duplicate file in acquisition receipt")
    evidence = {}
    for name in (TRANSACTIONS, IDENTITIES, SAMPLE):
        row = sources[name]
        path = raw / name
        if path.stat().st_size != row["bytes"] or file_hash(path) != row["sha256"]:
            raise ValueError(f"test source differs from acquisition receipt: {name}")
        evidence[name] = {"sha256": row["sha256"], "bytes": row["bytes"]}
    return receipt["manifest_hash"], evidence


def _check_ids(values, expected_rows, filename):
    validate_integer(values, f"{filename}.{ID}", MAX_INTEROPERABLE_ID)
    if len(values) != expected_rows or pc.count_distinct(values).as_py() != expected_rows:
        raise ValueError(f"{filename}: wrong row count or non-unique IDs")


def join_test_identity(transactions, identities):
    ids = transactions[ID]
    index = pc.index_in(ids, value_set=identities[ID])
    fields = {
        "event_id": pc.binary_join_element_wise("ieee-cis-2019:test:", pc.cast(ids, pa.string()), ""),
        "source_split": pa.repeat("test", len(ids)),
        "transaction_id": ids,
        "transaction_dt": transactions[TIME],
        "identity_present": pc.is_valid(index),
    }
    fields.update({name: transactions[name] for name in transactions.column_names if name not in {ID, TIME}})
    fields.update({name: pc.take(identities[name], index) for name in identities.column_names if name != ID})
    return pa.table(fields)


def _ordered_key_end(ids, times, previous):
    if (np.any(times[1:] < times[:-1])
            or np.any((times[1:] == times[:-1]) & (ids[1:] <= ids[:-1]))
            or (previous is not None and (times[0], ids[0]) <= previous)):
        raise ValueError("official test replay requires ordered (TransactionDT, TransactionID)")
    return int(times[-1]), int(ids[-1])


def sample_order(test_ids, sample_ids):
    indices = pc.index_in(sample_ids, value_set=test_ids)
    if (len(sample_ids) != len(test_ids) or indices.null_count
            or pc.count_distinct(indices).as_py() != len(test_ids)):
        raise ValueError("sample and official test IDs do not match one to one")
    return indices.to_numpy()


def _check_scores(values, rows):
    if (values.shape != (rows,) or not np.isfinite(values).all()
            or (values < 0).any() or (values > 1).any()):
        raise ValueError("submission scores must cover every row with finite values in [0,1]")


def write_submission(path, sample_ids, values):
    _check_scores(values, len(sample_ids))
    with path.open("x", encoding="utf-8", newline="") as dest:
        writer = csv.writer(dest, lineterminator="\n")
        writer.writerow((ID, LABEL))
        writer.writerows(zip(sample_ids, values, strict=True))


def verify_submission(path, expected_ids, expected_scores):
    with path.open(encoding="utf-8", newline="") as source:
        rows = csv.reader(source)
        if next(rows, None) != [ID, LABEL]:
            raise ValueError(f"wrong competition header: {path.name}")
        for count, (row, transaction_id, score) in enumerate(zip(rows, expected_ids, expected_scores, strict=True), 1):
            if len(row) != 2 or int(row[0]) != transaction_id or float(row[1]) != score:
                raise ValueError(f"wrong submission order or score at data row {count}: {path.name}")


def _lock_models(frozen, provisional):
    lock = _checked_json(frozen / "report-lock.json", "manifest_hash")
    if lock["schema_version"] != "p3.retrospective-lock.v1" or lock["selected_development_arm"] != "blend-equal":
        raise ValueError("expected the frozen B2 and equal ensemble lock")
    router = AmountAwareBundle(provisional)
    if router.contract["selection_manifest_hash"] != lock["selection_hash"]:
        raise ValueError("router belongs to a different P2 selection")
    for role, model in router.models.items():
        original = _checked_json(frozen / role / "bundle.json", "manifest_hash")
        if original["manifest_hash"] != model.contract["manifest_hash"] or original["manifest_hash"] != lock["bundle_hashes"][role]:
            raise ValueError(f"submission model differs from the registered {role} bundle")
        runtime = model.contract["runtime"]
        if (runtime["python"] != platform.python_version()
                or any(version(name) != expected for name, expected in runtime["packages"].items())):
            raise ValueError(f"runtime differs from the registered {role} bundle")
    return lock, router


def _predict(router, profiles, events):
    frames = feature_frames(events, profiles)
    baseline = router.models["baseline"].rank_frames(frames)
    ensemble = router.models["candidate"].rank_frames(frames)
    routed = route_scores(router.contract["rule"], baseline, ensemble, events["TransactionAmt"].to_numpy())
    for values in (baseline, ensemble, routed):
        _check_scores(values, len(events))
    return baseline, ensemble, routed


def run(raw, frozen, provisional, output):
    started = perf_counter()
    acquisition_hash, evidence = _verified_test_sources(raw)
    lock, router = _lock_models(frozen, provisional)
    profiles = {component["recipe"]["profile"] for model in router.models.values()
                for component in model.contract["components"]}
    identity_columns = csv_columns(raw / IDENTITIES)
    identity = csv_reader(raw / IDENTITIES, identity_columns).read_all().rename_columns(list(identity_columns.values()))
    check_finite(identity, IDENTITIES)
    _check_ids(identity[ID], EXPECTED_ROWS[IDENTITIES], IDENTITIES)
    sample = csv_reader(raw / SAMPLE, csv_columns(raw / SAMPLE), ids_only=True).read_all()[ID]
    _check_ids(sample, EXPECTED_ROWS[SAMPLE], SAMPLE)
    test_columns = csv_columns(raw / TRANSACTIONS)
    earliest_allowed_test = max(model.contract["fit_mature_before_dt"] for model in router.models.values())
    threads = max(model.threads for model in router.models.values())
    pinned = {
        "schema_version": "p3.official-test-lock.v1",
        "protocol": PROTOCOL, "competition": "ieee-fraud-detection",
        "training_protocol": "P2_causal_offline", "test_scope": "official_test_features_only",
        "acquisition_manifest_hash": acquisition_hash, "source_artifacts": evidence,
        "selection_hash": lock["selection_hash"], "p2_report_lock_hash": lock["manifest_hash"],
        "models": {
            "b2": {"bundle_hash": lock["bundle_hashes"]["baseline"], "role": "p2_selected_bundle"},
            "equal-ensemble": {"bundle_hash": lock["bundle_hashes"]["candidate"], "role": "research_contrast"},
            "review-preserved": {"bundle_hash": router.contract["manifest_hash"], "role": "provisional_research"},
        },
        "primary_submission": "b2", "metric": "official_private_roc_auc",
        "fraudsquad_private_reference": PRIVATE_ROC_AUC_TARGET,
        "reference_evidence": "article/kaggle/FraudSquad-top1.md",
        "saved_code_sha256": file_hash(Path(__file__)), "runtime": router.models["baseline"].contract["runtime"],
        "arrival_order": ["transaction_dt", "transaction_id"], "warmup_rows": 0,
        "stateless_features": True, "identity_availability": "assumed_joined_at_scoring_time",
        "anonymized_fields_availability": "official_row_snapshot_not_independently_verified",
        "score_mapping": "identity_on_existing_ranking_score_in_0_1",
        "model_refit": False, "test_labels_read": False,
    }
    pinned["manifest_hash"] = content_hash(pinned)

    with new_output(output), threadpool_limits(limits=threads):
        write_json(output / "prediction-lock.json", pinned)
        tables = []
        previous, first_dt = None, None
        count, joined = 0, 0
        for batch in csv_reader(raw / TRANSACTIONS, test_columns):
            table = pa.Table.from_batches([batch]).rename_columns(list(test_columns.values()))
            validate_integer(table[ID], f"{TRANSACTIONS}.{ID}", MAX_INTEROPERABLE_ID)
            validate_integer(table[TIME], f"{TRANSACTIONS}.{TIME}", MAX_EVENT_DT)
            check_finite(table, TRANSACTIONS)
            times, ids = (table[name].to_numpy() for name in (TIME, ID))
            previous = _ordered_key_end(ids, times, previous)
            if first_dt is None:
                first_dt = int(times[0])
                if first_dt < earliest_allowed_test:
                    raise ValueError("official test starts before frozen model fit cutoff")
            events = join_test_identity(table, identity)
            values = _predict(router, profiles, events)
            if count == 0:
                probe = events.slice(0, min(32, len(events)))
                for full, independent in zip(values, _predict(router, profiles, probe), strict=True):
                    np.testing.assert_allclose(full[:len(probe)], independent, atol=1e-7, rtol=0)
            predictions = events.select(["transaction_id", "transaction_dt"])
            for name, scores in zip(SCORE_COLUMNS, values, strict=True):
                predictions = predictions.append_column(name, pa.array(scores))
            tables.append(predictions)
            count += len(events)
            joined += pc.sum(events["identity_present"]).as_py()
            if len(tables) % 12 == 0:
                print(f"Official test scored: {count:,} rows", file=sys.stderr, flush=True)
        all_scores = pa.concat_tables(tables)
        test_ids = all_scores["transaction_id"]
        _check_ids(test_ids, EXPECTED_ROWS[TRANSACTIONS], TRANSACTIONS)
        if joined != len(identity):
            raise ValueError("test identity contains an unmatched TransactionID")
        indices = sample_order(test_ids, sample)
        sample_ids = sample.to_numpy()
        artifacts = {}
        for arm, name in zip(ARMS, SCORE_COLUMNS, strict=True):
            filename = f"submission-{arm}.csv"
            path = output / filename
            values = all_scores[name].to_numpy()[indices]
            write_submission(path, sample_ids, values)
            verify_submission(path, sample_ids, values)
            artifacts[arm] = {
                "path": filename, "sha256": file_hash(path), "rows": len(values),
                "min_score": float(values.min()), "max_score": float(values.max()),
                "bundle_hash": pinned["models"][arm]["bundle_hash"],
            }
        scores_path = output / "chronological-scores.parquet"
        pq.write_table(all_scores, scores_path, compression="zstd")
        report = {
            "schema_version": "p3.official-test-report.v1", "protocol": PROTOCOL,
            "prediction_lock_hash": pinned["manifest_hash"], "rows": count, "identity_joined": joined,
            "first_transaction_dt": first_dt, "last_transaction_dt": previous[0],
            "chronological_scores_sha256": file_hash(scores_path),
            "chronological_ids_sha256": sha256(id_bytes(test_ids)).hexdigest(),
            "sample_order_ids_sha256": sha256(id_bytes(sample)).hexdigest(),
            "batch_prefix_check": "PASS", "submissions": artifacts,
            "g_top1": "BLOCKED", "private_roc_auc": None, "uploaded": False,
            "elapsed_seconds": perf_counter() - started,
        }
        report["manifest_hash"] = content_hash(report)
        write_json(output / "prediction-report.json", report)
    return {"report": str(output / "prediction-report.json"), "rows": count,
            "identity_joined": joined, "submissions": artifacts, "g_top1": report["g_top1"]}
