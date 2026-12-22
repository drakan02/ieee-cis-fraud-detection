"""Lock the P2 temporal partitions and nested folds before fitting any model."""
from bisect import bisect_left, bisect_right
from hashlib import sha256
from itertools import accumulate
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from p3.dataset import PROTOCOL, content_hash, file_hash, id_bytes, new_output, write_json

KEYS = ["event_id", "transaction_id", "transaction_dt"]
ORDER = [("transaction_dt", "ascending"), ("transaction_id", "ascending")]


def validate_prepared(prepared: Path) -> dict:
    path = prepared / "dataset_manifest.json"
    manifest = json.loads(path.read_text())
    payload = {k: v for k, v in manifest.items() if k != "manifest_hash"}
    if (manifest["schema_version"] != "p3.prepared.v1" or manifest["protocol"] != PROTOCOL
            or content_hash(payload) != manifest["manifest_hash"]):
        raise ValueError("invalid P2 prepared manifest")
    if set(manifest["artifacts"]) != {"events.parquet", "labels/train.parquet", "schema.json", "quality.json"}:
        raise ValueError("unexpected prepared artifact set")
    for name, expected in manifest["artifacts"].items():
        artifact = prepared / name
        if artifact.stat().st_size != expected["bytes"] or file_hash(artifact) != expected["sha256"]:
            raise ValueError(f"prepared artifact differs from manifest: {name}")
    return manifest


def read_config(path: Path) -> dict:
    config = json.loads(path.read_text())
    quantiles = config["partition_cumulative_percent"]
    outer = config["outer_starts_percent_of_development"]
    inner = config["inner_start_percent_of_available_outer_train"]
    if (config["protocol"] != PROTOCOL
            or type(config["label_delay_seconds"]) is not int or config["label_delay_seconds"] < 0
            or len(quantiles) != 3 or len(outer) != 3
            or any(type(v) is not int for v in [*quantiles, *outer, inner])
            or not 0 < quantiles[0] < quantiles[1] < quantiles[2] < 100
            or not 0 < outer[0] < outer[1] < outer[2] < 100
            or not 0 < inner < 100):
        raise ValueError("invalid temporal protocol percentages or delay")
    return config


def date_index(times, percent, end):
    dt = times[end * percent // 100]
    return bisect_left(times, dt, 0, end)


def split(prepared: Path, config_file: Path, output: Path) -> dict:
    manifest = validate_prepared(prepared)
    config = read_config(config_file)
    events_path = prepared / "events.parquet"
    names = pq.read_schema(events_path).names
    if set(names) & {"isFraud", "is_fraud", "Class", "rawLabel", "actual_label"}:
        raise ValueError("label column found in prepared feature table")
    rows = pq.read_table(events_path, columns=KEYS).sort_by(ORDER)
    times = rows["transaction_dt"].to_pylist()
    if len(times) != manifest["rows"] or not times or times[-1] >= manifest["holdout_cutoff_dt"]:
        raise ValueError("prepared events do not respect the P2 boundary")
    if pc.count_distinct(rows["transaction_id"]).as_py() != len(rows):
        raise ValueError("duplicate prepared transaction ID")

    calibration, policy, report = (
        date_index(times, value, len(times)) for value in config["partition_cumulative_percent"]
    )
    if not 0 < calibration < policy < report < len(rows):
        raise ValueError("temporal partition collapsed after accounting for timestamp ties")
    delay = config["label_delay_seconds"]
    development_labels = pq.read_table(
        prepared / "labels/train.parquet", columns=KEYS + ["is_fraud"],
        filters=[("transaction_dt", "<", times[calibration])],
    ).sort_by(ORDER)
    if not development_labels.select(KEYS).equals(rows.slice(0, calibration)):
        raise ValueError("development label/event ID sets or timestamps differ")
    labels = development_labels["is_fraud"]
    if labels.null_count or not pc.all(pc.is_in(labels, value_set=pa.array([0, 1], type=pa.int8()))).as_py():
        raise ValueError("non-binary development labels")
    cumulative_positives = list(accumulate(labels.to_pylist(), initial=0))
    rows = rows.append_column("label_available_dt", pc.add(rows["transaction_dt"], delay))

    starts = [date_index(times, value, calibration)
              for value in config["outer_starts_percent_of_development"]]
    # The final outer validation can only use labels available before calibration starts.
    validation_end = bisect_right(times, times[calibration] - delay, 0, calibration)
    if not 0 < starts[0] < starts[1] < starts[2] < validation_end:
        raise ValueError("temporal outer folds collapse after simulated label maturity")

    artifacts = {}
    fold_entries = []
    cohorts = {
        "development": (0, calibration),
        "calibration": (calibration, policy),
        "policy": (policy, report),
        "retrospective_report": (report, len(rows)),
    }
    with new_output(output):
        def save(name, start, end, *, check_classes=False):
            count = end - start
            if count <= 0:
                raise ValueError(f"{name} is empty after applying time and maturity rules")
            entry = {"rows": count, "min_transaction_dt": times[start], "max_transaction_dt": times[end - 1]}
            if check_classes:
                positive = cumulative_positives[end] - cumulative_positives[start]
                if not 0 < positive < count:
                    raise ValueError(f"{name} needs both classes")
                entry["positive_labels"] = positive
            dest = output / name
            selected = rows.slice(start, count)
            pq.write_table(selected, dest, compression="zstd")
            artifacts[name] = {
                **entry, "sha256": file_hash(dest),
                "transaction_ids_sha256": sha256(id_bytes(selected["transaction_id"])).hexdigest(),
            }
            return name

        for name, (start, end) in cohorts.items():
            save(f"{name}.parquet", start, end)
        for name, start, end in (("calibration", calibration, policy), ("policy", policy, report)):
            usable = bisect_right(times, times[end] - delay, start, end)
            save(f"{name}-mature-before-next.parquet", start, usable)

        for index, (start, end) in enumerate(zip(starts, [*starts[1:], validation_end], strict=True)):
            cutoff = times[start]
            refit_end = bisect_right(times, cutoff - delay, 0, start)
            inner = date_index(times, config["inner_start_percent_of_available_outer_train"], refit_end)
            inner_cutoff = times[inner]
            fit_end = bisect_right(times, inner_cutoff - delay, 0, inner)
            prefix = f"fold-{index}"
            fold_entries.append({
                "outer_cutoff_dt": cutoff,
                "inner_cutoff_dt": inner_cutoff,
                "inner_fit": save(f"{prefix}-inner-fit.parquet", 0, fit_end, check_classes=True),
                "inner_stop": save(f"{prefix}-inner-stop.parquet", inner, refit_end, check_classes=True),
                "outer_refit": save(f"{prefix}-outer-refit.parquet", 0, refit_end, check_classes=True),
                "outer_validation": save(f"{prefix}-outer-validation.parquet", start, end, check_classes=True),
            })

        result = {
            "schema_version": "p3.split.v1", "protocol": PROTOCOL,
            "evaluation_type": "retrospective",
            "prepared_manifest_hash": manifest["manifest_hash"],
            "config_hash": content_hash(config), "config": config,
            "cutoffs": {"calibration_start": times[calibration], "policy_start": times[policy],
                        "report_start": times[report]},
            "report_time_span_seconds": times[-1] - times[report],
            "report_labels_read": False,
            "folds": fold_entries, "artifacts": artifacts,
        }
        result["manifest_hash"] = content_hash(result)
        write_json(output / "split_manifest.json", result)
    return {"manifest": str(output / "split_manifest.json"), **result}
