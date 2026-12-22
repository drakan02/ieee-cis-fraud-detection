"""IEEE-CIS acquisition checks and label-separated P2 preparation."""
import csv
from contextlib import ExitStack, contextmanager
from hashlib import file_digest, sha256
import json
from pathlib import Path
import re
import shutil
import zipfile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as arrow_csv
import pyarrow.parquet as pq

# IEEE schema and stable event keys adapted from ml/ieee/contracts.py in Project 2.
TRANSACTION = (
    {"TransactionID", "TransactionDT", "TransactionAmt", "ProductCD", "addr1", "addr2",
     "dist1", "dist2", "P_emaildomain", "R_emaildomain"}
    | {f"card{i}" for i in range(1, 7)}
    | {f"C{i}" for i in range(1, 15)} | {f"D{i}" for i in range(1, 16)}
    | {f"M{i}" for i in range(1, 10)} | {f"V{i}" for i in range(1, 340)}
)
IDENTITY = {"TransactionID", "DeviceType", "DeviceInfo"} | {f"id_{i:02d}" for i in range(1, 39)}
CATEGORICAL = (
    {"ProductCD", "card4", "card6", "P_emaildomain", "R_emaildomain", "DeviceType", "DeviceInfo"}
    | {f"M{i}" for i in range(1, 10)}
    | {f"id_{i:02d}" for i in (12, 15, 16, 23, 27, 28, 29, 30, 31, 33, 34, 35, 36, 37, 38)}
)
ID = "TransactionID"
TIME = "TransactionDT"
LABEL = "isFraud"
EXPECTED_ROWS = {
    "train_transaction.csv": 590_540,
    "train_identity.csv": 144_233,
    "test_transaction.csv": 506_691,
    "test_identity.csv": 141_907,
    "sample_submission.csv": 506_691,
}
EXPECTED_COLUMNS = {
    "train_transaction.csv": TRANSACTION | {LABEL},
    "train_identity.csv": IDENTITY,
    "test_transaction.csv": TRANSACTION,
    "test_identity.csv": IDENTITY,
    "sample_submission.csv": {ID, LABEL},
}
ACQUISITION_URL = "https://www.kaggle.com/competitions/ieee-fraud-detection/data"
PROTOCOL = "P2_causal_offline"
MAX_INTEROPERABLE_ID = 2**53 - 1
MAX_EVENT_DT = (MAX_INTEROPERABLE_ID - 946_684_800_000) // 1000
LABEL_SCHEMA = pa.schema([
    ("event_id", pa.string()), ("transaction_id", pa.int64()),
    ("transaction_dt", pa.int64()), ("is_fraud", pa.int8()),
])


def file_hash(path: Path) -> str:
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def content_hash(value: dict) -> str:
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return sha256(canonical.encode()).hexdigest()


def id_bytes(ids) -> bytes:
    """Canonical transaction ID sequence, one decimal integer per line."""
    return "".join(f"{value}\n" for value in ids.to_pylist()).encode("ascii")


def write_json(path: Path, value: dict) -> None:
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2, allow_nan=False)
        handle.write("\n")


@contextmanager
def new_output(path: Path):
    path.mkdir(parents=True, exist_ok=False)
    try:
        yield
    except BaseException:
        shutil.rmtree(path)
        raise


def normalize_columns(raw):
    columns = [re.sub(r"^id-(\d\d)$", r"id_\1", name) for name in raw]
    if len(columns) != len(set(columns)):
        raise ValueError("duplicate or colliding IEEE column names")
    return columns


def csv_columns(path: Path) -> dict[str, str]:
    with path.open(newline="", encoding="utf-8-sig") as handle:
        original = next(csv.reader(handle), [])
    columns = normalize_columns(original)
    expected = EXPECTED_COLUMNS[path.name]
    if set(columns) != expected:
        raise ValueError(
            f"{path.name}: missing columns {sorted(expected - set(columns))}, "
            f"unexpected columns {sorted(set(columns) - expected)}"
        )
    return dict(zip(original, columns, strict=True))


def csv_reader(path: Path, columns: dict[str, str], *, ids_only=False):
    def dtype(name):
        if name in (ID, TIME):
            return pa.int64()
        if name == LABEL or name in CATEGORICAL:
            return pa.string()
        return pa.float64()

    return arrow_csv.open_csv(
        path,
        read_options=arrow_csv.ReadOptions(block_size=8 * 1024 * 1024),
        parse_options=arrow_csv.ParseOptions(newlines_in_values=True),
        convert_options=arrow_csv.ConvertOptions(
            column_types={key: dtype(value) for key, value in columns.items()},
            include_columns=[ID] if ids_only else [],
            null_values=[""],
            strings_can_be_null=True,
        ),
    )


def validate_integer(values, field, limit):
    bounds = pc.min_max(values).as_py()
    if (not len(values) or values.null_count or bounds["min"] < 0 or bounds["max"] > limit):
        raise ValueError(f"{field} must contain non-null integers between 0 and {limit}")


def verify_receipt(raw: Path) -> tuple[dict, dict]:
    path = raw / "acquisition.json"
    receipt = json.loads(path.read_text())
    source = {k: v for k, v in receipt.items() if k != "manifest_hash"}
    if content_hash(source) != receipt["manifest_hash"]:
        raise ValueError("acquisition manifest hash mismatch")
    if (receipt["schema_version"], receipt["source_url"], receipt["source_type"]) != (
        "acquisition.v1", ACQUISITION_URL, "official_competition_authenticated_api",
    ):
        raise ValueError("unexpected IEEE-CIS acquisition origin")
    members = {entry["file"]: entry for entry in receipt["files"]}
    if members.keys() != EXPECTED_ROWS.keys() or len(receipt["files"]) != len(members):
        raise ValueError("acquisition receipt must contain exactly the five official CSV files")
    archive = "ieee-fraud-detection.zip"
    artifacts = {
        **members, archive: {"bytes": receipt["archive_bytes"], "sha256": receipt["archive_sha256"]},
    }
    for name, evidence in artifacts.items():
        item = raw / name
        if item.stat().st_size != evidence["bytes"] or file_hash(item) != evidence["sha256"]:
            raise ValueError(f"raw file hash or byte count mismatch: {name}")
    with zipfile.ZipFile(raw / archive) as bundle:
        entries = bundle.infolist()
        if len(entries) != len(members) or {item.filename for item in entries} != members.keys():
            raise ValueError("ZIP member list does not match acquisition")
        for item in entries:
            evidence = members[item.filename]
            if item.file_size != evidence["bytes"] or f"{item.CRC:08x}" != evidence["zip_crc32"]:
                raise ValueError(f"ZIP member metadata mismatch: {item.filename}")
    return receipt, artifacts


def verify(raw: Path) -> dict:
    receipt, artifacts = verify_receipt(raw)
    ids_by_file = {}
    metrics = {}
    headers = {}
    for name, rows in EXPECTED_ROWS.items():
        path = raw / name
        source_columns = csv_columns(path)
        headers[name] = source_columns
        ids = csv_reader(path, source_columns, ids_only=True).read_all()[ID]
        validate_integer(ids, f"{name}.{ID}", MAX_INTEROPERABLE_ID)
        if len(ids) != rows or pc.count_distinct(ids).as_py() != rows:
            raise ValueError(f"{name}: row count or unique TransactionID count mismatch")
        ids_by_file[name] = ids
        metrics[name] = {"rows": rows, **artifacts[name]}

    train = ids_by_file["train_transaction.csv"]
    test = ids_by_file["test_transaction.csv"]
    if pc.any(pc.is_in(train, value_set=test)).as_py():
        raise ValueError("train/test TransactionID sets overlap")
    for part, expected_ids in (("train", train), ("test", test)):
        identity = ids_by_file[f"{part}_identity.csv"]
        if not pc.all(pc.is_in(identity, value_set=expected_ids)).as_py():
            raise ValueError(f"{part} identity contains orphan TransactionID")
    if not pc.all(pc.is_in(ids_by_file["sample_submission.csv"], value_set=test)).as_py():
        raise ValueError("sample submission IDs do not match test IDs")
    return {
        "status": "PASS",
        "acquisition_manifest_hash": receipt["manifest_hash"],
        "acquisition_file_sha256": file_hash(raw / "acquisition.json"),
        "archive": artifacts["ieee-fraud-detection.zip"],
        "files": metrics,
        "headers": headers,
    }


def holdout_boundary(path: Path, receipt: dict) -> dict:
    boundary = json.loads(path.read_text())
    split_file = (path.parent / boundary["historical_split_manifest"]).resolve()
    if not split_file.is_relative_to(path.parent.resolve()):
        raise ValueError("historical split manifest escapes the boundary directory")
    if not (boundary["source_file"] == "train_transaction.csv"
            and boundary["source_file_sha256"] == receipt["files"]["train_transaction.csv"]["sha256"]
            and boundary["time_column"] == TIME
            and boundary["exclude_operator"] == ">="
            and boundary["scope"] == "P2_causal_offline_and_its_streaming_bundle"):
        raise ValueError("invalid P2 holdout rule for current acquisition")
    if file_hash(split_file) != boundary["historical_split_manifest_file_sha256"]:
        raise ValueError("historical split manifest mismatch")
    prior = json.loads(split_file.read_text())
    if (prior["cutoffs"]["holdout_start"], prior["counts"]["holdout"]) != (
        boundary["cutoff_seconds"], boundary["expected_excluded_rows"],
    ):
        raise ValueError("P2 exclusion conflicts with Project 2 split")
    return boundary


def check_finite(table, filename):
    for field in table.schema:
        if pa.types.is_floating(field.type) and pc.any(pc.invert(pc.is_finite(table[field.name]))).as_py():
            raise ValueError(f"{filename}.{field.name} contains a non-finite number")


def events_for(batch, identities):
    ids = batch[ID]
    index = pc.index_in(ids, value_set=identities[ID])
    event_ids = pc.binary_join_element_wise("ieee-cis-2019:train:", pc.cast(ids, pa.string()), "")
    columns = {
        "event_id": event_ids,
        "source_split": pa.repeat("train", len(ids)),
        "transaction_id": ids,
        "transaction_dt": batch[TIME],
        "identity_present": pc.is_valid(index),
    }
    columns.update({name: batch[name] for name in batch.column_names if name not in {ID, TIME, LABEL}})
    columns.update({name: pc.take(identities[name], index) for name in identities.column_names if name != ID})
    return pa.table(columns)


def prepare(raw: Path, boundary_file: Path, output: Path) -> dict:
    verification = verify(raw)
    boundary = holdout_boundary(boundary_file, verification)
    boundary_hash = file_hash(boundary_file)
    identity_file = raw / "train_identity.csv"
    txn_file = raw / "train_transaction.csv"
    identity_columns = verification["headers"][identity_file.name]
    txn_columns = verification["headers"][txn_file.name]
    identities = csv_reader(identity_file, identity_columns).read_all().rename_columns(list(identity_columns.values()))
    check_finite(identities, identity_file.name)
    rows = positives = excluded = with_identity = 0
    missing = {}
    id_sequence = sha256()
    events_name = "events.parquet"
    labels_name = "labels/train.parquet"
    with new_output(output):
        with parquet_writers(output, events_name, labels_name) as (event_writer, label_writer):
            for record in csv_reader(txn_file, txn_columns):
                table = pa.Table.from_batches([record])
                validate_integer(table[TIME], TIME, MAX_EVENT_DT)
                eligible = table.filter(pc.less(table[TIME], boundary["cutoff_seconds"]))
                excluded += len(table) - len(eligible)
                if not len(eligible):
                    continue
                check_finite(eligible, txn_file.name)
                amt, product, label = eligible["TransactionAmt"], eligible["ProductCD"], eligible[LABEL]
                if amt.null_count or product.null_count or pc.any(pc.less(amt, 0)).as_py():
                    raise ValueError("eligible rows require nonnegative amount and a product code")
                if not pc.all(pc.is_in(label, value_set=pa.array(["0", "1"]))).as_py():
                    raise ValueError("eligible rows require binary labels")
                events = events_for(eligible, identities)
                labels = events.select(["event_id", "transaction_id", "transaction_dt"]).append_column(
                    LABEL_SCHEMA.field("is_fraud"), pc.cast(label, pa.int8())
                )
                event_writer(events)
                label_writer(labels)
                rows += len(events)
                id_sequence.update(id_bytes(events["transaction_id"]))
                positives += pc.sum(labels["is_fraud"]).as_py()
                with_identity += pc.sum(pc.cast(events["identity_present"], pa.int64())).as_py()
                for name in events.column_names:
                    missing[name] = missing.get(name, 0) + events[name].null_count
            if excluded != boundary["expected_excluded_rows"] or rows + excluded != EXPECTED_ROWS[txn_file.name]:
                raise ValueError("P2 exclusion or input row count mismatch")
            for path, expected in (
                (txn_file, verification["files"][txn_file.name]["sha256"]),
                (identity_file, verification["files"][identity_file.name]["sha256"]),
                (boundary_file, boundary_hash),
            ):
                if file_hash(path) != expected:
                    raise ValueError(f"input changed during preparation: {path.name}")
        quality = {
            "rows": rows, "positive_labels": positives, "historical_rows_excluded": excluded,
            "identity_present": with_identity, "missing_counts": missing,
            "transaction_ids_sha256": id_sequence.hexdigest(),
        }
        schema = {"events": {field.name: str(field.type) for field in pq.read_schema(output / events_name)},
                  "labels": {field.name: str(field.type) for field in LABEL_SCHEMA}}
        write_json(output / "schema.json", schema)
        write_json(output / "quality.json", quality)
        manifest = {
            "schema_version": "p3.prepared.v1", "protocol": PROTOCOL,
            "acquisition_manifest_hash": verification["acquisition_manifest_hash"],
            "holdout_boundary_sha256": boundary_hash, "holdout_cutoff_dt": boundary["cutoff_seconds"],
            "engine": {"pyarrow": pa.__version__},
            "rows": rows,
            "artifacts": {
                name: {"sha256": file_hash(output / name), "bytes": (output / name).stat().st_size}
                for name in (events_name, labels_name, "schema.json", "quality.json")
            },
        }
        manifest["manifest_hash"] = content_hash(manifest)
        write_json(output / "dataset_manifest.json", manifest)
        return {"manifest": str(output / "dataset_manifest.json"), **manifest, **quality}


@contextmanager
def parquet_writers(output, events_name, labels_name):
    """Open the events writer on the first eligible batch with a stable schema."""
    with ExitStack() as resources:
        (output / "labels").mkdir()
        labels = resources.enter_context(pq.ParquetWriter(output / labels_name, LABEL_SCHEMA, compression="zstd"))
        event_writer = None

        def write_events(table):
            nonlocal event_writer
            if event_writer is None:
                event_writer = resources.enter_context(
                    pq.ParquetWriter(output / events_name, table.schema, compression="zstd")
                )
            event_writer.write_table(table)

        yield write_events, labels.write_table
