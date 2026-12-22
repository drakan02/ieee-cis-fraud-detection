import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from zipfile import ZipFile

import pyarrow.parquet as pq

from p3.dataset import (
    ACQUISITION_URL, EXPECTED_COLUMNS, EXPECTED_ROWS, ID, LABEL, TIME,
    content_hash, file_hash, prepare, verify,
)
from p3.protocol import split

DAY = 86400
CUTOFF = 150 * DAY


def fixture(root, *, orphan=False):
    def table(filename, records):
        columns = sorted(EXPECTED_COLUMNS[filename])
        if filename == "test_identity.csv":
            columns = [name.replace("id_", "id-") for name in columns]
        path = root / filename
        with path.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            writer.writerows(records)
        return len(records)

    txn = [
        {ID: i, TIME: (i // 2) * 3 * DAY, "TransactionAmt": 1, "ProductCD": "W",
         LABEL: str(i % 2) if i < 100 else "excluded"}
        for i in range(102)
    ]
    count = {
        "train_transaction.csv": table("train_transaction.csv", txn),
        "train_identity.csv": table("train_identity.csv", [{ID: 0, "DeviceType": "mobile"}]),
        "test_transaction.csv": table("test_transaction.csv", [{ID: 102, TIME: 155 * DAY}]),
        "test_identity.csv": table("test_identity.csv", [{ID: 999 if orphan else 102, "id-01": 7}]),
        "sample_submission.csv": table("sample_submission.csv", [{ID: 102, LABEL: 0}]),
    }
    archive = root / "ieee-fraud-detection.zip"
    with ZipFile(archive, "w") as bundle:
        for name in count:
            bundle.write(root / name, name)
        members = [
            {"file": item.filename, "bytes": item.file_size, "sha256": file_hash(root / item.filename),
             "zip_crc32": f"{item.CRC:08x}"}
            for item in bundle.infolist()
        ]
    acquisition = {
        "schema_version": "acquisition.v1", "source_url": ACQUISITION_URL,
        "source_type": "official_competition_authenticated_api",
        "files": members, "archive_bytes": archive.stat().st_size, "archive_sha256": file_hash(archive),
    }
    (root / "acquisition.json").write_text(json.dumps({
        **acquisition, "manifest_hash": content_hash(acquisition),
    }))
    historic = root / "historic.json"
    historic.write_text(json.dumps({"cutoffs": {"holdout_start": CUTOFF}, "counts": {"holdout": 2}}))
    boundary = root / "boundary.json"
    boundary.write_text(json.dumps({
        "source_file": "train_transaction.csv", "source_file_sha256": file_hash(root / "train_transaction.csv"),
        "time_column": TIME, "exclude_operator": ">=", "scope": "P2_causal_offline_and_its_streaming_bundle",
        "historical_split_manifest": historic.name, "historical_split_manifest_file_sha256": file_hash(historic),
        "cutoff_seconds": CUTOFF, "expected_excluded_rows": 2,
    }))
    return count, boundary


class DataProtocolTest(unittest.TestCase):
    def test_boundary_and_nested_temporal_folds(self):
        with TemporaryDirectory() as temp:
            parent = Path(temp)
            count, boundary = fixture(parent)
            prepared = parent / "prepared"
            with patch.dict(EXPECTED_ROWS, count):
                result = prepare(parent, boundary, prepared)
            self.assertEqual((result["rows"], result["historical_rows_excluded"]), (100, 2))
            events = pq.read_table(prepared / "events.parquet")
            labels = pq.read_table(prepared / "labels/train.parquet")
            self.assertNotIn(LABEL, events.column_names)
            self.assertNotIn("is_fraud", events.column_names)
            self.assertEqual(events["transaction_id"].to_pylist(), list(range(100)))
            self.assertEqual(events["event_id"].to_pylist(), labels["event_id"].to_pylist())
            self.assertEqual(events["DeviceType"][0].as_py(), "mobile")
            self.assertIsNone(events["DeviceType"][1].as_py())

            target = parent / "split"
            report = split(prepared, Path("configs/protocol-causal.json"), target)
            self.assertFalse(report["report_labels_read"])
            self.assertEqual(len(report["folds"]), 3)
            for fold in report["folds"]:
                artifacts = report["artifacts"]
                self.assertLessEqual(artifacts[fold["inner_fit"]]["max_transaction_dt"] + 7 * DAY,
                                     fold["inner_cutoff_dt"])
                self.assertLessEqual(artifacts[fold["inner_stop"]]["max_transaction_dt"] + 7 * DAY,
                                     fold["outer_cutoff_dt"])
                self.assertGreaterEqual(artifacts[fold["outer_validation"]]["min_transaction_dt"],
                                        fold["outer_cutoff_dt"])
            keys = [pq.read_table(target / f"{name}.parquet")["transaction_dt"].to_pylist()
                for name in ("development", "calibration", "policy", "retrospective_report")]
            self.assertTrue(all(left[-1] < right[0] for left, right in zip(keys, keys[1:])))

    def test_identity_orphan_is_rejected(self):
        with TemporaryDirectory() as temp:
            parent = Path(temp)
            count, _ = fixture(parent, orphan=True)
            with patch.dict(EXPECTED_ROWS, count), self.assertRaisesRegex(ValueError, "orphan"):
                verify(parent)
