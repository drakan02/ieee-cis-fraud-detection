import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from p3.dataset import content_hash
from p3.features import build_profile, source_columns
from p3.scarff import CHANNELS, available_labels
from p3.serving import SnapshotScorer


ROOT = Path(__file__).resolve().parents[1]


class FixedBundleParity(unittest.TestCase):
    def test_compiled_codes_match_frozen_encoder(self):
        bundle = ROOT / "bundles/p2-001/baseline"
        event_file = ROOT / "runs/prepared-p2-001/events.parquet"
        if not (bundle / "bundle.json").is_file() or not event_file.is_file():
            self.fail("local B2 bundle and P2 event artifacts are required")
        scorer = SnapshotScorer(bundle, ROOT / "configs/s1-b2.json")
        cols = ["event_id", *source_columns(scorer.spec)]
        expected_rows = next(pq.ParquetFile(event_file).iter_batches(columns=cols, batch_size=64))
        features = build_profile(pa.Table.from_batches([expected_rows]), scorer.spec)
        features.loc[0, "ProductCD"] = "__never_seen__"
        features.loc[1, "ProductCD"] = None
        ids = expected_rows["event_id"].to_pylist()
        request = [scorer.decode(scorer.request_for_frame(features, index, event))
                   for index, event in enumerate(ids)]
        actual = scorer.rank_decoded(request)
        self.assertEqual([row["event_id"] for row in actual], ids)
        np.testing.assert_array_equal([row["score"] for row in actual],
                                      scorer.bundle.rank_frames({"snapshot": features}))
