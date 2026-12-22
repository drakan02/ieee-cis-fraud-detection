import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from p3.dataset import content_hash
from p3.review_policy import POLICY
from p3.scarff import CHANNELS, DAY, available_labels


class DisclosureCutoff(unittest.TestCase):
    def test_two_channels_apply_cutoff_and_collapse_retry(self):
        run = "fixture"
        event = "ieee-cis-2019:train:1"
        rows = []
        for channel, time in zip(CHANNELS, (2*DAY, 7*DAY), strict=True):
            rows.append({"payload": {
                "event_id": event, "source": channel, "run_id": run, "dataset_id": "ieee-cis-2019",
                "schema_version": "p3.label.v1", "revision": 0, "transaction_dt": 0,
                "available_dt": time, "is_fraud": 1,
                "label_id": content_hash(["ieee-cis-2019", run, event, channel, 0]),
            }, "key": event, "topic": f"p3.{run}.{channel}"})
        rows[0]["payload"].update(selection_policy=POLICY,review_id=f"{run}/0/{'a'*64}/{POLICY}")
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "labels.ndjson"
            path.write_text("\n".join(json.dumps(row) for row in [*rows, rows[0]]) + "\n")
            before, pending, repeats = available_labels(path, run, 2*DAY-1)
            self.assertEqual((list(before), pending, repeats), ([], 1, 1))
            on_feedback, pending, repeats = available_labels(path, run, 2*DAY)
            self.assertEqual([row["source"] for row in on_feedback], [CHANNELS[0]])
            self.assertEqual((pending, repeats), (1, 1))
            on_delay, pending, repeats = available_labels(path, run, 7*DAY)
            self.assertEqual({row["source"] for row in on_delay}, set(CHANNELS))
            self.assertEqual((pending, repeats), (0, 1))
            for index, updates in ((0, {"available_dt": 2*DAY-1}), (1, {"available_dt": 7*DAY-1}),
                                   (0, {"review_id": None}), (1, {"selection_policy": POLICY}),
                                   (0, {"transaction_dt": False})):
                invalid = {**rows[index], "payload": {**rows[index]["payload"], **updates}}
                path.write_text(json.dumps(invalid) + "\n")
                with self.subTest(updates=updates), self.assertRaises(ValueError):
                    available_labels(path,run,7*DAY)
