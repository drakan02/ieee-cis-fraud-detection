from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

from p3.csv_replay import REPLAY_EPOCH_MS, ReplayClock, events, replay_deadline, replay_speed
import live_fixture as fixture
from p3.live_producer import ProducerRun
from p3.live_review import DAY, DELAY_DAYS
from p3.live_stream import LiveStream, risk_threshold


class Message:
    def __init__(self, topic, payload, offset=0):
        self._topic = topic
        self._value = json.dumps(payload).encode()
        self._offset = offset

    def topic(self):
        return self._topic

    def value(self):
        return self._value

    def error(self):
        return None

    def offset(self):
        return self._offset

    def partition(self):
        return 0

    def timestamp(self):
        return (1, 1000)


class CsvReplayTest(unittest.TestCase):
    def test_scaled_deadlines_keep_relative_gaps_and_ties(self):
        deadlines = [replay_deadline(15, 30, value, 10) for value in (30, 40, 140, 140)]
        self.assertEqual(deadlines, [15, 16, 26, 26])
        for invalid in ("nan", "inf", "0", "-1"):
            with self.assertRaises(ValueError):
                replay_speed(invalid)

    def test_pause_freezes_time_without_compressing_remaining_intervals(self):
        clock = ReplayClock(10)
        active = {"paused_since": None, "paused_seconds": 0}
        self.assertEqual(clock.remaining(100, 20, active), 0)
        self.assertAlmostEqual(clock.remaining(120, 20.6, active), 1.4)
        pause = {"paused_since": 20.6, "paused_seconds": 0}
        self.assertIsNone(clock.remaining(120, 25.6, pause))
        resumed = {"paused_since": None, "paused_seconds": 5}
        self.assertAlmostEqual(clock.remaining(120, 25.6, resumed), 1.4)
        self.assertAlmostEqual(clock.remaining(130, 25.6, resumed), 2.4)

    def test_csv_sends_all_rows_and_never_exposes_labels(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / "sample.csv"
            path.write_text("TransactionID,TransactionDT,TransactionAmt,isFraud,ProductCD\n"
                            "10,100,42.3,1,W\n10,100,42.3,1,W\n11,150,55,0,C\n"
                            "12,300,,0,W\n13,200,17,0,W\n")
            spec = root / "spec.json"
            spec.write_text(json.dumps({"features":[{"source_columns":["TransactionAmt"],"transform":"numeric"},
                                                    {"source_columns":["ProductCD"],"transform":"preserve_utf8"}]}))
            records = list(events(path, None, spec, root / "identity.sqlite", "live-test", "train", Event()))
        self.assertEqual([row[0] for row in records], [100, 100, 150, 150, 200])
        self.assertEqual([row[2]["source_sequence"] for row in records], list(range(5)))
        self.assertEqual(records[0][1], records[1][1])
        self.assertNotIn("isFraud", json.dumps(records))
        self.assertEqual(records[-2][2]["reason_code"], "CSV_MISSING_AMOUNT")
        self.assertEqual(records[-1][2]["transaction_dt"], 200)

    def test_new_threshold_applies_once_to_new_committed_results(self):
        baseline = {**fixture.POLICY, "threshold": .7261475324630737}
        with TemporaryDirectory() as folder, patch("p3.live_stream.scoring_model", return_value=baseline):
            root = Path(folder)
            stream = LiveStream(root, "live-test", "127.0.0.1:1", None, 100)
            self.assertAlmostEqual(stream.default_threshold, .7261475324630737)
            for invalid in (True, float("nan"), -1, 1.5, "0.3"):
                with self.assertRaises(ValueError):
                    risk_threshold(invalid)

            def decision(offset, score):
                return Message("p3.live-test.decisions", fixture.decision(offset,score), offset)

            with closing(stream.connect()) as db:
                stream._ingest(db, [decision(0, .7)])
                stream.set_threshold(.6)
                stream._ingest(db, [decision(0, .7), decision(1, .6)])
                self.assertEqual(stream.snapshot()["stats"]["alerts"], 0)
                stream._ingest(db, [Message("p3.live-test.transactions", fixture.transaction(i), i) for i in (0,1)])
            stream = LiveStream(root, "live-test", "127.0.0.1:1", None, 100)
            self.assertEqual(stream.snapshot()["threshold"], .6)
            with closing(stream.connect()) as db:
                self.assertEqual(dict(db.execute("SELECT * FROM cursors")), {"decisions": 2, "transactions": 2})
            snapshot = stream.snapshot()
            self.assertEqual(snapshot["stats"]["scored"], 2)
            self.assertEqual(snapshot["stats"]["alerts"], 1)
            self.assertEqual([(row["offset"], row["threshold"]) for row in snapshot["alerts"]], [(1, .6)])


    def test_model_change_applies_new_default_to_future_alerts_only(self):
        baseline = fixture.POLICY
        replacement = {**baseline, "version": "replacement", "manifest_hash": "1" * 64, "threshold": .08}
        with TemporaryDirectory() as folder:
            path = Path(folder)
            with patch("p3.live_stream.scoring_model", return_value=baseline):
                old = LiveStream(path, "live-test", "127.0.0.1:1", None, 100)
                old.set_threshold(.55)
                with closing(old.connect()) as db, db:
                    db.execute("INSERT INTO alerts(offset,threshold,score) VALUES(0,.55,.8)")
            with patch("p3.live_stream.scoring_model", return_value=replacement):
                stream = LiveStream(path, "live-test", "127.0.0.1:1", None, 100)
                self.assertEqual(stream.snapshot()["threshold"], .08)
                self.assertEqual(stream.snapshot()["model"], "replacement")
                self.assertEqual(stream.snapshot()["alerts"][0]["threshold"], .55)
                self.assertEqual(stream.session_id, old.session_id)
                stream.set_threshold(.1)
                self.assertEqual(LiveStream(path, "live-test", "127.0.0.1:1", None, 100).snapshot()["threshold"], .1)
            saved = LiveStream(path, "live-test", "127.0.0.1:1", None, 100, read_only=True)
            self.assertEqual(saved.snapshot()["model"], "replacement")
            self.assertEqual(saved.snapshot()["threshold"], .1)


    def test_delayed_verification_only_releases_matched_rows_when_due(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        with TemporaryDirectory() as folder, patch("p3.live_stream.scoring_model", return_value=fixture.POLICY):
            root = Path(folder)
            stream = LiveStream(root, "live-test", "127.0.0.1:1", None, 100)
            labels = root / "labels.parquet"
            pq.write_table(pa.table({"event_id": ["ieee-cis-2019:train:1", "ieee-cis-2019:train:2"],
                                     "transaction_dt": [10, 12], "is_fraud": [1, 0]}), labels)
            meta = {"labels": str(labels), "state": "running", "received": 0, "sent": 0,
                    "csv": "fixture.csv", "speed": 1000}
            producer = ProducerRun(root, "live-test", "unused", meta)
            for offset in range(3):
                producer.offered(1000)
                producer.acknowledged(1001, offset)
            producer.producer_finished()

            def source(offset, dt):
                return Message("p3.live-test.transactions", fixture.transaction(offset,dt), offset)

            def result(offset, score):
                return Message("p3.live-test.decisions", fixture.decision(offset,score,10+offset),offset)

            with closing(stream.connect()) as db:
                stream._ingest(db, [source(0, 10), result(0, .9), source(1, 11), result(1, .8)])
                self.assertFalse(stream._review(db, None, str(labels)))
                self.assertIsNone(stream.snapshot(offset=0)["transactions"][0]["verification_label"])

                duplicate = Message("p3.live-test.dlq", fixture.diagnostic(2, source(2,11+DELAY_DAYS*DAY).value()))
                stream._ingest(db, [source(2, 11 + DELAY_DAYS * DAY), duplicate])
                self.assertTrue(stream._review(db, None, str(labels)))
                self.assertFalse(stream._review(db, None, str(labels)))
                reviewed = stream.snapshot()
                self.assertEqual(reviewed["verification"]["tp"], 1)
                self.assertEqual(reviewed["verification"]["matched"], 1)
                self.assertEqual(reviewed["verification"]["unavailable"], 1)
                self.assertEqual(reviewed["verification"]["pending"], 0)
                self.assertEqual(reviewed["verification"]["precision"], 1)
                self.assertEqual(reviewed["verification"]["recall"], 1)
                self.assertEqual(reviewed["latency_ms"]["flink_b2"]["p95"], 12)
                self.assertIsNone(reviewed["latency_ms"]["kafka_to_cassandra"])
                self.assertEqual(stream.snapshot(offset=0)["transactions"][0]["verification_label"], 1)
                self.assertIsNone(stream.snapshot(offset=1)["transactions"][0]["verification_label"])
                stream._finish(db, None, meta)
                self.assertEqual(stream.snapshot()["phase"], "complete")
                report = json.loads((root / "report.json").read_text())
                self.assertTrue(report["source_complete"])
                self.assertEqual(report["producer_acknowledged"], 3)
                self.assertEqual(report["dlq_reasons"], {"DUPLICATE": 1})
                self.assertEqual(report["latency_ms"]["flink_b2"]["samples"], 2)


if __name__ == "__main__":
    unittest.main()
