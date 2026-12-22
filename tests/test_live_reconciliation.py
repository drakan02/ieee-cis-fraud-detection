from contextlib import closing, nullcontext, redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from p3 import live_ops
from p3.live_evidence import HISTORY_KEYS
from p3.csv_replay import publish
from p3.live_business import insights
from p3.live_producer import ProducerRun
from p3.live_reconciliation import ACK_FILE, BATCH_SIZE
from p3.live_stream import LiveStream


RUN = "live-test"
TOPIC = "p3.live-test.transactions"
import live_fixture as fixture
POLICY = fixture.POLICY


def message(kind, offset, timestamp=1000, partition=0):
    record = Mock()
    record.topic.return_value = f"p3.{RUN}.{kind}"
    record.partition.return_value = partition
    record.offset.return_value = offset
    record.timestamp.return_value = (1, timestamp)
    record.error.return_value = None
    if kind == "transactions":
        body = fixture.transaction(offset)
    elif kind == "history":
        body = dict(**fixture.fields(offset), schema_version="p3.history-witness.v1",
                    state_version="p3.history-a.state.v1", feature_spec_hash=POLICY["history_spec_hash"],
                    source={"topic":TOPIC,"partition":0,"offset":offset}, features=dict.fromkeys(HISTORY_KEYS),
                    missing_mask=dict.fromkeys(HISTORY_KEYS,True))
    elif kind == "decisions":
        body = fixture.decision(offset)
    else:
        body = fixture.diagnostic(offset)
    record.value.return_value = json.dumps(body).encode()
    return record


class ReconciliationTest(unittest.TestCase):
    def setUp(self):
        runtime = Path(self.enterContext(TemporaryDirectory()))
        self.root = runtime / RUN
        self.root.mkdir()
        self.enterContext(patch.object(live_ops, "RUNTIME", runtime))
        self.enterContext(patch.object(live_ops, "settings", return_value={"run_id": RUN}))
        self.enterContext(patch.object(live_ops, "administration", nullcontext))
        self.enterContext(patch("p3.live_stream.scoring_model", return_value=POLICY))
        self.stream = self.monitor()
        self.db = self.enterContext(closing(self.stream.connect()))
        self.report = self.root / "report.json"

    def monitor(self, *, port=None, saved=False):
        return LiveStream(self.root, RUN, "unused", port, 100, read_only=saved)

    def producer(self, *offsets, interrupted=False):
        meta = {"csv": "data.csv", "speed": 1, "sent": 0, "received": 0}
        producer = ProducerRun(self.root, RUN, "unused", meta)
        for offset in offsets:
            producer.offered(1000)
            producer.acknowledged(1001, offset)
        if interrupted:
            producer.update("interrupted")
        else:
            producer.producer_finished()
        return meta

    def view(self, name):
        return insights(self.stream, {"view": [name]})

    def test_equal_totals_with_different_offsets_cannot_close(self):
        meta = self.producer(0)
        self.stream._ingest(self.db, [message("transactions", 0), message("dlq", 1)])
        self.stream._finish(self.db, None, meta)
        self.assertFalse(self.report.exists())
        self.assertEqual(self.stream.snapshot()["phase"], "draining")
        ops = self.view("operations")["counts"]
        audit = self.view("audit")["counts"]
        self.assertEqual((ops["awaiting_decision"], ops["outcomes_first"], ops["dlq"]), (1, 1, 0))
        self.assertEqual((audit["unresolved"], audit["outcomes_first"], audit["dlq"]), (1, 1, 0))
        self.assertEqual(self.view("operations")["reasons"], {})
        self.assertEqual(self.stream.snapshot()["dlq_reasons"], {})
        self.assertEqual(self.stream.snapshot()["stats"]["matched_dlq"], 0)

    def test_gaps_and_outcome_first_can_close_after_restart(self):
        meta = self.producer(3, 7)
        self.stream._ingest(self.db, [message("decisions", 7), message("dlq", 3)])
        self.stream._finish(self.db, None, meta)
        self.assertFalse(self.report.exists())
        stream = self.monitor()
        with closing(stream.connect()) as db:
            stream._ingest(db, [message("transactions", 3), message("transactions", 7)])
            stream._finish(db, None, meta)
            self.assertEqual(stream.snapshot()["phase"], "complete")
            before = self.report.stat().st_mtime_ns
            stream._finish(db, None, meta)
            self.assertEqual(self.report.stat().st_mtime_ns, before)
        result = json.loads(self.report.read_text())
        self.assertTrue(result["source_complete"])
        self.assertEqual(result["reconciliation"]["status"], "matched")
        self.assertEqual(result["reconciliation"]["counts"], self.view("audit")["counts"])

    def test_same_size_wrong_ack_set(self):
        meta = self.producer(10)
        self.stream._ingest(self.db, [message("transactions", 11), message("dlq", 11)])
        self.stream._finish(self.db, None, meta)
        self.assertFalse(self.report.exists())
        result = self.stream.snapshot()["reconciliation"]
        self.assertEqual(result["status"], "mismatch")
        self.assertEqual(result["ack_only"], {"count": 1, "sample": [10]})
        self.assertEqual(result["source_only"], {"count": 1, "sample": [11]})
        self.assertEqual(self.view("audit")["reconciliation"], result)
        with self.assertRaisesRegex(ValueError, "offset ACK"):
            live_ops.report()

    def test_sent_count_must_match_ack_count(self):
        meta = self.producer(0)
        meta["sent"] = 2
        self.stream._ingest(self.db, [message("transactions", 0), message("dlq", 0)])
        self.stream._finish(self.db, None, meta)
        self.assertFalse(self.report.exists())

    def test_missing_timestamp_is_still_an_input(self):
        meta = self.producer(0)
        source = message("transactions", 0, timestamp=-1)
        source.value.return_value = b"{"
        bad = message("dlq", 0)
        bad.value.return_value = json.dumps({**fixture.diagnostic(0,b"{"), "reason_code":"INVALID_TRANSACTION_IDENTITY"}).encode()
        self.stream._ingest(self.db, [source, bad])
        self.stream._finish(self.db, None, meta)
        result = json.loads(self.report.read_text())
        self.assertIsNone(result["kafka_accept_span_s"])
        self.assertEqual(self.view("audit")["counts"]["received"], 1)
        self.assertEqual(self.view("quality")["receipt"]["observed"], 1)
        self.assertEqual(self.view("operations")["counts"]["outcomes_first"], 0)

    def test_storage_requires_history_and_successful_write(self):
        meta = self.producer(0)
        self.stream = self.monitor(port=1)
        store = Mock()
        self.stream._ingest(self.db, [message("transactions", 0), message("decisions", 0)])
        self.stream._persist(self.db, store)
        store.record_many.assert_not_called()
        self.stream._finish(self.db, store, meta)
        self.assertFalse(self.report.exists())
        self.assertEqual(self.view("operations")["counts"]["awaiting_storage"], 1)
        self.stream._ingest(self.db, [message("history", 0)])
        store.record_many.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            self.stream._persist(self.db, store)
        self.stream._finish(self.db, store, meta)
        self.assertFalse(self.report.exists())
        store.record_many.side_effect = None
        self.stream._persist(self.db, store)
        self.stream._finish(self.db, store, meta)
        self.assertTrue(self.report.exists())

    def test_interruption_preserves_partial_status(self):
        meta = self.producer(5, interrupted=True)
        self.stream._ingest(self.db, [message("transactions", 5), message("dlq", 5)])
        self.stream._finish(self.db, None, meta)
        self.assertFalse(json.loads(self.report.read_text())["source_complete"])
        self.assertEqual(self.monitor().snapshot()["phase"], "interrupted")
        self.assertEqual(self.monitor(saved=True).snapshot()["phase"], "stored")
        with redirect_stderr(StringIO()) as warn, redirect_stdout(StringIO()) as output:
            live_ops.report()
        self.assertIn("dừng giữa phiên", warn.getvalue())
        self.assertFalse(json.loads(output.getvalue())["source_complete"])

    def test_no_ack_evidence_no_completion(self):
        meta = {"csv": "fixture", "speed": 1, "sent": 1, "received": 1, "state": "sent"}
        self.stream._ingest(self.db, [message("transactions", 0), message("dlq", 0)])
        self.stream._finish(self.db, None, meta)
        self.assertFalse(self.report.exists())
        self.assertEqual(self.stream.snapshot()["reconciliation"]["status"], "unverified")

    def test_reject_different_partition_or_run(self):
        for source in (message("transactions", 0, partition=1), message("transactions", 0)):
            if source.partition() == 0:
                source.topic.return_value = "p3.other.transactions"
            with self.assertRaises(ValueError):
                self.stream._ingest(self.db, [source])
        self.assertEqual(self.db.execute("SELECT count(*) FROM cursors").fetchone()[0], 0)

    def test_unmatched_history_prevents_close(self):
        meta = self.producer(0)
        self.stream._ingest(self.db, [message("transactions", 0), message("dlq", 0), message("history", 1)])
        self.stream._finish(self.db, None, meta)
        self.assertFalse(self.report.exists())
        self.assertEqual(self.view("audit")["counts"]["history_first"], 1)

    def test_recheck_after_waiting_in_same_monitor(self):
        meta = self.producer(6)
        self.stream._ingest(self.db, [message("dlq", 6)])
        self.stream._finish(self.db, None, meta)
        self.assertEqual(self.stream.snapshot()["reconciliation"]["status"], "waiting")
        self.stream._ingest(self.db, [message("transactions", 6)])
        self.stream._finish(self.db, None, meta)
        self.assertEqual(self.stream.snapshot()["phase"], "complete")
        self.assertEqual(self.view("audit")["counts"]["dlq"], 1)

    def test_ledger_is_unique_across_batches_and_requires_a_final_seal(self):
        meta = self.producer(*range(BATCH_SIZE + 1))
        with closing(sqlite3.connect(self.root / ACK_FILE)) as ledger:
            self.assertEqual(ledger.execute("SELECT count(*) FROM acks").fetchone()[0], BATCH_SIZE + 1)
            self.assertEqual(ledger.execute("SELECT * FROM seal").fetchone(), (meta["ack_id"], RUN, TOPIC, 0))
            with self.assertRaises(sqlite3.IntegrityError):
                ledger.execute("INSERT INTO acks(offset) VALUES(0)")
            ledger.rollback()
            with ledger:
                ledger.execute("DELETE FROM seal")
        self.stream._finish(self.db, None, meta)
        self.assertFalse(self.report.exists())
        self.assertEqual(self.stream.snapshot()["reconciliation"]["status"], "unverified")

    def test_wrong_attempt_corrupt_and_missing_file_never_pass(self):
        meta = self.producer(0)
        self.stream._ingest(self.db, [message("transactions", 0), message("dlq", 0)])
        self.stream._finish(self.db, None, {**meta, "ack_id": "different"})
        self.assertFalse(self.report.exists())
        path = self.root / ACK_FILE
        path.rename(self.root / "saved.sqlite")
        self.stream._finish(self.db, None, meta)
        self.assertFalse(path.exists())
        self.assertFalse(self.report.exists())
        path.write_bytes(b"invalid")
        self.stream._finish(self.db, None, meta)
        self.assertFalse(self.report.exists())
        self.assertEqual(self.stream.snapshot()["reconciliation"]["status"], "unverified")

    def test_actual_delivery_callback_rejects_wrong_partition(self):
        meta = {"csv": "data.csv", "speed": 1, "sent": 0, "received": 0}
        producer = ProducerRun(self.root, RUN, "unused", meta)
        broker = Mock()
        broker.list_topics.return_value.topics = {TOPIC: SimpleNamespace(error=None, partitions=[0])}
        broker.produce.side_effect = lambda topic, **kwargs: kwargs["on_delivery"](
            None, message("transactions", 3, partition=1))
        module = SimpleNamespace(Producer=lambda conf: broker)
        with patch.dict(sys.modules, {"confluent_kafka": module}), self.assertRaisesRegex(RuntimeError, "ACK"):
            publish(producer, [(0, "key", {})])
        self.assertEqual(meta["received"], 0)

    def test_publish_through_monitor_with_noncontiguous_offsets(self):
        meta = {"csv": "data.csv", "speed": 1, "sent": 0, "received": 0}
        producer = ProducerRun(self.root, RUN, "unused", meta)
        offsets = iter((4, 9))
        records = []

        def deliver(topic, *, value, on_delivery, **kwargs):
            offset = next(offsets)
            source = message("transactions", offset)
            source.value.return_value = value
            on_delivery(None, source)
            records.extend([message("decisions", offset), source])

        broker = Mock()
        broker.list_topics.return_value.topics = {TOPIC: SimpleNamespace(error=None, partitions=[0])}
        broker.produce.side_effect = deliver
        broker.__len__ = Mock(return_value=0)
        consumer = Mock()
        consumer.list_topics.return_value.topics = {
            f"p3.{RUN}.{name}": SimpleNamespace(error=None, partitions={0: None})
            for name in ("transactions","decisions","dlq")}
        consumer.assignment.return_value = [SimpleNamespace(topic=TOPIC)]
        consumer.get_watermark_offsets.return_value = (0, 10)
        consumer.position.return_value = [SimpleNamespace(topic=TOPIC, offset=10)]

        def consume(**kwargs):
            if not records:
                self.stream.cancel.set()
                return []
            return [records.pop(0)]

        consumer.consume.side_effect = consume
        module = SimpleNamespace(Producer=lambda conf: broker, Consumer=lambda conf: consumer,
                                 TopicPartition=lambda *args: args, OFFSET_BEGINNING=-2)
        with patch.dict(sys.modules, {"confluent_kafka": module}):
            publish(producer, [(0, str(i), fixture.transaction(i)) for i in (4, 9)])
            self.stream._observe()
        consumer.close.assert_called_once()
        self.assertEqual(self.stream.snapshot()["phase"], "complete")
        with redirect_stderr(StringIO()) as warn, redirect_stdout(StringIO()) as output:
            live_ops.report()
        self.assertEqual(warn.getvalue(), "")
        self.assertEqual(json.loads(output.getvalue())["reconciliation"]["counts"]["received"], 2)

    def test_count_mismatch_lists_missing_acknowledged_sources(self):
        meta = self.producer(1, 5, 7)
        self.stream._ingest(self.db, [message("transactions", 1), message("dlq", 1)])
        self.stream._finish(self.db, None, meta)
        self.assertFalse(self.report.exists())
        diff = self.stream.snapshot()["reconciliation"]
        self.assertEqual(diff["ack_only"], {"count": 2, "sample": [5, 7]})
        self.assertEqual(diff["source_only"]["count"], 0)

    def test_redelivery_crosses_restart_and_does_not_change_report(self):
        meta = self.producer(3)
        a = message("transactions", 3)
        b = message("decisions", 3)
        self.stream._ingest(self.db, [b, b, a, a, a])
        self.stream._finish(self.db, None, meta)
        original = self.report.read_bytes()
        b.offset.return_value = 81
        b.value.return_value = json.dumps(dict(fixture.decision(3), decided_at_ms=5000, attempts=2)).encode()
        other = self.monitor()
        other._ingest(self.db, [a, b])
        self.assertEqual(self.report.read_bytes(), original)
        self.assertEqual(self.db.execute("SELECT count(*) FROM alerts").fetchone()[0], 1)
        self.assertEqual(self.view("audit")["counts"]["received"], 1)
        b.value.return_value = json.dumps(fixture.decision(3, .9)).encode()
        b.offset.return_value = 82
        other._ingest(self.db, [b, message("dlq", 3)])
        other._finish(self.db, None, meta)
        self.assertFalse(self.report.exists())
        self.assertEqual(next(self.root.glob("report.*.json")).read_bytes(), original)
        self.assertEqual(other.snapshot()["stats"]["quarantined"], 2)
        self.assertEqual(self.db.execute("SELECT count(*) FROM alerts").fetchone()[0], 1)

    def test_malformed_outputs_are_quarantined_atomically(self):
        records = []
        cases = [b"{", b"[]", b'{"a":1,"a":2}', b'{"score":1e999}', b'{"a":"\\ud800"}',
                 json.dumps(dict(fixture.decision(9), source=None)).encode(),
                 json.dumps(dict(fixture.decision(9), event_id="x")).encode(),
                 json.dumps(dict(fixture.decision(9), reason_code={})).encode(),
                 json.dumps(dict(fixture.decision(9), model_version="wrong")).encode(),
                 json.dumps(dict(fixture.decision(9), schema_version="wrong")).encode(),
                 json.dumps(dict(fixture.decision(9), feature_vector_sha256="z"*64)).encode(),
                 json.dumps(dict(fixture.decision(9), source=dict(topic=TOPIC, offset=9, partition=2))).encode()]
        for pos, payload in enumerate(cases, 1):
            row = message("decisions",pos)
            row.value.return_value = payload
            records.append(row)
        batch = [message("transactions",0), message("decisions",0), *records,
                 message("decisions",30), message("transactions",30)]
        self.db.execute("CREATE TRIGGER fail BEFORE INSERT ON quarantine BEGIN SELECT RAISE(ABORT,'stop'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.stream._ingest(self.db, batch)
        self.assertEqual(self.db.execute("SELECT count(*) FROM cursors").fetchone()[0], 0)
        self.db.execute("DROP TRIGGER fail")
        self.stream._ingest(self.db, batch*2)
        self.assertEqual(self.view("audit")["counts"]["quarantined"], len(cases))
        self.assertEqual(self.view("audit")["counts"]["scored"], 2)
        self.assertEqual(self.db.execute("SELECT next_offset FROM cursors WHERE topic='decisions'").fetchone()[0],31)

    def test_output_before_source_uses_its_original_threshold_and_requires_identity(self):
        record = message("decisions", 1)
        record.value.return_value = json.dumps(fixture.decision(1,.5)).encode()
        self.stream._ingest(self.db, [record, message("decisions",2)])
        self.stream.set_threshold(.8)
        wrong = message("transactions",2)
        wrong.value.return_value = json.dumps(fixture.transaction(2,100)).encode()
        self.stream._ingest(self.db, [message("transactions",1),wrong])
        self.assertEqual(tuple(self.db.execute("SELECT offset,threshold FROM alerts").fetchone()),(1,.5))
        self.assertEqual(self.db.execute("SELECT reason FROM quarantine").fetchone()[0],"EVENT_MISMATCH")

    def test_staged_history_and_mature_review_ignore_retries(self):
        from p3.live_stream import put_state
        from p3.live_review import DAY
        stream = self.monitor(port=9042)
        witness = message("history",0)
        body = json.loads(witness.value())
        body["entity_proxy"] = "a"*64
        witness.value.return_value = json.dumps(body).encode()
        stream._ingest(self.db, [witness, message("decisions",0), message("transactions",0)])
        store = Mock()
        stream._persist(self.db,store)
        stream._ingest(self.db,[message("transactions",1)])
        with self.db:
            put_state(self.db,"event_clock",DAY+3601)
        stream._rank(self.db,store,False)
        store.write_ranking.assert_not_called()
        stream._ingest(self.db,[message("dlq",1)])
        store.write_ranking.side_effect = [RuntimeError("after external write"), None]
        with self.assertRaises(RuntimeError):
            stream._rank(self.db,store,False)
        restarted = self.monitor(port=9042)
        restarted._rank(self.db,store,False)
        restarted._rank(self.db,store,True)
        self.assertEqual(store.write_ranking.call_count,2)
        self.assertEqual(store.write_ranking.call_args_list[0],store.write_ranking.call_args_list[1])
        with self.db:
            self.db.execute("INSERT INTO truth VALUES (?,42,1)",(fixture.transaction(0)["event_id"],))
        self.assertFalse(restarted._feedback(self.db,store,2*DAY-1))
        self.assertTrue(restarted._feedback(self.db,store,2*DAY))
        self.assertFalse(restarted._feedback(self.db,store,2*DAY+1))
        self.assertIsNone(self.db.execute("SELECT verification_label FROM events WHERE offset=0").fetchone()[0])

    def test_producer_drains_acks_on_reader_error(self):
        producer = ProducerRun(self.root, RUN, "unused", dict(csv="file",speed=1,sent=0,received=0))
        pending = []
        broker = Mock()
        broker.list_topics.return_value.topics = {TOPIC:SimpleNamespace(error=None,partitions=[0])}
        broker.produce.side_effect = lambda *a, **kw: pending.append(kw["on_delivery"])
        broker.__len__ = Mock(side_effect=lambda:len(pending))
        def poll(timeout):
            if timeout and pending:
                pending.pop(0)(None, message("transactions",0))
        broker.poll.side_effect = poll
        def rows():
            yield 0, "id", {}
            raise ValueError("invalid CSV")
        with patch.dict(sys.modules,confluent_kafka=SimpleNamespace(Producer=lambda *_:broker)):
            with self.assertRaisesRegex(ValueError,"invalid CSV"):
                publish(producer,rows())
        producer.update("error","invalid CSV")
        self.assertEqual((producer.meta["sent"],producer.meta["received"],producer.meta["unknown"]),(1,1,0))
        self.assertFalse(self.report.exists())

    def test_timing_missing_legacy_fields_skew_and_stages(self):
        from p3.load_profile import timing
        meta = self.producer(0,1)
        decision = message("decisions",0)
        decision.value.return_value = json.dumps(dict(fixture.decision(0), intake_at_ms=1005,
                                                     rpc_started_at_ms=1021, timing_version=1)).encode()
        self.stream._ingest(self.db,[message("transactions",0),message("transactions",1),decision,message("decisions",1)])
        with self.db:
            self.db.execute("UPDATE events SET commit_seen_ms=1040, stored_ms=1080 WHERE offset=0")
            self.db.execute("UPDATE events SET commit_seen_ms=900 WHERE offset=1")
        report = timing(self.db,self.root)
        metrics = report["latency_ms"]["SCORED"]
        for stage, value in [("rpc",9),("flink",25),("pre_rpc",16),("ack_to_observed",39),
                             ("decided_to_observed",10),("ack_to_stored",79),("observed_to_stored",40)]:
            self.assertEqual((metrics[stage]["samples"],metrics[stage]["p95"]),(1,value))
        self.assertEqual(report["negative_intervals"]["ack_to_observed"],1)
        self.assertEqual(report["missing_intervals"]["SCORED.rpc"],1)
        self.assertTrue(meta["ack_id"])

    def test_real_lock_saved_mode_health_and_wrong_session(self):
        import fcntl
        from io import BytesIO
        project = SimpleNamespace(run=RUN,settings={"run_id":RUN,"ports":{"P3_LIVE_PORT":8765}},model=POLICY)
        health = dict(run_id=RUN,mode="live",worker_alive=True,ready=True,session_id=self.stream.session_id,
                      model_hash=POLICY["manifest_hash"])
        with patch.object(live_ops,"urlopen",side_effect=lambda *a,**kw:BytesIO(json.dumps(health).encode())):
            self.assertTrue(live_ops.monitor_ready(project))
            self.assertFalse(live_ops.monitor_ready(project,True))
            health["worker_alive"] = False
            self.assertFalse(live_ops.monitor_ready(project))
            health["mode"] = "saved"
            self.assertTrue(live_ops.monitor_ready(project,True))
            health["session_id"] = "another"
            self.assertFalse(live_ops.monitor_ready(project,True))
        with (self.root.parent/"monitor.lock").open("a") as f:
            fcntl.flock(f.fileno(),fcntl.LOCK_EX)
            with self.assertRaisesRegex(ValueError,"Monitor live"):
                live_ops.ensure_monitor(project,saved=True)

    def test_cancel_preflight_blocks_unknown_job_and_missing_checkpoint(self):
        project = Mock(run=RUN)
        project.active_jobs.return_value = [{"jid":"a"*32}]
        project.flink.return_value = {"latest":{}}
        self.producer(1)
        with self.assertRaises(ValueError):
            live_ops.cancel_existing(project,{"id":"b"*32})
        with self.assertRaises(ValueError):
            live_ops.cancel_existing(project,{"id":"a"*32})
        self.assertFalse(any("PATCH" in c.args for c in project.flink.call_args_list))

    def test_changed_label_source_does_not_restart_worker_or_publish_metrics(self):
        from p3.live_review import label_digest
        source = self.root/"labels.parquet"
        source.write_bytes(b"initial")
        (self.root/"producer.json").write_text(json.dumps({"labels":str(source),"labels_sha256":label_digest(source)}))
        source.write_bytes(b"new invalid file")
        self.assertFalse(self.stream._review(self.db,None,source))
        self.assertIn("thay đổi",self.stream.review_error)
        restored = self.monitor()
        self.assertEqual(restored.review_error,self.stream.review_error)
        self.assertFalse(restored.snapshot()["verification"]["enabled"])

    def test_old_report_rejected_when_producer_changes(self):
        meta = self.producer(0)
        self.stream._ingest(self.db,[message("transactions",0),message("decisions",0)])
        self.stream._finish(self.db,None,meta)
        (self.root/"producer.json").write_text(json.dumps(dict(meta,ack_id="other")))
        self.assertFalse(self.stream.snapshot()["phase"]=="complete")
        with self.assertRaisesRegex(ValueError,"đã cũ"):
            live_ops.report()

    def make_legacy_copy(self):
        # Simulate the previous on-disk schema on a separate file, with no source_seen flag.
        legacy = self.root / "v2"
        legacy.mkdir()
        with closing(sqlite3.connect(legacy / "monitor.sqlite")) as db:
            self.db.backup(db)
            db.executescript("""
                DROP INDEX events_unresolved;
                DROP INDEX events_unmatched;
                DROP INDEX events_awaiting_storage;
                ALTER TABLE events DROP COLUMN source_seen;
                CREATE INDEX events_storage ON events(offset) WHERE stored=0 AND status='SCORED';
                PRAGMA user_version=2;
            """)
        return legacy

    def test_saved_v2_is_readable_but_never_recertified(self):
        self.stream._ingest(self.db, [message("transactions", 0), message("dlq", 0)])
        legacy = self.make_legacy_copy()
        path = legacy / "monitor.sqlite"
        before = path.read_bytes()
        (legacy / "report.json").write_text('{"source_complete":true}')
        saved = LiveStream(legacy, RUN, "unused", None, 100, read_only=True)
        self.assertEqual(saved.snapshot()["phase"], "stored")
        result = insights(saved, {"view": ["audit"]})
        self.assertEqual(result["counts"]["received"], 1)
        self.assertEqual(result["reconciliation"]["status"], "unverified")
        with self.assertRaisesRegex(ValueError, "view-saved"):
            LiveStream(legacy, RUN, "unused", None, 100)
        self.assertEqual(path.read_bytes(), before)
        with patch.object(live_ops, "RUNTIME", self.root), patch.object(live_ops, "settings", return_value={"run_id": "v2"}):
            with redirect_stderr(StringIO()) as warn, redirect_stdout(StringIO()) as output:
                live_ops.report()
        self.assertIn("chưa xác minh", warn.getvalue())
        self.assertEqual(output.getvalue(), (legacy / "report.json").read_text())

    def test_empty_v2_can_start_a_new_replay(self):
        legacy = self.make_legacy_copy()
        stream = LiveStream(legacy, RUN, "unused", None, 100)
        with closing(stream.connect()) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 4)
            stream._ingest(db, [message("transactions", 0)])
            self.assertEqual(insights(stream, {"view": ["audit"]})["counts"]["unresolved"], 1)
