"""Project committed Kafka records into the local dashboard index and Cassandra."""

from collections import Counter
from contextlib import closing
import json
from math import ceil, isfinite
from pathlib import Path
import sqlite3
from threading import Event, Thread
from time import monotonic, time_ns
from uuid import uuid4

from p3 import live_evidence as evidence, review_policy
from p3.csv_replay import MAX_DT, REPLAY_EPOCH_MS, replay_control
from p3.live_explore import TRANSACTION_ROWS, hourly_intake, status_condition
from p3.live_model import scoring_model
from p3.live_reconciliation import pending_counts, reconcile
from p3.load_profile import timing
from p3.live_review import DAY, DELAY_DAYS, SOURCE, disclose, due_labels, index_labels, scope, replay_groups, label_digest

PAGE_SIZE = 100
SCHEMA = """
BEGIN;
CREATE TABLE IF NOT EXISTS events (
    offset INTEGER PRIMARY KEY,
    source_seen INTEGER NOT NULL DEFAULT 0 CHECK(source_seen IN (0,1)),
    event_id TEXT,
    transaction_id INTEGER,
    transaction_dt INTEGER,
    event_time_ms INTEGER,
    day INTEGER,
    amount REAL,
    product TEXT,
    kafka_ms INTEGER,
    input_json TEXT,
    history_json TEXT,
    decision_json TEXT,
    proxy TEXT,
    status TEXT,
    score REAL,
    model_version TEXT,
    decision_ms INTEGER,
    commit_seen_ms INTEGER,
    stored_ms INTEGER,
    duration_ms INTEGER,
    reason TEXT,
    stored INTEGER NOT NULL DEFAULT 0,
    verification_checked INTEGER NOT NULL DEFAULT 0 CHECK (verification_checked IN (0, 1)),
    verification_label INTEGER,
    verification_dt INTEGER
);
CREATE INDEX IF NOT EXISTS events_transaction ON events(transaction_id, offset DESC);
CREATE INDEX IF NOT EXISTS events_timed_intake ON events(transaction_dt, event_time_ms) WHERE event_time_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS events_kafka_time ON events(kafka_ms) WHERE kafka_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS events_commit_time ON events(commit_seen_ms) WHERE commit_seen_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS events_stored_time ON events(stored_ms) WHERE stored_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS events_day_offset ON events(day, offset);
CREATE INDEX IF NOT EXISTS events_status ON events(status, offset DESC);
CREATE INDEX IF NOT EXISTS events_awaiting_storage ON events(source_seen,status,stored) WHERE stored=0 AND status='SCORED';
CREATE INDEX IF NOT EXISTS events_unresolved ON events(source_seen,status) WHERE source_seen=1 AND status IS NULL;
CREATE INDEX IF NOT EXISTS events_unmatched ON events(offset, status, stored) WHERE source_seen=0;
CREATE INDEX IF NOT EXISTS events_ranks ON events(day, proxy, score DESC, event_id) WHERE stored=1 AND proxy IS NOT NULL;
CREATE INDEX IF NOT EXISTS events_review ON events(transaction_dt) WHERE stored=1 AND verification_checked=0;
CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    offset INTEGER UNIQUE NOT NULL,
    threshold REAL NOT NULL,
    score REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS truth (
    event_id TEXT PRIMARY KEY, dt INTEGER NOT NULL, label INTEGER NOT NULL CHECK (label IN (0, 1))
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS threshold_changes (
    id INTEGER PRIMARY KEY,
    changed_at_ms INTEGER NOT NULL,
    prior REAL NOT NULL,
    applied REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS cursors (topic TEXT PRIMARY KEY, next_offset INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS dirty_rankings (day INTEGER PRIMARY KEY);
""" + evidence.SCHEMA + """
PRAGMA user_version=4;
COMMIT;
"""


def now_ms():
    return time_ns() // 1_000_000


def risk_threshold(value):
    if type(value) not in (int, float) or not isfinite(value) or not 0 <= value <= 1:
        raise ValueError("Ngưỡng cảnh báo phải nằm trong khoảng 0 đến 1.")
    return float(value)


def get_state(db, key, default=None):
    row = db.execute("SELECT value FROM state WHERE key=?", (key,)).fetchone()
    return json.loads(row[0]) if row else default


def put_state(db, key, value):
    db.execute("INSERT OR REPLACE INTO state VALUES (?, ?)", (key, json.dumps(value)))


def increment(db, key, changes):
    if changes:
        tally = Counter(get_state(db, key, {}))
        tally.update(changes)
        put_state(db, key, tally)


def matched_reasons(db, waiting):
    reasons = Counter(get_state(db, "dlq_reasons", {}))
    if waiting["unmatched_dlq"]:
        for reason, count in db.execute("""
            SELECT reason, count(*) FROM events WHERE source_seen=0 AND status='DLQ' GROUP BY reason
        """):
            reasons[reason or "UNKNOWN"] -= count
    return dict(+reasons)


def latency_summary(rows):
    series = {"flink_b2": [], "kafka_to_commit": [], "kafka_to_cassandra": []}
    for duration, commit, stored in rows:
        for values, value in zip(series.values(), (duration, commit, stored), strict=True):
            if value is not None and value >= 0:
                values.append(value)
    result = {}
    for name, values in series.items():
        if values:
            values.sort()
            result[name] = {f"p{p}": values[ceil(p * len(values) / 100) - 1] for p in (50, 95, 99)}
            result[name]["samples"] = len(values)
        else:
            result[name] = None
    return result


LATENCY_SQL = """
SELECT duration_ms, commit_seen_ms-kafka_ms, stored_ms-kafka_ms
FROM events WHERE status='SCORED' AND kafka_ms IS NOT NULL
"""


class LiveStream:
    def __init__(self, run, run_id, broker, cassandra_port, review_budget, *, read_only=False):
        self.run = run
        self.run_id = run_id
        self.prefix = "p3." + run_id
        self.broker = broker
        self.cassandra_port = cassandra_port
        self.review_budget = review_budget
        self.index = run / "monitor.sqlite"
        self.read_only = read_only
        self.control_file = run / "replay-control.json"
        self.cancel = Event()
        self.ready = Event()
        self.error = None
        self.review_error = None
        self._last_attempt = None
        self._labels_stat = None
        selected = scoring_model() if not read_only else None
        existing = self.index.is_file()
        if self.read_only and not existing:
            raise ValueError("Chưa có dữ liệu giao dịch đã lưu cho phiên này.")
        with closing(self.connect()) as db:
            if existing and db.execute("SELECT 1 FROM sqlite_master WHERE name='events'").fetchone():
                version = db.execute("PRAGMA user_version").fetchone()[0]
                if version in (2, 3) and not self.read_only:
                    if db.execute("SELECT 1 FROM events LIMIT 1").fetchone() or self.producer():
                        raise ValueError("Phiên cũ thiếu bằng chứng ACK. Dùng make view-saved để tra cứu.")
                    if version == 2:
                        db.executescript("BEGIN IMMEDIATE; ALTER TABLE events ADD COLUMN source_seen INTEGER "
                                         "NOT NULL DEFAULT 0 CHECK(source_seen IN (0,1)); PRAGMA user_version=3; COMMIT;")
                elif version not in (2, 3, 4):
                    raise ValueError("Phiên có phiên bản cơ sở dữ liệu chưa được hỗ trợ.")
            if self.read_only:
                selected = get_state(db, "model_policy") or {"version":"unknown", "manifest_hash":None,
                                                            "threshold":get_state(db,"threshold",1.0)}
                self.session_id = get_state(db, "session_id")
                self.ready.set()
            else:
                db.execute("PRAGMA journal_mode=WAL")
                db.executescript(SCHEMA)
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    previous = get_state(db, "model_policy")
                    self.session_id = get_state(db, "session_id", uuid4().hex)
                    put_state(db, "session_id", self.session_id)
                    if previous is None and db.execute("SELECT 1 FROM events LIMIT 1").fetchone():
                        previous = scoring_model(baseline=True)
                    if previous and previous["manifest_hash"] != selected["manifest_hash"]:
                        if self.producer() or db.execute("SELECT 1 FROM events LIMIT 1").fetchone():
                            raise ValueError("Không thể đổi mô hình trong phiên đã có dữ liệu.")
                        prior = get_state(db, "threshold", previous["threshold"])
                        if prior != selected["threshold"]:
                            db.execute("INSERT INTO threshold_changes(changed_at_ms,prior,applied) VALUES (?,?,?)",
                                       (now_ms(), prior, selected["threshold"]))
                        put_state(db, "threshold", selected["threshold"])
                    put_state(db, "model_policy",
                              {key: selected[key] for key in ("version", "manifest_hash", "threshold", "protocol") if key in selected})
            self.review_error = get_state(db, "review_error")
        self.policy = selected
        self.model = selected["version"]
        self.bundle_hash = selected["manifest_hash"]
        self.default_threshold = risk_threshold(selected["threshold"])
        self.worker = Thread(target=self._run_worker, name="live-kafka-consumer", daemon=True)

    def connect(self):
        if self.read_only:
            db = sqlite3.connect(self.index.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version in (2, 3):
                db.executescript(evidence.SCHEMA.replace("CREATE TABLE", "CREATE TEMP TABLE"))
            elif not db.execute("SELECT 1 FROM sqlite_master WHERE name='daily_reviews'").fetchone():
                db.executescript(evidence.REVIEW_SCHEMA.replace("CREATE TABLE", "CREATE TEMP TABLE"))
            if version == 2:
                # v2 only recorded timestamps. Keep that approximation local to this reader.
                db.execute("CREATE TEMP VIEW events AS SELECT *, kafka_ms IS NOT NULL AS source_seen FROM main.events")
        else:
            db = sqlite3.connect(self.index, uri=True, timeout=5)
            db.execute("PRAGMA synchronous=FULL")
        db.row_factory = sqlite3.Row
        return db

    def producer(self):
        try:
            return json.loads((self.run / "producer.json").read_text())
        except FileNotFoundError:
            return {}

    @staticmethod
    def reconciliation(db):
        version = db.execute("PRAGMA user_version").fetchone()[0]
        if version == 3:
            return {"status":"unverified", "reason":"Phiên v3 chưa lưu dấu vết nội dung và xung đột."}
        if version < 4:
            return {"status": "unverified", "reason": "Phiên cũ chỉ có bộ đếm ACK. Số đầu vào dựa trên timestamp Kafka."}
        return get_state(db, "reconciliation", {"status": "pending"})

    def start(self):
        self.worker.start()

    def close(self):
        self.cancel.set()
        self.worker.join(timeout=12)

    def set_threshold(self, value):
        selected = risk_threshold(value)
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            prior = get_state(db, "threshold", self.default_threshold)
            if selected != prior:
                db.execute("INSERT INTO threshold_changes(changed_at_ms,prior,applied) VALUES (?,?,?)",
                           (now_ms(), prior, selected))
                put_state(db, "threshold", selected)
        return selected

    def _project(self, db, topic, offset, body, threshold, observed, tally, reasons):
        if not evidence.match_source(db, offset, body):
            return False
        raw = json.dumps(body, separators=(",", ":"), allow_nan=False)
        if topic == "history":
            db.execute("""UPDATE events SET history_json=?, proxy=? WHERE offset=? AND stored=0
                          AND (status IS NULL OR status='SCORED')""", (raw, body.get("entity_proxy"), offset))
        elif self._outcome(db, topic, offset, body, raw, observed):
            if topic == "decisions":
                tally["scored"] += 1
                if body["score"] >= threshold:
                    db.execute("INSERT INTO alerts(offset,threshold,score) VALUES(?,?,?)",
                               (offset, threshold, body["score"]))
                    tally["alerts"] += 1
                if not self.cassandra_port:
                    tally["stored"] += 1
            else:
                tally["dlq"] += 1
                reasons[body.get("reason_code") or ", ".join(body.get("reason_codes", [])) or "UNKNOWN"] += 1
        return True

    def _ingest(self, db, messages):
        tally, reasons = Counter(), Counter()
        changed = False
        with db:
            db.execute("BEGIN IMMEDIATE")
            threshold = get_state(db, "threshold", self.default_threshold)
            clock = get_state(db, "event_clock")
            for message in messages:
                if message.error():
                    raise RuntimeError(f"Không đọc được Kafka: {message.error()}")
                topic = message.topic().rsplit(".", 1)[-1]
                pos = message.offset()
                if (topic not in {"transactions", "history", "decisions", "dlq"}
                        or message.topic() != self.prefix + "." + topic or message.partition() != 0
                        or not evidence.integer(pos)):
                    raise ValueError("Tọa độ bản tin Kafka không khớp phiên.")
                db.execute("INSERT INTO cursors VALUES (?, ?) ON CONFLICT(topic) DO UPDATE SET "
                           "next_offset=max(cursors.next_offset,excluded.next_offset)", (topic, pos + 1))
                payload = message.value() or b""
                observed = now_ms()
                if topic == "transactions":
                    offset, kind, fingerprint = pos, "source", evidence.digest(payload)
                    try:
                        body = evidence.load_record(payload)
                    except (ValueError, TypeError, RecursionError):
                        body = {}
                else:
                    try:
                        body = evidence.load_record(payload)
                        offset, kind, fingerprint = evidence.output_contract(topic, body, self.run_id, self.policy)
                    except (ValueError, TypeError, OverflowError, RecursionError) as exc:
                        reason = str(exc) if type(exc) is ValueError and str(exc).isupper() else "INVALID_OUTPUT"
                        changed |= bool(evidence.quarantine(db, topic, 0, pos, evidence.digest(payload), reason))
                        continue
                prior = db.execute("SELECT fingerprint FROM evidence WHERE offset=? AND kind=?", (offset, kind)).fetchone()
                if prior:
                    if prior[0] != fingerprint:
                        changed |= bool(evidence.quarantine(db, topic, 0, pos, fingerprint, kind.upper()+"_CONFLICT", offset))
                    continue
                changed = True
                db.execute("INSERT INTO evidence VALUES (?,?,?,?,?,NULL,?,?)",
                           (offset, kind, fingerprint, topic, pos, threshold, observed))
                if kind == "source":
                    dt = self._input(db, offset, message.timestamp()[1], body)
                    if dt is not None and (clock is None or dt > clock):
                        if clock is None:
                            put_state(db, "first_event_clock", dt)
                        clock = dt
                    tally["input_seen"] += 1
                    pending = db.execute("SELECT * FROM evidence WHERE offset=? AND pending IS NOT NULL",
                                         (offset,)).fetchall()
                    for record in pending:
                        try:
                            self._project(db, record["topic"], offset, json.loads(record["pending"]),
                                          record["threshold"], record["observed"], tally, reasons)
                        except ValueError as exc:
                            evidence.quarantine(db, record["topic"], 0, record["output_offset"],
                                                record["fingerprint"], str(exc), offset)
                    if pending:
                        db.execute("UPDATE evidence SET pending=NULL WHERE offset=?", (offset,))
                else:
                    try:
                        if not self._project(db, topic, offset, body, threshold, observed, tally, reasons):
                            db.execute("UPDATE evidence SET pending=? WHERE offset=? AND kind=?",
                                       (json.dumps(body), offset, kind))
                    except ValueError as exc:
                        evidence.quarantine(db, topic, 0, pos, fingerprint, str(exc), offset)
            if clock is not None:
                put_state(db, "event_clock", clock)
            increment(db, "totals", tally)
            if tally:
                waiting = pending_counts(db)
                pending = waiting["unresolved"] + waiting["awaiting_storage"]
                peak = get_state(db, "peak_pending", 0)
                if pending > peak:
                    put_state(db, "peak_pending", pending)
            increment(db, "dlq_reasons", reasons)
            if changed:
                put_state(db, "revision", get_state(db, "revision", 0) + 1)
                put_state(db, "reconciliation", {"status": "pending"})
        if changed:
            self._archive_stale(db)

    def _archive_stale(self, db):
        path = self.run / "report.json"
        if path.is_file() and self.reconciliation(db)["status"] != "matched":
            previous = json.loads(path.read_text())
            path.replace(self.run / f"report.{previous.get('revision', 0)}.json")

    def _input(self, db, offset, time_ms, event):
        attrs = event.get("attributes")
        attrs = attrs if isinstance(attrs, dict) else {}
        amount = attrs.get("TransactionAmt")
        product = attrs.get("ProductCD")
        dt = event.get("transaction_dt")
        dt = dt if type(dt) is int and 0 <= dt <= MAX_DT else None
        event_time = event.get("event_time_ms")
        event_time = event_time if type(event_time) is int and 0 <= event_time <= 253_402_300_799_999 else None
        transaction_id = event.get("transaction_id")
        event_id = event.get("event_id")
        db.execute("""
            INSERT INTO events (offset, event_id, transaction_id, transaction_dt, event_time_ms,
                day, amount, product, kafka_ms, input_json, source_seen)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
            ON CONFLICT(offset) DO UPDATE SET
                source_seen=1,
                event_id=COALESCE(excluded.event_id, events.event_id), transaction_id=excluded.transaction_id,
                transaction_dt=excluded.transaction_dt, event_time_ms=excluded.event_time_ms,
                day=excluded.day, amount=excluded.amount, product=excluded.product, kafka_ms=excluded.kafka_ms,
                input_json=CASE WHEN events.status='DLQ' OR events.stored=1 THEN NULL ELSE excluded.input_json END
        """, (offset, event_id if isinstance(event_id, str) else None,
              transaction_id if type(transaction_id) is int and 0 < transaction_id < 2**63 else None,
              dt, event_time, dt // DAY if dt is not None else None,
              amount if type(amount) in (int, float) and abs(amount) <= 3.4028234663852886e38 and amount >= 0 else None,
              product if isinstance(product, str) else None, time_ms if type(time_ms) is int and time_ms >= 0 else None,
              json.dumps(event, ensure_ascii=False, separators=(",", ":")) if self.cassandra_port else None))
        return evidence.clock_time(event, self.run_id)

    def _outcome(self, db, topic, offset, body, raw, observed):
        if topic == "decisions" and body.get("decision_status") != "SCORED":
            raise ValueError("Nhận quyết định chưa chấm điểm trên topic kết quả; kiểm tra cấu hình DLQ của Flink.")
        status = "SCORED" if topic == "decisions" else "DLQ"
        reason = body.get("reason_code") or ", ".join(body.get("reason_codes", []))
        stored = int(status == "SCORED" and not self.cassandra_port)
        result = db.execute("""
            UPDATE events SET event_id=COALESCE(event_id, ?), status=?, score=?, reason=?,
                decision_json=?, model_version=?, decision_ms=?, commit_seen_ms=?, duration_ms=?, stored=?,
                input_json=CASE WHEN ?='DLQ' THEN NULL ELSE input_json END,
                history_json=CASE WHEN ?='DLQ' THEN NULL ELSE history_json END
            WHERE offset=? AND status IS NULL
        """, (body.get("event_id"), status, body.get("score"), reason,
              raw if self.cassandra_port and status == "SCORED" else None, body.get("model_version", self.model),
              body["decided_at_ms"], observed, body["decided_at_ms"] - body["received_at_ms"] if status == "SCORED" else None,
              stored, status, status, offset))
        if result.rowcount:
            intake = body.get("intake_at_ms")
            rpc = body.get("rpc_started_at_ms")
            db.execute("INSERT INTO processing VALUES(?,?,?,?,?)",
                       (offset, intake if evidence.integer(intake) else None, rpc if evidence.integer(rpc) else None,
                        body.get("decision_status", "DLQ"), body.get("attempts", 0) if evidence.integer(body.get("attempts")) else 0))
        return bool(result.rowcount)

    def _persist(self, db, store):
        rows = db.execute("""
            SELECT offset, day, event_id, event_time_ms, proxy, score, input_json, decision_json, history_json
            FROM events WHERE source_seen=1 AND stored=0 AND status='SCORED' AND input_json IS NOT NULL AND history_json IS NOT NULL
            ORDER BY offset LIMIT 128
        """).fetchall()
        if not rows:
            return
        store.record_many(self.run_id, rows)
        persisted_at = now_ms()
        with db:
            db.executemany("""
                UPDATE events SET stored=1, stored_ms=?, input_json=NULL, decision_json=NULL, history_json=NULL WHERE offset=?
            """, [(persisted_at, row["offset"]) for row in rows])
            db.executemany("INSERT OR IGNORE INTO dirty_rankings VALUES (?)", [(row["day"],) for row in rows])
            increment(db, "totals", {"stored": len(rows)})

    def _rank(self, db, store, closed):
        # A fresh clock alone is insufficient. A slow output partition can still change the ranking.
        clock = get_state(db, "event_clock", 0)
        days = db.execute("""
            SELECT DISTINCT day FROM events WHERE stored=1 AND day NOT IN (SELECT day FROM reviewed_days)
            AND (? OR (day+1)*? + ? <= ? OR day IN (SELECT day FROM dirty_rankings)) ORDER BY day
        """, (closed, DAY, review_policy.LATENESS, clock)).fetchall()
        for (day,) in days:
            if self.cancel.is_set():
                return
            due = closed or clock >= (day + 1) * DAY + review_policy.LATENESS
            if due and (db.execute("""
                SELECT 1 FROM events WHERE day=? AND (status IS NULL OR (status='SCORED' AND stored=0))
                LIMIT 1""", (day,)).fetchone() or db.execute(
                    "SELECT 1 FROM evidence WHERE pending IS NOT NULL LIMIT 1").fetchone()
                    or db.execute("SELECT 1 FROM quarantine LIMIT 1").fetchone()):
                continue
            ranking = review_policy.ranking_rows(db, day, self.review_budget)
            alerts = [{**dict(row), "rank": rank, "selection_policy": review_policy.POLICY,
                       "review_id": f"{self.run_id}/{day}/{row['entity_proxy']}/{review_policy.POLICY}"}
                      for rank, row in enumerate(ranking, 1)]
            # Cassandra overwrites by run/day. Retry after a crash before this SQLite commit is safe.
            store.write_ranking(self.run_id, day, due, alerts)
            with db:
                if due:
                    db.execute("INSERT INTO reviewed_days VALUES (?)", (day,))
                    db.executemany("""INSERT INTO daily_reviews
                        (day,proxy,event_id,review_id,rank,available) VALUES (?,?,?,?,?,?)""",
                        [(day, a["entity_proxy"], a["event_id"], a["review_id"], a["rank"], (day+2)*DAY)
                         for a in alerts])
                db.execute("DELETE FROM dirty_rankings WHERE day=?", (day,))

    def _feedback(self, db, store, clock):
        rows = db.execute("""
            SELECT r.*, t.label FROM daily_reviews r JOIN events e
            ON e.event_id=r.event_id AND e.day=r.day AND e.stored=1
            LEFT JOIN truth t ON t.event_id=r.event_id AND t.dt=e.transaction_dt
            WHERE r.released=0 AND r.available<=? ORDER BY r.available,r.rank LIMIT 128
        """, (clock,)).fetchall()
        for row in rows:
            if row["label"] is not None:
                store.release_label(self.run_id, "review-feedback", row["available"], row["event_id"],
                                    row["label"], row["review_id"])
        with db:
            db.executemany("UPDATE daily_reviews SET released=? WHERE day=? AND proxy=?",
                           [(1 if r["label"] is not None else -1, r["day"], r["proxy"]) for r in rows])
        return bool(rows)

    def _review(self, db, store, source):
        if not source or self.review_error:
            return False
        clock = get_state(db, "event_clock")
        try:
            stat = Path(source).stat()
            signature = (stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
            if signature != self._labels_stat:
                expected = self.producer().get("labels_sha256")
                if expected and label_digest(source) != expected:
                    raise ValueError("Tệp nhãn đã thay đổi từ lúc bắt đầu phiên.")
                self._labels_stat = signature
            if clock is None or (clock < get_state(db, "first_event_clock") + DELAY_DAYS * DAY
                                 and not db.execute("SELECT 1 FROM daily_reviews WHERE released=0 AND available<=? LIMIT 1",
                                                    (clock,)).fetchone()):
                return False
            if not get_state(db, "labels_indexed"):
                index_labels(db, source, self.cancel, self.producer().get("labels_sha256"))
        except (OSError, ValueError, TypeError, KeyError, sqlite3.IntegrityError) as exc:
            self.review_error = f"Nguồn nhãn không hợp lệ. {exc}"
            with db:
                put_state(db, "review_error", self.review_error)
                put_state(db, "verification_before_error", get_state(db, "verification", {}))
                put_state(db, "verification", {})
                db.execute("""UPDATE events SET verification_label=NULL,verification_dt=NULL
                              WHERE verification_label IS NOT NULL""")
                put_state(db, "revision", get_state(db, "revision", 0) + 1)
                put_state(db, "reconciliation", {"status": "pending"})
            print(self.review_error, flush=True)
            return False
        if self.cancel.is_set():
            return False
        if store and self._feedback(db, store, clock):
            return True
        rows = due_labels(db, clock)
        if not rows:
            return False
        if store:
            store.release_many(self.run_id, SOURCE, [
                (row["transaction_dt"] + DELAY_DAYS * DAY, row["event_id"], row["label"])
                for row in rows if row["label"] is not None
            ])
        with db:
            increment(db, "verification", disclose(db, rows))
        return True

    def _run_worker(self):
        while not self.cancel.is_set():
            try:
                self._observe()
            except Exception as exc:
                self.ready.clear()
                reason = str(exc)
                if reason != self.error:
                    print(f"Lỗi theo dõi phiên {self.run_id}: {reason}", flush=True)
                self.error = reason
                self.cancel.wait(3)

    def _observe(self):
        from confluent_kafka import Consumer, OFFSET_BEGINNING, TopicPartition

        suffixes = ["transactions", "decisions", "dlq"]
        if self.cassandra_port:
            suffixes.append("history")
        consumer = Consumer({"bootstrap.servers": self.broker, "group.id": self.prefix + ".monitor",
                             "isolation.level": "read_committed", "enable.auto.commit": False,
                             "queued.max.messages.kbytes": 8192, "fetch.max.bytes": 1_048_576})
        store = None
        try:
            if self.cassandra_port:
                from p3.scarff_live import CassandraStore
                store = CassandraStore(self.cassandra_port)
            with closing(self.connect()) as db:
                self._last_attempt = None
                cursors = dict(db.execute("SELECT topic,next_offset FROM cursors"))
                consumer.assign([TopicPartition(self.prefix + "." + suffix, 0, cursors.get(suffix, OFFSET_BEGINNING))
                                 for suffix in suffixes])
                next_rank = monotonic() + 5
                next_check = 0
                while not self.cancel.is_set():
                    if monotonic() >= next_check:
                        topics = consumer.list_topics(timeout=5).topics
                        for suffix in suffixes:
                            topic = topics.get(self.prefix + "." + suffix)
                            if topic is None or topic.error is not None or set(topic.partitions) != {0}:
                                raise RuntimeError(f"Topic {suffix} chưa sẵn sàng hoặc sai partition.")
                        if store:
                            store.db.execute("SELECT now() FROM system.local", timeout=4)
                        self.error = None
                        self.ready.set()
                        next_check = monotonic() + 15
                    messages = consumer.consume(num_messages=128, timeout=.2)
                    if messages:
                        self._ingest(db, messages)
                    if store:
                        self._persist(db, store)
                        if monotonic() >= next_rank:
                            self._rank(db, store, False)
                            next_rank = monotonic() + 5
                    meta = self.producer()
                    if self._review(db, store, meta.get("labels")):
                        continue
                    # Avoid scanning the full ledger for every batch while catching up.
                    if (messages and meta.get("state") in {"sent", "interrupted"}
                            and get_state(db, "totals", {}).get("input_seen", 0) < meta.get("received", 0)):
                        continue
                    self._finish(db, store, meta, consumer=consumer)
        finally:
            self.ready.clear()
            consumer.close()
            if store:
                store.close()

    def _finish(self, db, store, meta, *, consumer=None):
        self._archive_stale(db)
        if meta.get("state") not in {"sent", "interrupted"} or (self.run / "report.json").exists():
            return
        if self.cancel.is_set():
            return
        totals = get_state(db, "totals", {})
        # Reuse a failed check between polls. New data or a changed producer must be checked again.
        if self._last_attempt == (db.total_changes, meta):
            return
        limits = {}
        if consumer is not None and not any(pending_counts(db).values()):
            partitions = consumer.assignment()
            if not partitions:
                return
            for part in partitions:
                limits[part.topic] = consumer.get_watermark_offsets(part, timeout=5)[1]
            positions = consumer.position(partitions)
            if len(positions) != len(limits) or any(
                    limits[p.topic] and p.offset < limits[p.topic] for p in positions):
                return
        check = reconcile(db, self.run, self.run_id, meta, totals)
        if check["status"] != "matched":
            if check != self.reconciliation(db):
                with db:
                    put_state(db, "reconciliation", check)
            if check["status"] != "unverified":
                self._last_attempt = (db.total_changes, meta.copy())
            return
        if store:
            self._rank(db, store, meta["state"] == "sent")
            if self._review(db, store, meta.get("labels")):
                return
        if self.cancel.is_set():
            return
        first, last = db.execute("SELECT min(kafka_ms),max(kafka_ms) FROM events").fetchone()
        seconds = (last - first) / 1000 if first is not None and last > first else None
        data = {"run_id": self.run_id, "source_file": Path(meta["csv"]).name, "replay_speed": meta["speed"],
                "review_policies": review_policy.policies(db, self.review_budget, enabled=bool(meta.get("labels")) and not self.review_error),
                "processing": timing(db, self.run), **scope(meta, self.policy),
                "replay_groups": replay_groups(db, meta, self.policy, bool(meta.get("labels")) and not self.review_error),
                "reconciliation": check, "revision": get_state(db, "revision", 0),
                "cursors": dict(db.execute("SELECT topic,next_offset FROM cursors")), "high_watermarks": limits,
                "source_complete": meta["state"] == "sent", "offered": meta["sent"],
                "producer_acknowledged": meta["received"], "counts": totals, "kafka_accept_span_s": seconds,
                "kafka_input_records_per_s": (meta["received"] - 1) / seconds if seconds else None,
                "latency_ms": latency_summary(db.execute(LATENCY_SQL)),
                "peak_pending_observed": get_state(db, "peak_pending", 0),
                "dlq_reasons": get_state(db, "dlq_reasons", {}), "cassandra": bool(store),
                "verification": {**self.verification(db, totals.get("stored", 0), bool(meta.get("labels"))),
                                 "error": self.review_error}}
        report = self.run / "report.json"
        temp = report.with_suffix(".tmp")
        temp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
        with db:
            put_state(db, "reconciliation", check)
        temp.replace(report)
        print(f"Đã đối soát {meta['received']:,} bản tin. Báo cáo {report}", flush=True)

    @staticmethod
    def verification(db, stored, enabled):
        enabled = enabled and not get_state(db, "review_error")
        counts = Counter(get_state(db, "verification", {}) if enabled else {})
        tp, fp, tn, fn = (counts[name] for name in ("tp", "fp", "tn", "fn"))
        matched = tp + fp + tn + fn
        return {"enabled": enabled, "scope": "descriptive_replay", "delay_days": DELAY_DAYS, "matched": matched,
                "unavailable": counts["unavailable"], "pending": stored - matched - counts["unavailable"] if enabled else 0,
                "precision": tp / (tp + fp) if tp + fp else None, "recall": tp / (tp + fn) if tp + fn else None,
                "tp": tp, "fp": fp, "tn": tn, "fn": fn}

    def snapshot(self, transaction_id=None, status=None, offset=None, *, summary=False):
        conditions = []
        params = []
        if offset is not None:
            conditions.append("e.offset=?")
            params.append(offset)
        if transaction_id is not None:
            conditions.append("e.transaction_id=?")
            params.append(transaction_id)
        if status:
            predicate, values = status_condition(status)
            conditions.append(predicate)
            params.extend(values)
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        meta = self.producer()
        producer_state = meta.get("state")
        paused = replay_control(self.control_file)["paused_since"] is not None
        error = self.error or meta.get("error")
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            rows = [] if summary else db.execute(TRANSACTION_ROWS + where + " ORDER BY e.offset DESC LIMIT ?",
                                                (*params, PAGE_SIZE)).fetchall()
            alerts = db.execute("""
                SELECT a.id, a.offset, a.threshold, a.score, e.event_id, e.transaction_id
                FROM alerts a LEFT JOIN events e ON a.offset=e.offset ORDER BY a.id DESC LIMIT 20
            """).fetchall()
            input_times = [] if summary else db.execute(
                "SELECT offset, kafka_ms FROM events ORDER BY offset DESC LIMIT 80").fetchall()
            stats = {name: 0 for name in ("input_seen", "scored", "dlq", "stored", "alerts")}
            stats.update(get_state(db, "totals", {}))
            stats["received"] = meta.get("received", 0)
            stats["sent"] = meta.get("sent", 0)
            waiting = pending_counts(db)
            stats["awaiting_decision"] = waiting["unresolved"]
            stats["awaiting_storage"] = waiting["awaiting_storage"]
            stats["outcomes_first"] = waiting["outcomes_first"]
            stats["history_first"] = waiting["history_first"]
            stats["quarantined"] = waiting["quarantined"]
            stats["matched_dlq"] = stats["dlq"] - waiting["unmatched_dlq"]
            stats["matched_scored"] = stats["scored"] - waiting["unmatched_scored"]
            stats["matched_stored"] = stats["stored"] - waiting["unmatched_stored"]
            check = self.reconciliation(db)
            threshold = get_state(db, "threshold", self.default_threshold)
            clock = get_state(db, "event_clock")
            intake = {} if summary else hourly_intake(db, get_state(db, "first_event_clock"), clock)
            latencies = {} if summary else latency_summary(db.execute(LATENCY_SQL + " ORDER BY offset DESC LIMIT 300"))
            reasons = {} if summary else matched_reasons(db, waiting)
            verification = self.verification(db, stats["matched_stored"], bool(meta.get("labels")))
        complete = (check["status"] == "matched" and check.get("ack_id") == meta.get("ack_id")
                    and (self.run / "report.json").is_file())
        phase = ("stored" if self.read_only else "error" if error else "complete" if complete and producer_state == "sent" else
                 "interrupted" if producer_state == "interrupted" else
                 "draining" if producer_state == "sent" else "idle" if not producer_state else
                 "paused" if paused else "streaming" if stats["sent"] else "preparing")
        return {
            "run_id": self.run_id, "session_id": self.session_id, "bundle_hash": self.bundle_hash, **scope(meta, self.policy),
            "source_file": Path(meta.get("csv") or "").name, "model": self.model, "speed": meta.get("speed"),
            "phase": phase, "error": error, "stats": stats, "reconciliation": check,
            "last_event_time_ms": REPLAY_EPOCH_MS + 1000 * clock if clock is not None else None,
            "threshold": threshold, "default_threshold": self.default_threshold,
            "transactions": [dict(row) for row in rows], "alerts": [dict(row) for row in alerts],
            "hourly_intake": intake,
            "arrivals": [dict(row) for row in input_times if row["kafka_ms"] is not None],
            "latency_ms": latencies, "dlq_reasons": reasons,
            "verification": {**verification, "error": self.review_error},
            "cassandra": bool(self.cassandra_port),
        }
