"""Evidence for a single-partition replay. Offsets may have gaps."""

from contextlib import closing
import sqlite3
from uuid import uuid4


ACK_FILE = "producer-acks.sqlite"
BATCH_SIZE = 4096


class AckLedger:
    """Only the producer writes this file. A final seal binds it to producer.json."""

    def __init__(self, run, run_id):
        self.path = run / ACK_FILE
        self.run_id = run_id
        self.ack_id = uuid4().hex
        self.batch = []
        self.started = False

    def record(self, offset, offered=None, acknowledged=None, offer_tick_ms=None):
        if type(offset) is not int or not 0 <= offset < 2**63:
            raise ValueError("Kafka trả về offset ACK không hợp lệ.")
        self.batch.append((offset, offered, acknowledged, offer_tick_ms))
        if len(self.batch) >= BATCH_SIZE:
            self.flush()

    def flush(self, *, seal=False):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if not self.started:
                # Never merge two replay attempts, even after an unclean stop.
                db.execute("""CREATE TABLE acks (offset INTEGER PRIMARY KEY, offered_ms INTEGER,
                              ack_ms INTEGER, offer_tick_ms INTEGER)""")
            db.executemany("INSERT INTO acks VALUES (?,?,?,?)", self.batch)
            if seal:
                db.execute("CREATE TABLE seal (ack_id TEXT, run_id TEXT, topic TEXT, partition INTEGER)")
                db.execute("INSERT INTO seal VALUES (?,?,?,0)",
                           (self.ack_id, self.run_id, f"p3.{self.run_id}.transactions"))
        self.batch.clear()
        self.started = True


def pending_counts(db):
    """Count unmatched rows using the partial indexes, independently of Kafka timestamps."""
    waiting = dict(db.execute("""
        SELECT (SELECT count(*) FROM events WHERE source_seen=1 AND status IS NULL) AS unresolved,
               (SELECT count(*) FROM events WHERE source_seen=1 AND status='SCORED' AND stored=0) AS awaiting_storage,
               count(*) FILTER (WHERE status IS NOT NULL) AS outcomes_first,
               count(*) FILTER (WHERE status IS NULL) AS history_first,
               count(*) FILTER (WHERE status='DLQ') AS unmatched_dlq,
               count(*) FILTER (WHERE status='SCORED') AS unmatched_scored,
               count(*) FILTER (WHERE status='SCORED' AND stored=1) AS unmatched_stored
        FROM events WHERE source_seen=0
    """).fetchone())
    staged = db.execute("""
        SELECT count(DISTINCT offset), count(*) FILTER (WHERE kind='terminal')
        FROM evidence WHERE pending IS NOT NULL
    """).fetchone()
    waiting["outcomes_first"] += staged[1]
    waiting["history_first"] += staged[0] - staged[1]
    waiting["quarantined"] = db.execute("SELECT count(*) FROM quarantine").fetchone()[0]
    return waiting


def audit_counts(db):
    totals = dict(db.execute("""
        SELECT count(*) AS received, count(*) FILTER (WHERE status='SCORED') AS scored,
               count(*) FILTER (WHERE status='DLQ') AS dlq,
               count(*) FILTER (WHERE status='SCORED' AND stored=1) AS stored,
               min(offset) AS min_offset, max(offset) AS max_offset
        FROM events WHERE source_seen=1
    """).fetchone())
    return {**totals, **pending_counts(db)}


def _difference(db, sql):
    count = db.execute("SELECT count(*) " + sql).fetchone()[0]
    sample = []
    if count:
        sample = [row[0] for row in db.execute("SELECT a.offset " + sql + " ORDER BY a.offset LIMIT 5")]
    return {"count": count, "sample": sample}


def _compare_offsets(db, run, run_id, meta, totals):
    path = (run / ACK_FILE).resolve().as_uri()
    db.execute("ATTACH DATABASE ? AS producer", (path + "?mode=ro",))
    try:
        with db:
            db.execute("BEGIN")
            seals = [tuple(row) for row in db.execute("SELECT ack_id,run_id,topic,partition FROM producer.seal")]
            if seals != [(meta["ack_id"], run_id, f"p3.{run_id}.transactions", 0)]:
                return {"status": "unverified", "reason": "Tệp ACK không thuộc lần phát này."}
            ack_count = db.execute("SELECT count(*) FROM producer.acks").fetchone()[0]
            if ack_count != meta["received"]:
                return {"status": "mismatch", "reason": "Số offset trong tệp ACK không khớp số ACK đã công bố."}
            counts = audit_counts(db)
            if (counts["received"] != counts["scored"] + counts["dlq"]
                    or counts["stored"] != counts["scored"] or counts["outcomes_first"] or counts["history_first"]
                    or any(totals.get(key, 0) != counts[field] for key, field in (
                        ("input_seen", "received"), ("scored", "scored"), ("dlq", "dlq"), ("stored", "stored")))):
                return {"status": "mismatch", "reason": "Bộ đếm không khớp các bản ghi đã ghép theo offset."}
            ack_only = _difference(db, """
                FROM producer.acks a LEFT JOIN main.events e ON e.offset=a.offset
                WHERE e.source_seen IS NOT 1
            """)
            # Both sides have unique keys. Equal sizes and no missing ACK imply set equality.
            if ack_only["count"] or counts["received"] != ack_count:
                source_only = _difference(db, """
                    FROM main.events a LEFT JOIN producer.acks p ON p.offset=a.offset
                    WHERE a.source_seen=1 AND p.offset IS NULL
                """)
                return {"status": "mismatch", "reason": "Tập offset ACK và đầu vào chưa khớp.",
                        "ack_only": ack_only, "source_only": source_only}
            return {"status": "matched", "ack_id": meta["ack_id"], "counts": counts}
    finally:
        db.execute("DETACH DATABASE producer")


def reconcile(db, run, run_id, meta, totals):
    """Called by the sole events writer, between committed batches."""
    sent, received = meta.get("sent"), meta.get("received")
    if (type(sent) is not int or type(received) is not int or sent != received or sent < 0
            or meta.get("unknown", 0) != 0 or meta.get("failed", 0) != 0
            or (meta["state"] == "sent" and not sent)):
        return {"status": "mismatch", "reason": "Số bản tin gửi và số ACK không hợp lệ hoặc không khớp."}
    if not meta.get("ack_id"):
        return {"status": "unverified", "reason": "Thiếu bằng chứng ACK theo offset của lần phát."}
    pending = pending_counts(db)
    if pending["quarantined"]:
        return {"status": "conflict", "reason": "Có bản tin cách ly hoặc kết quả xung đột.", "pending": pending}
    if any(pending.values()):
        return {"status": "waiting", "reason": "Còn bản tin chờ ghép, chờ quyết định hoặc chờ lưu.",
                "pending": pending}
    try:
        return _compare_offsets(db, run, run_id, meta, totals)
    except (OSError, sqlite3.Error):
        return {"status": "unverified", "reason": "Không đọc được tệp ACK đã chốt của lần phát."}
