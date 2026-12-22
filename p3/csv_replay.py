"""Read the IEEE-CIS CSV incrementally and pace it by the original transaction clock."""

from contextlib import closing
import csv
import json
from math import isfinite
import re
import sqlite3
import time
from time import monotonic, time_ns

DATASET = "ieee-cis-2019"
REPLAY_EPOCH_MS = 1_514_764_800_000
MAX_DT = (253_402_300_799_999 - REPLAY_EPOCH_MS) // 1000
ID = "TransactionID"
DT = "TransactionDT"
AMOUNT = "TransactionAmt"


def offer_clock_ms():
    """Linux boot time is independent of wall-clock corrections and includes suspend."""
    if hasattr(time, "CLOCK_BOOTTIME"):
        return time.clock_gettime_ns(time.CLOCK_BOOTTIME) // 1_000_000
    return time.monotonic_ns() // 1_000_000


def replay_speed(value):
    try:
        speed = float(value)
    except (TypeError, ValueError):
        speed = 0
    if not isfinite(speed) or speed <= 0:
        raise ValueError("REPLAY_SPEED phải là số hữu hạn lớn hơn 0.")
    return speed


def replay_deadline(start, first_dt, dt, speed):
    return start + (dt - first_dt) / speed


def replay_control(path):
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return {"paused_since": None, "paused_seconds": 0.0}


class ReplayClock:
    def __init__(self, speed):
        self.speed = speed
        self.first_dt = None
        self.start = None
        self.initial_pause = 0

    def remaining(self, dt, now, control):
        if control["paused_since"] is not None:
            return None
        if dt is None:
            return 0
        paused_seconds = control["paused_seconds"]
        if self.first_dt is None:
            self.first_dt, self.start, self.initial_pause = dt, now, paused_seconds
        due = replay_deadline(self.start, self.first_dt, dt, self.speed) + paused_seconds - self.initial_pause
        if not isfinite(due):
            raise ValueError("REPLAY_SPEED quá nhỏ cho khoảng thời gian trong CSV.")
        return max(0, due - now)


def field_index(reader):
    fields = next(reader, [])
    columns = [re.sub(r"^id-(\d\d)$", r"id_\1", field) for field in fields]
    if not columns or len(set(columns)) != len(columns):
        raise ValueError("CSV thiếu header hoặc có cột trùng tên.")
    return columns, {name: index for index, name in enumerate(columns)}


def parse_integer(value, minimum, maximum):
    try:
        number = int(value)
    except (ValueError, TypeError):
        return None
    return number if minimum <= number <= maximum else None


def field(row, index):
    return row[index] if index is not None and index < len(row) else ""


def attribute(raw, is_text):
    if raw == "":
        return None
    if is_text:
        return raw
    try:
        numeric = float(raw)
    except ValueError:
        return raw  # Flink's locked feature contract sends it to the DLQ.
    return numeric if isfinite(numeric) else raw


def csv_rows(reader, path):
    while True:
        first = reader.line_num + 1
        try:
            yield next(reader)
        except StopIteration:
            return
        except csv.Error as exc:
            raise ValueError(f"CSV {path.name}, dòng {first}–{reader.line_num}: {exc}") from exc


def snapshot_fields(spec_path):
    spec = json.loads(spec_path.read_text())
    source_names = dict.fromkeys(name for column in spec["features"] for name in column["source_columns"])
    texts = {column["source_columns"][0] for column in spec["features"] if column["transform"] == "preserve_utf8"}
    return {name: name in texts for name in source_names if name not in {"identity_present", "transaction_dt", "transaction_id"}}


def load_identity(db, path, fields, stopped):
    db.execute("CREATE TABLE identity (id INTEGER PRIMARY KEY, attrs TEXT NOT NULL, conflict INTEGER NOT NULL DEFAULT 0)")
    if path is None:
        return set()
    with path.open(encoding="utf-8-sig", newline="") as handle, db:
        reader = csv.reader(handle, strict=True)
        columns, index = field_index(reader)
        allowed = {ID, "DeviceType", "DeviceInfo"} | {f"id_{i:02d}" for i in range(1, 39)}
        extra = index.keys() - allowed
        if extra:
            raise ValueError(f"CSV identity chứa cột không hợp lệ: {', '.join(sorted(extra))}")
        names = fields.keys() & index.keys() - {ID}
        if ID not in index:
            raise ValueError("CSV identity thiếu cột TransactionID.")
        for row in csv_rows(reader, path):
            if stopped.is_set():
                break
            ident = parse_integer(field(row, index[ID]), 1, 2**63 - 1)
            if ident is None:
                raise ValueError("CSV identity chứa TransactionID sai định dạng.")
            attrs = {name: attribute(row[index[name]], fields[name]) for name in names} if len(row) == len(columns) else {}
            db.execute("""
                INSERT INTO identity(id, attrs, conflict) VALUES(?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET conflict=1
            """, (ident, json.dumps(attrs, ensure_ascii=False), int(len(row) != len(columns))))
    return names


def events(csv_path, identity_path, spec_path, index_path, run, split, stopped):
    """Yield one envelope per CSV record, in file order. Invalid rows retain their position."""
    fields = snapshot_fields(spec_path)
    with closing(sqlite3.connect(index_path)) as db, csv_path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle, strict=True)
        columns, index = field_index(reader)
        if not {ID, DT, AMOUNT}.issubset(index):
            raise ValueError("CSV giao dịch cần các cột TransactionID, TransactionDT và TransactionAmt.")
        db.execute("PRAGMA journal_mode=OFF")
        identity_fields = load_identity(db, identity_path, fields, stopped)
        identity_columns = {name for name in fields if name.startswith("id_") or name.startswith("Device")}
        row_access = [(name, index.get(name), is_text) for name, is_text in fields.items() if name not in identity_fields]
        previous_dt = None
        for seq, values in enumerate(csv_rows(reader, csv_path)):
            if stopped.is_set():
                break
            ident = parse_integer(field(values, index[ID]), 1, 2**63 - 1)
            dt = parse_integer(field(values, index[DT]), 0, MAX_DT)
            current_dt = dt
            if dt is None or previous_dt is not None and dt < previous_dt:
                current_dt = previous_dt
            amount = attribute(field(values, index[AMOUNT]), False)
            reason = None
            if len(values) != len(columns):
                reason = "CSV_ROW_SHAPE"
            elif ident is None:
                reason = "CSV_TRANSACTION_ID"
            elif dt is None:
                reason = "CSV_TIMESTAMP"
            elif current_dt != dt:
                reason = "CSV_OUT_OF_ORDER"
            elif not values[index[AMOUNT]].strip():
                reason = "CSV_MISSING_AMOUNT"
            elif not isinstance(amount, float) or not 0 <= amount <= 3.4028234663852886e38:
                reason = "CSV_INVALID_AMOUNT"
            identity = db.execute("SELECT attrs, conflict FROM identity WHERE id=?", (ident,)).fetchone() if identity_path else None
            if identity and identity[1] and reason is None:
                reason = "CSV_IDENTITY_CONFLICT"
            if reason:
                yield previous_dt, f"{run}:csv:{seq}", {
                    "schema_version": "p3.invalid-csv.v1", "run_id": run, "source_sequence": seq,
                    "transaction_dt": dt, "transaction_id": ident, "reason_code": reason,
                }
                continue
            previous_dt = dt
            attrs = {name: attribute(field(values, column), is_text) for name, column, is_text in row_access}
            attrs.update(json.loads(identity[0]) if identity else dict.fromkeys(identity_fields))
            event_id = f"{DATASET}:{split}:{ident}"
            yield current_dt, event_id, {
                "schema_version": "p3.transaction.v1", "dataset_id": DATASET, "run_id": run,
                "event_id": event_id, "source_split": split, "transaction_id": ident, "transaction_dt": dt,
                "event_time_ms": REPLAY_EPOCH_MS + 1000 * dt, "source_sequence": seq,
                "identity_present": identity is not None or any(attrs.get(name) is not None for name in identity_columns),
                "attributes": attrs,
            }


def publish(stream, rows):
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": stream.broker, "enable.idempotence": True,
                         "compression.type": "lz4", "linger.ms": 2, "queue.buffering.max.kbytes": 8192,
                         "message.timeout.ms": 20000})
    topic = stream.prefix + ".transactions"
    metadata = producer.list_topics(topic=topic, timeout=10).topics[topic]
    if metadata.error is not None or len(metadata.partitions) != 1:
        raise RuntimeError("Topic giao dịch cần một partition sẵn sàng để giữ thứ tự timestamp.")
    delivered_error = None

    def acknowledged(error, message, offered, tick):
        nonlocal delivered_error
        if error is not None or message.topic() != topic or message.partition() != 0:
            stream.meta["failed"] = stream.meta.get("failed", 0) + 1
        if error is not None:
            delivered_error = str(error)
        elif message.topic() != topic or message.partition() != 0:
            delivered_error = "Tọa độ ACK không khớp topic và partition của phiên."
        else:
            stream.acknowledged(time_ns() // 1_000_000, message.offset(), offered, tick)

    clock = ReplayClock(stream.speed)
    failure = None
    try:
        for dt, key, event in rows:
            if stream.cancel.is_set():
                break
            value = json.dumps(event, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
            while not stream.cancel.is_set():
                remaining = clock.remaining(dt, monotonic(), replay_control(stream.control_file))
                if remaining is None or remaining > 0:
                    producer.poll(.15 if remaining is None else min(remaining, .15))
                    if delivered_error:
                        raise RuntimeError("Kafka chưa xác nhận bản tin: " + delivered_error)
                    continue
                try:
                    producer.produce(
                        topic, key=key, value=value, partition=0,
                        on_delivery=lambda err, msg, ts=time_ns() // 1_000_000, tick=offer_clock_ms():
                            acknowledged(err, msg, ts, tick))
                    stream.offered(event.get("event_time_ms"))
                    break
                except BufferError:
                    producer.poll(.1)
                if delivered_error:
                    raise RuntimeError("Kafka chưa xác nhận bản tin: " + delivered_error)
            producer.poll(0)
            if delivered_error:
                raise RuntimeError("Kafka chưa xác nhận bản tin: " + delivered_error)
    except Exception as exc:
        failure = exc
    try:
        until = monotonic() + 25
        while len(producer):
            if monotonic() > until:
                raise TimeoutError("Kafka chưa xác nhận hết bản tin đã phát.")
            producer.poll(.15)
        if delivered_error:
            raise RuntimeError("Kafka chưa xác nhận bản tin: " + delivered_error)
    except Exception as drain:
        if failure:
            raise RuntimeError(f"{failure}. Lỗi khi chờ ACK: {drain}") from failure
        raise
    if failure:
        raise failure
    if not stream.cancel.is_set():
        stream.producer_finished()
