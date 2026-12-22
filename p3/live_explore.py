"""Read-only exploration of the live replay projection by simulated UTC date."""

from contextlib import closing
import csv
from datetime import date, datetime, timedelta, timezone

from p3.csv_replay import REPLAY_EPOCH_MS
from p3.live_review import DAY

EPOCH = datetime.fromtimestamp(REPLAY_EPOCH_MS / 1000, timezone.utc).date()
EXPLORER_PAGE_SIZE = 50
HOUR = 3600
INTAKE_HOURS = 24
TIMED_TRANSACTION = "e.event_time_ms IS NOT NULL AND e.event_time_ms = ? + e.transaction_dt * 1000"
UNIQUE_RECEIVED_TRANSACTION = """
e.source_seen=1 AND e.transaction_id IS NOT NULL AND
""" + TIMED_TRANSACTION + """
AND NOT EXISTS (
    SELECT 1 FROM events prior
    WHERE prior.transaction_id=e.transaction_id AND prior.offset<e.offset AND prior.source_seen=1
      AND prior.event_time_ms IS NOT NULL AND prior.event_time_ms=? + prior.transaction_dt * 1000
)
"""
TRANSACTION_ROWS = """
SELECT e.offset, e.event_id, e.transaction_id, e.event_time_ms, e.amount, e.product, e.kafka_ms,
       e.status, e.score, e.model_version, e.decision_ms, e.commit_seen_ms, e.stored_ms,
       e.duration_ms, e.reason, e.stored, e.verification_checked, e.verification_label,
       e.verification_dt, a.threshold AS alert_threshold
FROM events e LEFT JOIN alerts a ON a.offset=e.offset
"""


def status_condition(status):
    if status == "awaiting_decision":
        return "e.source_seen=1 AND e.status IS NULL", ()
    if status == "awaiting_storage":
        return "e.source_seen=1 AND e.status='SCORED' AND e.stored=0", ()
    if status == "pending":
        return "(e.status IS NULL OR (e.status='SCORED' AND e.stored=0))", ()
    if status in {"SCORED", "DLQ"}:
        return "e.status=?", (status,)
    return "1", ()


def date_to_day(value):
    try:
        selected = date.fromisoformat(value)
        if selected.isoformat() == value:
            return (selected - EPOCH).days
    except ValueError:
        pass
    raise ValueError("Ngày phải có định dạng YYYY-MM-DD.")


def day_to_date(day):
    return (EPOCH + timedelta(days=day)).isoformat() if day is not None else None


def nonnegative_integer(value):
    if not value:
        return None
    if not value.isascii() or not value.isdecimal() or len(value) > 19 or int(value) >= 2**63:
        raise ValueError("Mã giao dịch hoặc vị trí trang không hợp lệ.")
    return int(value)


def hourly_intake(db, first_clock, clock, *, day=None, unique=False):
    """Aggregate observed hours on the transaction clock with explicit coverage."""
    if clock is None:
        return {"hours": [], "total": 0, "through_ms": None}
    current_hour = clock // HOUR
    first_hour = day * INTAKE_HOURS if day is not None else current_hour - INTAKE_HOURS + 1
    last_hour = first_hour + INTAKE_HOURS - 1
    predicate = UNIQUE_RECEIVED_TRANSACTION if unique else TIMED_TRANSACTION
    epoch_args = (REPLAY_EPOCH_MS, REPLAY_EPOCH_MS) if unique else (REPLAY_EPOCH_MS,)
    counts = dict(db.execute("""
        SELECT e.transaction_dt / ? AS hour, count(*)
        FROM events e WHERE e.transaction_dt>=? AND e.transaction_dt<=? AND
    """ + predicate + " GROUP BY hour",
                             (HOUR, max(0, first_hour) * HOUR, min(clock, (last_hour + 1) * HOUR - 1),
                              *epoch_args)))
    hours = []
    for hour in range(first_hour, last_hour + 1):
        start = hour * HOUR
        if hour > current_hour or (first_clock is not None and start + HOUR <= first_clock):
            count, coverage = None, "unobserved"
        else:
            count = counts.get(hour, 0)
            partial_start = first_clock is not None and start < first_clock
            coverage = "partial" if partial_start or hour == current_hour else "observed"
        hours.append({"start_ms": REPLAY_EPOCH_MS + start * 1000, "count": count, "coverage": coverage})
    return {"hours": hours, "total": sum(row["count"] or 0 for row in hours),
            "through_ms": REPLAY_EPOCH_MS + clock * 1000}


def transaction_page(found):
    rows = [dict(row) for row in found[:EXPLORER_PAGE_SIZE]]
    for row in rows:
        if row["transaction_id"] is not None:
            row["transaction_id"] = str(row["transaction_id"])
    return {"rows": rows, "next_before": rows[-1]["offset"] if len(found) > EXPLORER_PAGE_SIZE else None}


def ledger(db, day, status, transaction_id, before, hour, unique=False, export=None):
    predicate, values = status_condition(status)
    filters = [predicate]
    args = list(values)
    if day is not None:
        filters.append("e.day=?")
        args.append(day)
    if unique:
        filters.append(UNIQUE_RECEIVED_TRANSACTION)
        args.extend((REPLAY_EPOCH_MS, REPLAY_EPOCH_MS))
    if hour is not None and day is not None:
        start = day * DAY + hour * HOUR
        filters.extend(("e.transaction_dt>=?", "e.transaction_dt<?", TIMED_TRANSACTION))
        args.extend((start, start + HOUR, REPLAY_EPOCH_MS))
    if transaction_id is not None:
        filters.append("e.transaction_id=?")
        args.append(transaction_id)
    if before is not None:
        filters.append("e.offset<?")
        args.append(before)
    sql = TRANSACTION_ROWS + " WHERE " + " AND ".join(filters) + " ORDER BY e.offset DESC"
    if status == "awaiting_source":
        # There is no trusted date or ID until the source arrives.
        sql = """SELECT DISTINCT offset, NULL AS transaction_id, 'AWAITING_SOURCE' AS status
                 FROM evidence WHERE pending IS NOT NULL AND (? IS NULL OR offset<?)
                 AND ? IS NULL AND ? IS NULL AND ? IS NULL AND ?=0 ORDER BY offset DESC"""
        args = [before, before, day, transaction_id, hour, unique]
    if export is not None:
        cursor = db.execute(sql, args)
        writer = csv.writer(export)
        writer.writerow([col[0] for col in cursor.description])
        def safe(value):
            if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
                return "'" + value
            return value
        writer.writerows([safe(value) for value in row] for row in cursor)
        return {}
    rows = db.execute(sql + " LIMIT ?", (*args, EXPLORER_PAGE_SIZE + 1)).fetchall()
    return transaction_page(rows)


def review_queue(db, day, review, before, labels_enabled):
    filters = {
        "": "1",
        "pending": "e.verification_label IS NULL AND e.verification_checked=0",
        "fraud": "e.verification_label=1",
        "legitimate": "e.verification_label=0",
        "unavailable": "e.verification_label IS NULL AND e.verification_checked=1",
    }
    if review not in filters:
        raise ValueError("Trạng thái xác minh không hợp lệ.")
    counts = dict(db.execute("""
        SELECT count(*) AS alerts,
               count(*) FILTER (WHERE e.verification_label IS NULL AND e.verification_checked=0) AS pending,
               count(*) FILTER (WHERE e.verification_label=1) AS fraud,
               count(*) FILTER (WHERE e.verification_label=0) AS legitimate,
               count(*) FILTER (WHERE e.verification_label IS NULL AND e.verification_checked=1) AS unavailable
        FROM events e JOIN alerts a USING(offset)
        WHERE e.day=? AND e.status='SCORED'
    """, (day,)).fetchone())
    if not labels_enabled:
        counts["pending"] = 0
        counts["unavailable"] = counts["alerts"]
    result = {"counts": counts, "filtered": counts[review or "alerts"], "rows": [], "next_before": None}
    if not result["filtered"]:
        return result
    predicate = "1" if not labels_enabled and review == "unavailable" else filters[review]
    where = ["e.day=?", "e.status='SCORED'", "a.offset IS NOT NULL", predicate]
    args = [day]
    if before is not None:
        cursor = db.execute("""
            SELECT e.score FROM events e JOIN alerts a USING(offset) WHERE e.day=? AND e.offset=?
        """, (day, before)).fetchone()
        if cursor is None:
            raise ValueError("Vị trí trang rà soát không còn hợp lệ.")
        where.append("(e.score, e.offset) < (?, ?)")
        args.extend((cursor["score"], before))
    found = db.execute(TRANSACTION_ROWS + " WHERE " + " AND ".join(where)
                       + " ORDER BY e.score DESC, e.offset DESC LIMIT ?",
                       (*args, EXPLORER_PAGE_SIZE + 1)).fetchall()
    return {**result, **transaction_page(found)}


def traffic(db, day):
    hourly = {row["hour"]: dict(row) for row in db.execute("""
        SELECT (transaction_dt % ?) / 3600 AS hour, count(*) AS received,
               count(CASE WHEN status='SCORED' THEN 1 END) AS scored,
               count(CASE WHEN status='DLQ' THEN 1 END) AS dlq,
               count(CASE WHEN status IS NULL THEN 1 END) AS pending,
               count(CASE WHEN status IS NULL THEN 1 END) AS awaiting_decision,
               count(CASE WHEN status='SCORED' AND stored=0 THEN 1 END) AS awaiting_storage
        FROM events WHERE day=? GROUP BY hour
    """, (DAY, day))}
    hours = [hourly.get(hour, {"hour": hour, "received": 0, "scored": 0, "dlq": 0, "pending": 0,
                               "awaiting_decision": 0, "awaiting_storage": 0})
             for hour in range(24)]
    counts = {name: sum(row[name] for row in hours) for name in ("received", "scored", "dlq", "pending", "awaiting_decision", "awaiting_storage")}
    reasons = db.execute("""
        SELECT coalesce(nullif(reason, ''), 'UNKNOWN') AS reason, count(*) AS count
        FROM events WHERE day=? AND status='DLQ'
        GROUP BY 1 ORDER BY count DESC, reason
    """, (day,))
    return {"hours": hours, "counts": counts, "reasons": [dict(row) for row in reasons]}


def risk(db, day, labels_enabled, *, threshold=None, include_candidates=True):
    edges = sorted({0, .01, .02, .03, .04, .05, .075, .1, .2, .4, .6, .8, 1, threshold}) if threshold is not None else []
    bucket = "min(9, cast(e.score * 10 AS integer))"
    if edges:
        conditions = [f"WHEN e.score < ? THEN {index}" for index in range(len(edges) - 2)]
        bucket = f"CASE {' '.join(conditions)} ELSE {len(edges) - 2} END"
    groups = db.execute(f"""
        SELECT {bucket} AS bucket,
               count(*) AS scored, count(a.offset) AS alerted,
               count(e.verification_label) AS verified,
               count(CASE WHEN e.verification_label=1 THEN 1 END) AS confirmed,
               count(CASE WHEN e.verification_label IS NOT NULL AND a.offset IS NOT NULL THEN 1 END) AS checked_alerts,
               count(CASE WHEN e.verification_label=1 AND a.offset IS NOT NULL THEN 1 END) AS detected,
               count(CASE WHEN e.verification_checked=1 AND e.verification_label IS NULL THEN 1 END) AS unavailable
        FROM events e LEFT JOIN alerts a ON a.offset=e.offset
        WHERE e.day=? AND e.status='SCORED' AND e.score BETWEEN 0 AND 1 GROUP BY 1
    """, (*edges[1:-1], day)).fetchall()
    bins = [{"bucket": i, "scored": 0, "alerted": 0} for i in range(len(edges) - 1 if edges else 10)]
    if edges:
        for item, low, high in zip(bins, edges[:-1], edges[1:], strict=True):
            item.update(low=low, high=high)
    for row in groups:
        bins[row["bucket"]].update(scored=row["scored"], alerted=row["alerted"])
    counts = {name: sum(row[name] for row in groups) for name in ("scored", "alerted", "verified", "confirmed", "unavailable")}
    counts["pending"] = counts["scored"] - counts["verified"] - counts["unavailable"] if labels_enabled else 0
    candidates = db.execute("""
        SELECT e.offset, cast(e.transaction_id AS text) AS transaction_id, e.event_time_ms,
               e.amount, e.product, e.score, e.status, e.stored, e.verification_checked, e.verification_label
        FROM events e JOIN alerts a USING(offset)
        WHERE e.day=? AND e.status='SCORED'
        ORDER BY e.score DESC, e.offset LIMIT 12
    """, (day,)) if include_candidates else []
    return {"bins": bins, "counts": counts, "candidates": [dict(row) for row in candidates],
            "evaluation": {name: sum(row[name] for row in groups) for name in ("checked_alerts", "detected")}}


def explore(stream, params, *, export=None):
    view = params.get("view", ["ledger"])[-1]
    if export is not None and view != "ledger":
        raise ValueError("Chỉ xuất bảng giao dịch.")
    if view not in {"ledger", "traffic", "intake", "risk", "queue", "alerts"}:
        raise ValueError("Tab dữ liệu không hợp lệ.")
    value = params.get("date", [""])[-1]
    day = date_to_day(value) if value else None
    from p3.live_stream import get_state

    labels_enabled = bool(stream.producer().get("labels")) and not stream.review_error
    with closing(stream.connect()) as db:
        db.execute("BEGIN")
        first = db.execute("SELECT day FROM events WHERE day IS NOT NULL ORDER BY day LIMIT 1").fetchone()
        last = db.execute("SELECT day FROM events WHERE day IS NOT NULL ORDER BY day DESC LIMIT 1").fetchone()
        first_day = first[0] if first else None
        last_day = last[0] if last else None
        if day is None:
            day = last_day

        if view == "ledger":
            status = params.get("status", [""])[-1]
            if status not in {"", "pending", "awaiting_decision", "awaiting_storage", "awaiting_source", "SCORED", "DLQ"}:
                raise ValueError("Trạng thái không hợp lệ.")
            hour = nonnegative_integer(params.get("hour", [""])[-1])
            if hour is not None and hour >= INTAKE_HOURS:
                raise ValueError("Giờ UTC phải nằm trong khoảng 0 đến 23.")
            transaction_id = nonnegative_integer(params.get("transaction_id", [""])[-1])
            scope = params.get("scope", [""])[-1]
            if not value and hour is None and (transaction_id is not None or scope == "all"):
                day = None
            unique = params.get("source", [""])[-1] == "intake"
            payload = ledger(db, day, status, transaction_id,
                             None if export is not None else nonnegative_integer(params.get("before", [""])[-1]),
                             hour, unique, export)
        elif view == "traffic":
            payload = traffic(db, day)
        elif view == "intake":
            if not value and params.get("scope", [""])[-1] != "day":
                day = None
            payload = hourly_intake(db, get_state(db, "first_event_clock"), get_state(db, "event_clock"),
                                    day=day, unique=True)
        elif view in {"queue", "alerts"}:
            payload = review_queue(db, day, params.get("review", [""])[-1],
                                   nonnegative_integer(params.get("before", [""])[-1]), labels_enabled)
            if view == "alerts":
                threshold = get_state(db, "threshold", stream.default_threshold)
                payload.update(threshold=threshold,
                               distribution=risk(db, day, labels_enabled, threshold=threshold,
                                                 include_candidates=False))
        else:
            payload = risk(db, day, labels_enabled)
    return {"date": day_to_date(day), "first_date": day_to_date(first_day), "last_date": day_to_date(last_day),
            "labels_enabled": labels_enabled, **payload}
