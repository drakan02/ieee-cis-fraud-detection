"""Business and operations views of the local replay projection."""

from contextlib import closing
from datetime import date, timedelta
from math import fsum
from pathlib import Path
from shutil import disk_usage

from p3.csv_replay import REPLAY_EPOCH_MS
from p3.live_explore import EPOCH, UNIQUE_RECEIVED_TRANSACTION, date_to_day, day_to_date
from p3.live_reconciliation import audit_counts, pending_counts
from p3.live_review import DAY, scope, replay_groups
from p3.load_profile import percentiles
from p3.review_policy import policies
from p3.live_stream import LATENCY_SQL, get_state, latency_summary, matched_reasons, now_ms

CALENDAR_GRAINS = {"day", "week", "month", "quarter"}
BUSINESS_FIELDS = """
    count(*) AS transactions, count(*) FILTER (WHERE e.status='SCORED') AS scored,
    count(e.amount) AS amount_count, coalesce(sum(e.amount), 0) AS amount,
    count(a.offset) AS alerted, count(e.verification_label) AS verified,
    count(CASE WHEN e.verification_label=1 THEN 1 END) AS confirmed,
    count(CASE WHEN e.verification_label=1 AND a.offset IS NOT NULL THEN 1 END) AS detected,
    count(CASE WHEN e.verification_label IS NOT NULL AND a.offset IS NOT NULL THEN 1 END) AS checked_alerts
"""
BUSINESS_WHERE = """
FROM events e LEFT JOIN alerts a USING(offset)
WHERE e.day BETWEEN ? AND ? AND
""" + UNIQUE_RECEIVED_TRANSACTION
MINUTE_MS = 60000
OPS_MINUTES = 30


def period_start(day, grain):
    if grain == "week":
        return day - timedelta(days=day.weekday())
    if grain == "month":
        return day.replace(day=1)
    if grain == "quarter":
        return day.replace(day=1, month=((day.month - 1) // 3) * 3 + 1)
    return day


def period_end(start, grain):
    if grain in {"day", "week"}:
        days = 1 if grain == "day" else 7
        return start + timedelta(days=days) if (date.max - start).days >= days else None
    months = start.month - 1 + (1 if grain == "month" else 3)
    if start.year + months // 12 > date.max.year:
        return None
    return start.replace(year=start.year + months // 12, month=months % 12 + 1)


def combine(rows):
    return {"transactions": sum(row["transactions"] for row in rows),
            "scored": sum(row["scored"] for row in rows),
            "amount_count": sum(row["amount_count"] for row in rows),
            "amount": fsum(row["amount"] for row in rows),
            "alerted": sum(row["alerted"] for row in rows),
            "verified": sum(row["verified"] for row in rows),
            "confirmed": sum(row["confirmed"] for row in rows),
            "detected": sum(row["detected"] for row in rows),
            "checked_alerts": sum(row["checked_alerts"] for row in rows)}


def bounds(db, params):
    start = get_state(db, "first_event_clock")
    through = get_state(db, "event_clock")
    requested = [params.get(key, [""])[-1] for key in ("from", "to")]
    limits = [date_to_day(value) if value else None for value in requested]
    if limits[0] is not None and limits[1] is not None and limits[0] > limits[1]:
        raise ValueError("Ngày bắt đầu phải trước hoặc bằng ngày kết thúc.")
    result = {"first_date": None, "last_date": None, "from_date": None, "to_date": None,
              "through_ms": None}
    if through is None or start is None:
        return result, None, start, through
    first, last = start // DAY, through // DAY
    low = max(first, limits[0]) if limits[0] is not None else first
    high = min(last, limits[1]) if limits[1] is not None else last
    result.update(first_date=day_to_date(first), last_date=day_to_date(last),
                  through_ms=REPLAY_EPOCH_MS + through * 1000)
    if low > high:
        return result, None, start, through
    result.update(from_date=day_to_date(low), to_date=day_to_date(high))
    return result, (low, high, REPLAY_EPOCH_MS, REPLAY_EPOCH_MS), start, through


def executive(db, window, first_clock, through, grain):
    if window is None:
        return {"periods": [], "totals": combine([])}
    daily = {EPOCH + timedelta(days=row["day"]): row for row in db.execute(
        "SELECT e.day, " + BUSINESS_FIELDS + BUSINESS_WHERE + " GROUP BY e.day", window)}
    low = EPOCH + timedelta(days=window[0])
    high = EPOCH + timedelta(days=window[1])
    start = period_start(low, grain)
    periods = []
    while start <= high:
        if len(periods) >= 400:
            raise ValueError("Khoảng xem có hơn 400 kỳ. Chọn độ gộp lớn hơn hoặc rút ngắn khoảng ngày.")
        end = period_end(start, grain)
        visible_start = max(start, low)
        visible_end = min(end - timedelta(days=1), high) if end else high
        rows = [daily[day] for offset in range((visible_end - visible_start).days + 1)
                if (day := visible_start + timedelta(days=offset)) in daily]
        item = combine(rows)
        period_until = (visible_end - EPOCH).days * DAY + DAY - 1
        period_since = (visible_start - EPOCH).days * DAY
        item.update(start=start.isoformat(), from_date=visible_start.isoformat(), to_date=visible_end.isoformat(),
                    partial=visible_start != start or end is None or visible_end + timedelta(days=1) != end
                    or period_since < first_clock or period_until > through)
        periods.append(item)
        if end is None:
            break
        start = end
    return {"periods": periods, "totals": combine(periods)}


def month_comparison(db, window, first_clock, through, requested_start):
    """Compare the same number of complete UTC days in adjacent months."""
    if not window or not requested_start:
        return None
    month = date.fromisoformat(requested_start)
    if month.day != 1 or month == date.min:
        return None
    previous_end = month - timedelta(days=1)
    previous = previous_end.replace(day=1)
    current_day = (month - EPOCH).days
    previous_day = (previous - EPOCH).days
    count = min(window[1] - current_day + 1, through // DAY - current_day, previous_end.day,
                (period_end(month, "month") - month).days)
    if count < 1 or first_clock > previous_day * DAY:
        return None
    aggregates = [
        dict(db.execute("SELECT " + BUSINESS_FIELDS + BUSINESS_WHERE,
                        (day, day + count - 1, REPLAY_EPOCH_MS, REPLAY_EPOCH_MS)).fetchone())
        for day in (current_day, previous_day)
    ]
    return {"days": count, "current": aggregates[0], "previous": aggregates[1],
            "current_from": month.isoformat(), "previous_from": previous.isoformat()}


def portfolio(db, window):
    if window is None:
        return {"products": [], "bands": [], "totals": combine([])}
    products = db.execute(
        "SELECT coalesce(nullif(e.product, ''), '—') AS product, " + BUSINESS_FIELDS
        + BUSINESS_WHERE + " GROUP BY 1 ORDER BY amount DESC, product", window).fetchall()
    bands = db.execute("""
        SELECT CASE WHEN e.amount IS NULL THEN 4 WHEN e.amount<25 THEN 0 WHEN e.amount<75 THEN 1
                    WHEN e.amount<200 THEN 2 ELSE 3 END AS band,
    """ + BUSINESS_FIELDS + BUSINESS_WHERE + " GROUP BY 1 ORDER BY 1", window).fetchall()
    return {"products": [dict(row) for row in products],
            "bands": [dict(row) for row in bands], "totals": combine(products)}


def capacity(db, stream):
    """Estimate local monitor growth. Broker data and external volumes are tracked separately."""
    usage = disk_usage(stream.run)
    size = db.execute("PRAGMA page_count").fetchone()[0] * db.execute("PRAGMA page_size").fetchone()[0]
    rows = get_state(db, "totals", {}).get("input_seen", 0)
    known = {"official_train":590540,"official_test":506691}.get(stream.producer().get("source_profile"))
    projected = round(size * max(0,known-rows)/rows) if known and rows else None
    return {"monitor_bytes":size, "free_bytes":usage.free, "estimated_remaining_bytes":projected,
            "warning": projected is not None and projected > usage.free}


def operations(db, cassandra):
    milestones = ["kafka_ms", "commit_seen_ms", "stored_ms"]
    last = max(db.execute(f"SELECT max({column}) FROM events WHERE {column} IS NOT NULL").fetchone()[0] or 0
               for column in milestones)
    total = get_state(db, "totals", {})
    waiting = pending_counts(db)
    counts = {"awaiting_decision": waiting["unresolved"], "awaiting_storage": waiting["awaiting_storage"],
              "outcomes_first": waiting["outcomes_first"], "history_first": waiting["history_first"],
              "dlq": total.get("dlq", 0) - waiting["unmatched_dlq"]}
    oldest = db.execute("""
        SELECT min(kafka_ms) FROM events
        WHERE kafka_ms IS NOT NULL AND (status IS NULL OR (? AND status='SCORED' AND stored=0))
    """, (cassandra,)).fetchone()[0]
    result = {"through_ms": last or None, "counts": counts, "minutes": [], "latency": {},
              "oldest_pending_ms": max(0, now_ms() - oldest) if oldest is not None else None,
              "reasons": matched_reasons(db, waiting), "cassandra": cassandra}
    if not last:
        return result
    final = last // MINUTE_MS
    first = final - OPS_MINUTES + 1
    lower = first * MINUTE_MS
    counts_by_stage = {}
    for stage, column in zip(("received", "decided", "stored"), milestones, strict=True):
        counts_by_stage[stage] = dict(db.execute(
            f"SELECT {column} / ? AS minute, count(*) FROM events WHERE {column}>=? GROUP BY minute",
            (MINUTE_MS, lower)))
    result["minutes"] = [{"start_ms": minute * MINUTE_MS, **{
        stage: values.get(minute, 0) for stage, values in counts_by_stage.items()
    }} for minute in range(first, final + 1)]
    result["latency"] = latency_summary(db.execute(LATENCY_SQL + " AND kafka_ms>=?", (lower,)))
    times = {"flink_total": [], "pre_rpc": [], "rpc": []}
    for intake, rpc, decided in db.execute("""
        SELECT p.intake,p.rpc,e.decision_ms FROM events e JOIN processing p USING(offset)
        WHERE e.kafka_ms>=? AND e.status='SCORED'""", (lower,)):
        for name, start, end in (("flink_total", intake, decided), ("pre_rpc", intake, rpc), ("rpc", rpc, decided)):
            if start is not None and end is not None and end >= start:
                times[name].append(end-start)
    result["latency"].update({key:percentiles(v) for key,v in times.items() if v})
    return result


def reference_ready(db, stream):
    return (stream.producer().get("source_profile") == "official_test"
            and stream.bundle_hash == "ad1678cbfd8fe014aa6f742360854b71c8f3b5b82f883ab7789ebb01535e510f"
            and get_state(db, "threshold", stream.default_threshold) == 0.045225443910386014
            and not db.execute("SELECT 1 FROM threshold_changes LIMIT 1").fetchone())


def audit(db, stream):
    counts = audit_counts(db)
    changes = db.execute("""
        SELECT changed_at_ms, prior, applied FROM threshold_changes ORDER BY id DESC LIMIT 20
    """).fetchall()
    rows = db.execute("""
        SELECT offset, cast(transaction_id AS text) AS transaction_id, status, reason, source_seen
        FROM events WHERE source_seen=0 OR status IS NULL OR status='DLQ' OR (status='SCORED' AND stored=0)
        UNION ALL SELECT DISTINCT offset,NULL,NULL,NULL,0 FROM evidence WHERE pending IS NOT NULL
        ORDER BY offset DESC LIMIT 25
    """).fetchall()
    producer = stream.producer()
    first_clock, last_clock = (get_state(db, name) for name in ("first_event_clock", "event_clock"))
    rejected = db.execute("SELECT * FROM quarantine ORDER BY offset DESC LIMIT 25").fetchall()
    return {**scope(producer, stream.policy), "reference_ready": reference_ready(db, stream),
            "review_policies": policies(db, stream.review_budget, enabled=bool(producer.get("labels")) and not stream.review_error),
            "replay_groups": replay_groups(db, producer, stream.policy, bool(producer.get("labels")) and not stream.review_error),
            "counts": counts, "quarantine": [dict(r) for r in rejected],
            "reconciliation": stream.reconciliation(db), "changes": [dict(row) for row in changes],
            "source": {"type": "historical_replay", "file": Path(producer.get("csv") or "").name,
                       "speed": producer.get("speed"), "labels_available": bool(producer.get("labels")),
                       "first_date": day_to_date(first_clock // DAY) if first_clock is not None else None,
                       "last_date": day_to_date(last_clock // DAY) if last_clock is not None else None},
            "exceptions": [dict(row) for row in rows], "run_id": stream.run_id,
            "model": stream.model, "bundle_hash": stream.bundle_hash, "cassandra": bool(stream.cassandra_port),
            "threshold": get_state(db, "threshold", stream.default_threshold), "default_threshold": stream.default_threshold}


def quality(db, labels_enabled):
    receipt = dict(db.execute("""
        SELECT count(*) AS observed, count(*) FILTER (WHERE e.transaction_id IS NULL) AS missing_id,
               count(*) FILTER (WHERE NOT coalesce(
                   e.event_time_ms = ? + 1000 * e.transaction_dt, 0)) AS unusable_time,
               count(*) FILTER (WHERE e.amount IS NULL) AS missing_amount
        FROM events e WHERE e.source_seen=1
    """, (REPLAY_EPOCH_MS,)).fetchone())
    totals = get_state(db, "totals", {})
    checks = get_state(db, "verification", {}) if labels_enabled else {}
    waiting = pending_counts(db)
    scored = totals.get("scored", 0) - waiting["unmatched_scored"]
    matched = sum(checks.get(name, 0) for name in ("tp", "fp", "tn", "fn"))
    unavailable = checks.get("unavailable", 0) if labels_enabled else scored
    return {"receipt": receipt, "reasons": matched_reasons(db, waiting),
            "verification": {"scored": scored, "matched": matched, "unavailable": unavailable,
                             "pending": max(0, scored - unavailable - matched)}}


def insights(stream, params):
    view = params.get("view", ["executive"])[-1]
    if view not in {"executive", "portfolio", "operations", "audit", "quality"}:
        raise ValueError("Góc nhìn không hợp lệ.")
    with closing(stream.connect()) as db:
        db.execute("BEGIN")
        if view == "operations":
            return {**operations(db, bool(stream.cassandra_port)), "capacity":capacity(db,stream)}
        if view == "audit":
            return audit(db, stream)
        if view == "quality":
            return quality(db, bool(stream.producer().get("labels")) and not stream.review_error)
        meta, window, first_clock, through = bounds(db, params)
        if view == "portfolio":
            return {**meta, **portfolio(db, window)}
        grain = params.get("grain", ["day"])[-1]
        if grain not in CALENDAR_GRAINS:
            raise ValueError("Kỳ tổng hợp không hợp lệ.")
        result = {**meta, "reference_ready": reference_ready(db, stream), **executive(db, window, first_clock, through, grain)}
        if params.get("comparison", [""])[-1] == "elapsed_month":
            result["month_comparison"] = month_comparison(
                db, window, first_clock, through, params.get("from", [""])[-1])
        return result
