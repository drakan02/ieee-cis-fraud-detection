"""Acceptance checks shared by the isolated live and S3 runners."""
from collections import Counter
from contextlib import closing
import json
from math import ceil
from pathlib import Path
import sqlite3

RATE = 50
MEASURE = 3600
WARMUP = 300
WINDOW = 10
MAX_GAP_MS = 1000
RATE_TOLERANCE = .05


def load_check(times, warmup, rate):
    if type(rate) is not int or rate <= 0 or not 0 <= warmup < len(times) or any(type(t) is not int for t in times):
        raise ValueError("Invalid offered rate or warmup")
    ticks = times[warmup:]
    gaps = [b-a for a,b in zip(times, times[1:])]
    span = (ticks[-1]-ticks[0])/1000 + 1/rate
    warm = (ticks[0]-times[0])/1000
    expected = rate * WINDOW
    def check_windows(sample):
        if not sample:
            return True
        bins = Counter((t-sample[0])//(WINDOW*1000) for t in sample)
        return all(abs(bins[i]-expected) <= expected * RATE_TOLERANCE
                   for i in range(len(sample)//expected))
    good_windows = check_windows(ticks) and check_windows(times[:warmup])
    checks = {"target": rate == RATE, "warmup": (warmup >= rate*WARMUP and warm >= WARMUP - 1/rate
                      and abs(warm - warmup/rate) <= warmup/rate * .01),
              "duration": span >= MEASURE - 1/rate and len(ticks) >= rate*MEASURE,
              "ordered": min(gaps, default=0) >= 0, "max_gap": max(gaps, default=0) <= MAX_GAP_MS,
              "overall": span > 0 and abs(len(ticks)/span-rate) <= rate * .01,
              "windows": good_windows}
    return {"passed": all(checks.values()), "checks": checks, "rate": rate, "observed": len(ticks)/span if span > 0 else None,
            "measurement_rows":len(ticks), "warmup_seconds":warm, "seconds":span,
            "max_gap_ms":max(gaps, default=0), "window_seconds":WINDOW, "tolerance":RATE_TOLERANCE}


def repeats(reports):
    groups = {(r.get("profile"),r.get("config_hash"),r.get("events_sha256")) for r in reports}
    return (len(reports) >= 3 and len(groups) == 1 and all(next(iter(groups)))
            and len(set(r["run_id"] for r in reports)) == len(reports)
            and all(r.get("mode", "normal") == "normal" and r.get("accepted_run") and r["load"]["passed"] for r in reports))


def measured_load(wall, ticks, warmup, rate, clock):
    """Use elapsed time for pacing, retain UTC-based results to diagnose clock steps."""
    if not ticks or len(ticks) != len(wall):
        raise ValueError("missing elapsed time for offered records")
    load = load_check(ticks, warmup, rate)
    load["clock"] = clock
    load["wall_clock"] = load_check(wall, warmup, rate)
    load["wall_span_difference_ms"] = wall[-1] - wall[0] - (ticks[-1] - ticks[0])
    # nanoTime excludes machine sleep. Reject a discontinuity over the gap budget as well.
    if clock == "nanoTime":
        load["checks"]["clock_continuity"] = abs(load["wall_span_difference_ms"]) <= MAX_GAP_MS
        load["passed"] = all(load["checks"].values())
    return load


def percentiles(values):
    if not values:
        return None
    values.sort()
    return {**{f"p{p}":values[ceil(p*len(values)/100)-1] for p in (50,95,99)},
            "samples":len(values),"max":values[-1]}


def timing(db, run, cut=0):
    """cut is an ordinal in ACK order, independent of gaps in Kafka offsets."""
    series, counts, skew, missing = {}, Counter(), Counter(), Counter()
    db.execute("ATTACH DATABASE ? AS clock", ((Path(run)/"producer-acks.sqlite").resolve().as_uri()+"?mode=ro",))
    try:
        rows = db.execute("""
            SELECT p.status,p.intake,p.rpc,e.decision_ms,e.commit_seen_ms,e.stored_ms,a.ack_ms,
                   e.kafka_ms,p.attempts,e.reason,a.offered_ms FROM clock.acks a JOIN events e USING(offset)
            JOIN processing p USING(offset) ORDER BY a.offset LIMIT -1 OFFSET ?
        """, (cut,))
        for status, intake, rpc, decided, visible, stored, ack, appended, attempts, reason, offered in rows:
            counts["timeout"] += int("TIMEOUT" in (reason or ""))
            counts[status] += 1
            counts["retry"] += max(0,attempts-1)
            group = series.setdefault(status,{})
            for key, start, end in (("flink",intake,decided),("pre_rpc",intake,rpc),("rpc",rpc,decided),
                                    ("ack_to_observed",ack,visible),("ack_to_stored",ack,stored),
                                    ("append_to_observed",appended,visible), ("offer_to_ack",offered,ack),
                                    ("decided_to_observed",decided,visible), ("observed_to_stored",visible,stored)):
                if start is None or end is None:
                    missing[f"{status}.{key}"] += 1
                    continue
                if end < start:
                    skew[key] += 1
                else:
                    group.setdefault(key,[]).append(end-start)
    finally:
        db.execute("DETACH DATABASE clock")
    total = sum(counts[s] for s in series)
    rates = {s:counts[s]/total if total else None for s in ("timeout","DEFER","DLQ")}
    return {"counts":dict(counts), "rates":rates, "missing_intervals":dict(missing), "negative_intervals":dict(skew),
            "latency_ms":{s:{key:percentiles(v) for key,v in d.items()} for s,d in series.items()}}


def live_summary(run, rate, cut, mode):
    report = json.loads((run/"report.json").read_text())
    with closing(sqlite3.connect(run/"monitor.sqlite", uri=True)) as db:
        measurement = timing(db, run, cut)
        unique = db.execute("SELECT count(DISTINCT event_id) FROM events WHERE source_seen=1").fetchone()[0]
    with closing(sqlite3.connect(run/"producer-acks.sqlite")) as db:
        offers = [r[0] for r in db.execute("SELECT offered_ms FROM acks ORDER BY offset")]
        columns = {r[1] for r in db.execute("PRAGMA table_info(acks)")}
        if "offer_tick_ms" in columns:
            ticks = [r[0] for r in db.execute("SELECT offer_tick_ms FROM acks ORDER BY offset")]
            load = measured_load(offers, ticks, cut, rate, "CLOCK_BOOTTIME")
        else:
            load = load_check(offers,cut,rate)
    stats = measurement["latency_ms"].get("SCORED",{})
    rows = len(offers) - cut
    coverage = measurement["counts"].get("SCORED",0) / rows
    terminal = (report["source_complete"] and report["reconciliation"]["status"] == "matched"
                and report["offered"] == unique == len(offers))
    latency = all(k in stats and stats[k]["samples"] == measurement["counts"]["SCORED"]
                  and stats[k]["p95"] <= v and stats[k]["p99"] <= w for k,v,w in (
                      ("rpc",200,float("inf")), ("ack_to_observed",5000,10000), ("ack_to_stored",8000,15000)))
    return {"run_id":report["run_id"],"profile":"live-cassandra","load":load,"mode":mode,
            "unique_ids":unique, "offered":report["offered"], "acknowledged":len(offers),
            "scored_coverage":coverage,"coverage_ok":terminal,"latency_ok":latency,
            "accepted_run": mode=="normal" and terminal and coverage >= .999 and latency and load["passed"],
            **measurement}
