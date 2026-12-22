from contextlib import closing
import json
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from live_fixture import POLICY

from p3.csv_replay import REPLAY_EPOCH_MS
from p3.live_explore import HOUR, explore, hourly_intake
from p3.live_review import DAY
from p3.live_stream import LiveStream, put_state


class LiveExploreTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch("p3.live_stream.scoring_model", return_value=POLICY))
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        self.stream = LiveStream(root, "live-test", "127.0.0.1:1", None, 100)
        (root / "producer.json").write_text(json.dumps({"labels": "sample.parquet"}))
        with closing(self.stream.connect()) as db, db:
            db.executemany("""
                INSERT INTO events (offset, transaction_id, transaction_dt, day, status, score, stored,
                                    verification_checked, verification_label)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, [(i, i + 1000, DAY + 3600, 1, "SCORED", .3, 1, 0, None) for i in range(55)] + [
                (55, 1055, 2 * DAY - 1, 1, "SCORED", 1, 1, 1, 1),
                (56, 1056, 2 * DAY - 1, 1, "DLQ", None, 0, 0, None),
                (57, 1057, 2 * DAY, 2, None, None, 0, 0, None),
                (58, 1058, 2 * DAY + 500, 2, "SCORED", .28, 0, 0, None),
                (59, 1059, None, None, "DLQ", None, 0, 0, None),
            ])
            db.execute("UPDATE events SET source_seen=1")
            db.execute("UPDATE events SET reason='DUPLICATE' WHERE offset=56")
            db.execute("INSERT INTO alerts(offset,threshold,score) VALUES (55,.72,1)")

    def query(self, **params):
        return explore(self.stream, {key: [str(value)] for key, value in params.items()})

    def test_csv_uses_one_snapshot_and_all_pages(self):
        import csv
        import io
        with closing(self.stream.connect()) as db, db:
            db.execute("UPDATE events SET product=? WHERE offset=55", ("A, B\nline",))
            db.execute("UPDATE events SET product=? WHERE offset=54", ("=2+2",))

        class ConcurrentExport(io.StringIO):
            injected = False
            def write(out, value):
                if not out.injected:
                    out.injected = True
                    with closing(self.stream.connect()) as db, db:
                        db.execute("INSERT INTO events(offset,source_seen,day,status) VALUES(90,1,1,'SCORED')")
                return super().write(value)
        output = ConcurrentExport()
        explore(self.stream, {"date":["2018-01-02"],"status":["SCORED"],"before":["4"]},export=output)
        output.seek(0)
        rows = list(csv.DictReader(output))
        self.assertEqual([int(row["offset"]) for row in rows], list(range(55,-1,-1)))
        self.assertEqual(rows[0]["product"], "A, B\nline")
        self.assertEqual(rows[1]["product"], "'=2+2")
        self.assertEqual(self.query(date="2018-01-02")["rows"][0]["offset"],90)
        for status, expected in [("awaiting_decision",57), ("awaiting_storage",58)]:
            self.assertEqual([row["offset"] for row in self.query(date="2018-01-03",status=status)["rows"]],[expected])

    def test_saved_view_reads_the_same_session_without_writing(self):
        archived = LiveStream(self.stream.run, self.stream.run_id, "127.0.0.1:1", None, 100,
                              read_only=True)
        self.assertTrue(archived.ready.is_set())
        self.assertFalse(archived.worker.is_alive())
        self.assertEqual(archived.snapshot()["phase"], "stored")
        self.assertEqual(archived.session_id, self.stream.session_id)
        self.assertEqual(explore(archived, {}), explore(self.stream, {}))
        with closing(archived.connect()) as db, self.assertRaises(sqlite3.OperationalError):
            db.execute("DELETE FROM events")

    def test_global_lookup_and_latest_ledger_can_cross_days(self):
        result = self.query(transaction_id=1055)
        self.assertIsNone(result["date"])
        self.assertEqual([row["offset"] for row in result["rows"]], [55])
        recent = self.query(scope="all")
        self.assertEqual([row["offset"] for row in recent["rows"][:4]], [59, 58, 57, 56])
        self.assertEqual(self.query(transaction_id=1055, date="2018-01-03")["rows"], [])

    def test_intake_counts_and_drills_to_the_same_unique_transactions(self):
        with closing(self.stream.connect()) as db, db:
            db.execute("DELETE FROM events")
            db.executemany("""
                INSERT INTO events(offset, transaction_id, transaction_dt, day, event_time_ms,kafka_ms,source_seen)
                VALUES(?,?,?,?,?,100,1)
            """, [(offset, txid, dt, dt // DAY, REPLAY_EPOCH_MS + dt * 1000)
                  for offset, txid, dt in ((60, 1, DAY + 5), (61, 1, DAY + 3601), (62, 2, DAY + 3610),
                                          (63, 3, 2 * DAY + 10))])
            put_state(db, "first_event_clock", DAY + 5)
            put_state(db, "event_clock", 2 * DAY + 10)
        result = self.query(view="intake", date="2018-01-02")
        self.assertEqual(result["total"], 2)
        self.assertEqual(result["hours"][0]["coverage"], "partial")
        self.assertEqual(result["hours"][1]["count"], 1)
        drilldown = self.query(date="2018-01-02", hour=1, source="intake")
        self.assertEqual([row["offset"] for row in drilldown["rows"]], [62])
        latest_day = self.query(view="intake", scope="day")
        self.assertEqual(latest_day["date"], "2018-01-03")
        self.assertEqual(latest_day["hours"][1]["coverage"], "unobserved")

    def test_alert_distribution_splits_near_threshold_and_keeps_original_alerts(self):
        self.stream.set_threshold(.045)
        with closing(self.stream.connect()) as db, db:
            db.execute("UPDATE events SET score=.044 WHERE offset=0")
            db.execute("UPDATE events SET score=.045 WHERE offset=1")
            db.execute("INSERT INTO alerts(offset,threshold,score) VALUES(0,.04,.044),(1,.045,.045)")
        result = self.query(view="alerts", date="2018-01-02")
        bins = result["distribution"]["bins"]
        self.assertEqual(result["threshold"], .045)
        self.assertEqual(result["counts"]["alerts"], 3)
        self.assertEqual(next(row["alerted"] for row in bins if row["high"] == .045), 1)
        self.assertEqual(next(row["alerted"] for row in bins if row["low"] == .045), 1)

    def test_daily_ledger_filters_and_pages_across_simulated_midnight(self):
        default = self.query()
        self.assertEqual(default["first_date"], "2018-01-02")
        self.assertEqual(default["last_date"], "2018-01-03")
        self.assertEqual(default["date"], "2018-01-03")
        self.assertEqual([row["offset"] for row in default["rows"]], [58, 57])
        page_one = self.query(date="2018-01-02")
        page_two = self.query(date="2018-01-02", before=page_one["next_before"])
        self.assertEqual([row["offset"] for page in (page_one, page_two) for row in page["rows"]],
                         list(range(56, -1, -1)))
        self.assertIsNone(page_two["next_before"])
        match = self.query(date="2018-01-02", status="DLQ", transaction_id=1056)
        self.assertEqual([row["offset"] for row in match["rows"]], [56])
        self.assertEqual(match["rows"][0]["transaction_id"], "1056")
        self.assertEqual(self.query(date="2018-01-02", transaction_id=1057)["rows"], [])
        self.assertEqual(self.query(date="2018-01-04")["rows"], [])
        self.assertEqual(len(self.query(date="2018-01-03", status="pending")["rows"]), 2)

    def test_charts_measure_only_selected_day_and_include_maximum_score(self):
        first = self.query(view="traffic", date="2018-01-02")
        self.assertEqual(len(first["hours"]), 24)
        self.assertEqual(first["hours"][1]["scored"], 55)
        self.assertEqual(first["hours"][23]["received"], 2)
        self.assertEqual(first["counts"], {"received": 57, "scored": 56, "dlq": 1, "pending": 0,
                                           "awaiting_decision": 0, "awaiting_storage": 0})
        self.assertEqual(first["reasons"], [{"reason": "DUPLICATE", "count": 1}])
        second = self.query(view="traffic", date="2018-01-03")
        self.assertEqual(second["hours"][0]["pending"], 1)
        self.assertEqual(second["counts"]["received"], 2)
        risk = self.query(view="risk", date="2018-01-02")
        self.assertEqual(risk["bins"][9], {"bucket": 9, "scored": 1, "alerted": 1})
        self.assertEqual(risk["counts"], {"scored": 56, "alerted": 1, "verified": 1, "confirmed": 1,
                                          "unavailable": 0, "pending": 55})

    def test_recent_intake_follows_csv_clock_and_matches_hour_drilldown(self):
        first = DAY
        clock = 2 * DAY + HOUR + 115
        start = clock // HOUR * HOUR - 23 * HOUR
        with closing(self.stream.connect()) as db, db:
            for offset, dt in enumerate((start - 1, start, start + HOUR - 1, 2 * DAY, clock, clock + 1), 100):
                db.execute("""
                    INSERT INTO events(offset, transaction_dt, day, event_time_ms, kafka_ms)
                    VALUES (?, ?, ?, ?, ?)
                """, (offset, dt, dt // DAY, REPLAY_EPOCH_MS + dt * 1000, 2_000_000 + offset))
            db.execute("INSERT INTO events(offset,transaction_dt,day,event_time_ms) VALUES(210, ?, 2, 987)", (clock,))
            db.execute("INSERT INTO events(offset,transaction_dt,day) VALUES(211, ?, 2)", (clock,))
            intake = hourly_intake(db, first, clock)
            db.execute("UPDATE events SET kafka_ms=kafka_ms+500000")
            self.assertEqual(hourly_intake(db, first, clock), intake)

        self.assertEqual(len(intake["hours"]), 24)
        self.assertEqual(intake["through_ms"], REPLAY_EPOCH_MS + clock * 1000)
        self.assertEqual(intake["hours"][0], {"start_ms": REPLAY_EPOCH_MS + start * 1000,
                                             "coverage": "observed", "count": 2})
        self.assertEqual(intake["hours"][1]["count"], 0)
        self.assertEqual(intake["hours"][-1]["count"], 1)
        self.assertEqual(intake["hours"][-1]["coverage"], "partial")
        self.assertEqual(intake["total"], 4)
        drill = self.query(date="2018-01-02", hour=2)
        self.assertEqual({row["offset"] for row in drill["rows"]}, {101, 102})
        self.assertEqual([row["offset"] for row in self.query(date="2018-01-03", hour=0)["rows"]], [103])

    def test_recent_intake_distinguishes_unknown_zero_and_partial_hours(self):
        clock = 2 * DAY + 2 * HOUR + 5
        with closing(self.stream.connect()) as db:
            self.assertEqual(hourly_intake(db, None, None)["hours"], [])
            intake = hourly_intake(db, 2 * DAY + 7, clock)
        self.assertEqual(intake["hours"][-4]["count"], None)
        self.assertEqual(intake["hours"][-4]["coverage"], "unobserved")
        self.assertEqual(intake["hours"][-3]["coverage"], "partial")
        self.assertEqual(intake["hours"][-2]["coverage"], "observed")
        self.assertEqual(intake["hours"][-2]["count"], 0)
        self.assertEqual(intake["hours"][-1]["coverage"], "partial")

    def test_review_queue_filters_and_pages_at_same_score(self):
        with closing(self.stream.connect()) as db, db:
            db.execute("INSERT INTO alerts(offset,threshold,score) SELECT offset, .2, score FROM events WHERE offset<55")
            db.execute("UPDATE events SET verification_checked=1, verification_label=0 WHERE offset=54")
        query = {"date": "2018-01-02", "view": "queue"}
        first = self.query(**query)
        second = self.query(**query, before=first["next_before"])
        self.assertEqual(first["counts"], {"alerts": 56, "pending": 54, "fraud": 1,
                                          "legitimate": 1, "unavailable": 0})
        self.assertEqual([row["offset"] for result in (first, second) for row in result["rows"]],
                         list(range(55, -1, -1)))
        self.assertEqual(self.query(**query, review="pending")["filtered"], 54)
        self.assertEqual(self.query(**query, review="legitimate")["rows"][0]["offset"], 54)
        self.assertEqual(self.query(**query, review="fraud")["rows"][0]["offset"], 55)
        self.assertIsNone(second["next_before"])
        with self.assertRaises(ValueError):
            self.query(**query, review="unsupported")

    def test_bad_dates_and_filters_are_rejected(self):
        for params in ({"date": "2018-02-29"}, {"date": "20180102"}, {"before": -1},
                       {"status": "unknown"}, {"transaction_id": "1056x"}, {"view": "unknown"}, {"hour": 24}):
            with self.subTest(params=params), self.assertRaises(ValueError):
                self.query(**params)


if __name__ == "__main__":
    unittest.main()
