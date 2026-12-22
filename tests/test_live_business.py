from contextlib import closing
from datetime import date
from tempfile import TemporaryDirectory
from pathlib import Path
import unittest
from unittest.mock import patch

from live_fixture import POLICY

from p3.csv_replay import REPLAY_EPOCH_MS
from p3.live_business import insights
from p3.live_explore import EPOCH, explore
from p3.live_review import DAY
from p3.live_stream import LiveStream, put_state


class LiveBusinessTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch("p3.live_stream.scoring_model", return_value=POLICY))
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.stream = LiveStream(Path(folder.name), "live-test", "127.0.0.1:1", 19042, 100)
        self.clock = (date(2018, 4, 1) - EPOCH).days * DAY + 3600
        self.host = 1_765_000_000_000
        with closing(self.stream.connect()) as db, db:
            put_state(db, "first_event_clock", 0)
            put_state(db, "event_clock", self.clock)
            for offset, (day, transaction, product, amount, status, label) in enumerate((
                (0, 11, "W", 100, "SCORED", 1),
                (6, 12, "H", 20, "SCORED", 0),
                (7, 13, "H", None, "SCORED", None),
                (7, 12, "H", 900, "DLQ", None),
                (89, 14, "W", 300, None, None),
                (90, 15, "S", 40, "SCORED", 1),
            )):
                source_ms = self.host + offset * 500
                decision_ms = source_ms + 40 if status else None
                db.execute("""
                    INSERT INTO events (offset, day, transaction_id, transaction_dt, event_time_ms, product, amount,
                        status, verification_label, verification_checked, score, kafka_ms, commit_seen_ms, stored_ms,
                        duration_ms, stored)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (offset, day, transaction, day * DAY, REPLAY_EPOCH_MS + day * DAY * 1000, product, amount,
                      status, label, int(label is not None), .9 if status == "SCORED" else None, source_ms,
                      decision_ms, source_ms + 80 if status == "SCORED" and offset != 5 else None,
                      15 if status == "SCORED" else None, int(status == "SCORED" and offset != 5)))
            db.execute("INSERT INTO events(offset, day, transaction_id, transaction_dt, event_time_ms, amount, kafka_ms) "
                       "VALUES (6, 90, 16, ?, ?, 500, ?)", (90 * DAY, 456, self.host + 3000))
            db.execute("INSERT INTO alerts(offset, threshold, score) VALUES (0,.7,.9)")
            db.execute("UPDATE events SET source_seen=1")
            put_state(db, "totals", {"input_seen": 7, "scored": 4, "dlq": 1, "stored": 3})
            put_state(db, "dlq_reasons", {"DUPLICATE": 1})

    def read(self, **params):
        return insights(self.stream, {key: [value] for key, value in params.items()})

    def test_calendar_periods_keep_same_totals_and_mark_partial_periods(self):
        expected = {"day": 91, "week": 13, "month": 4, "quarter": 2}
        for grain, size in expected.items():
            with self.subTest(grain=grain):
                output = self.read(grain=grain)
                self.assertEqual(len(output["periods"]), size)
                self.assertEqual(output["totals"]["amount"], 460)
                self.assertEqual(output["totals"]["transactions"], 5)
                self.assertEqual(output["totals"]["amount_count"], 4)
                self.assertEqual(output["totals"]["scored"], 4)
                self.assertTrue(output["periods"][-1]["partial"])
        quarter = self.read(grain="quarter")
        self.assertFalse(quarter["periods"][0]["partial"])
        self.assertEqual(quarter["periods"][1]["start"], "2018-04-01")
        week = self.read(grain="week")["periods"]
        self.assertEqual((week[0]["start"], week[0]["amount"]), ("2018-01-01", 120))
        self.assertEqual((week[1]["start"], week[1]["transactions"]), ("2018-01-08", 1))

    def test_same_elapsed_month_uses_only_equal_completed_days_with_coverage(self):
        may_first = (date(2018, 5, 1) - EPOCH).days
        with closing(self.stream.connect()) as db, db:
            put_state(db, "event_clock", (may_first + 2) * DAY + 3600)
            db.execute("""
                INSERT INTO events(offset, transaction_id, transaction_dt, day, event_time_ms, amount, kafka_ms, source_seen)
                VALUES(7,17,?,?,?,?,?,1)
            """, (may_first * DAY, may_first, REPLAY_EPOCH_MS + may_first * DAY * 1000, 62, self.host + 4000))
        params = {"from": "2018-05-01", "to": "2018-05-31", "comparison": "elapsed_month"}
        self.assertEqual(self.read(**{**params, "to":"2018-05-01"})["month_comparison"]["days"],1)
        result = self.read(**params)["month_comparison"]
        self.assertEqual((result["days"], result["current"]["amount"], result["previous"]["amount"]), (2, 62, 40))
        with closing(self.stream.connect()) as db, db:
            put_state(db, "first_event_clock", 90 * DAY + 1)
        self.assertIsNone(self.read(**params)["month_comparison"])

    def test_range_and_portfolio_exclude_duplicate_even_if_original_is_in_prior_week(self):
        span = {"from": "2018-01-08", "to": "2018-01-08"}
        ledger_period = self.read(**span)
        self.assertEqual(ledger_period["totals"]["transactions"], 1)
        self.assertEqual(ledger_period["totals"]["amount_count"], 0)
        products = self.read(view="portfolio")["products"]
        self.assertEqual([(r["product"], r["amount"], r["scored"]) for r in products],
                         [("W", 400, 1), ("S", 40, 1), ("H", 20, 2)])
        self.assertEqual(self.read(**{"from": "2019-01-01"})["periods"], [])
        for params in ({"grain": "hour"}, {"view": "unknown"},
                       {"from": "2018-02-01", "to": "2018-01-01"}):
            with self.assertRaises(ValueError):
                self.read(**params)

    def test_data_quality_counts_source_fields_and_unavailable_verification(self):
        output = self.read(view="quality")
        self.assertEqual(output["receipt"], {"observed": 7, "missing_id": 0, "unusable_time": 1, "missing_amount": 1})
        self.assertEqual(output["verification"], {"scored": 4, "matched": 0, "unavailable": 4, "pending": 0})
        self.assertEqual(output["reasons"], {"DUPLICATE": 1})

    def test_ops_use_wall_clock_and_audit_retains_changes_without_double_counting(self):
        ops = self.read(view="operations")
        self.assertEqual(len(ops["minutes"]), 30)
        self.assertEqual((sum(r["received"] for r in ops["minutes"]), sum(r["decided"] for r in ops["minutes"]),
                          sum(r["stored"] for r in ops["minutes"])), (7, 5, 3))
        self.assertEqual(ops["latency"]["kafka_to_cassandra"]["p95"], 80)
        self.assertEqual(ops["counts"]["awaiting_storage"], 1)
        self.stream.set_threshold(.6)
        self.stream.set_threshold(.6)
        self.stream.set_threshold(.8)
        audit = self.read(view="audit")
        counts = audit["counts"]
        self.assertEqual(counts["received"], counts["scored"] + counts["dlq"] + counts["unresolved"])
        self.assertEqual([row["applied"] for row in audit["changes"]], [.8, .6])
        self.assertEqual(audit["threshold"], .8)
        day = explore(self.stream, {"view": ["risk"], "date": ["2018-01-01"]})
        self.assertEqual(day["evaluation"], {"checked_alerts": 1, "detected": 1})
        self.assertEqual(day["candidates"][0]["transaction_id"], "11")


if __name__ == "__main__":
    unittest.main()
