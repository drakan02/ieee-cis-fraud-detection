import unittest

from p3.scarff_live import DAY, Investigation


class MemoryProjection:
    def __init__(self):
        self.days = {}
        self.labels = []

    def record(self, run, day, offset, event, decision, history, alerts):
        self.days[day] = {"day": day, "closed": False, "alerts": alerts}

    def close_day(self, run, day, alerts):
        self.days[day] = {"day": day, "closed": True, "alerts": alerts}

    def read_rankings(self, run):
        return list(self.days.values())

    def release_label(self, run, source, available, event, value, review_id):
        self.labels.append((source, available, event, value, review_id))


class LiveInvestigationTest(unittest.TestCase):
    def test_top_proxy_day_rollover_and_label_maturity(self):
        store = MemoryProjection()
        example = Investigation(store, "run", dict.fromkeys("abcde", 1), budget=2)
        stream = [
            ("a", 1, "card-1", .5),
            ("b", 2, "card-1", .9),
            ("c", 3, "card-2", .9),
            ("d", 4, "card-3", .6),
            ("e", DAY + 1, "card-2", .8),
        ]
        for offset, (name, dt, proxy, score) in enumerate(stream):
            example.record(offset, {"event_id": name, "transaction_dt": dt},
                           {"decision_status": "SCORED", "score": score}, {"entity_proxy": proxy})
        day_zero, day_one = store.read_rankings("run")
        self.assertFalse(day_zero["closed"])
        self.assertFalse(day_one["closed"])
        self.assertEqual([row["event_id"] for row in day_zero["alerts"]], ["b", "c"])
        self.assertEqual(store.labels, [])

        example.finish()
        self.assertTrue(store.days[0]["closed"])
        self.assertTrue(store.days[1]["closed"])
        self.assertEqual([(label[0], label[2]) for label in store.labels],
                         [("review-feedback", "b"), ("review-feedback", "c")])
        example.advance_day()
        self.assertEqual(store.labels[-1][:3], ("review-feedback", 3 * DAY, "e"))
        for _ in range(4):
            example.advance_day()
        self.assertEqual(example.snapshot()["released_labels"]["delayed-labels"], 0)
        example.advance_day()
        self.assertEqual(example.snapshot()["released_labels"]["delayed-labels"], 4)
        example.advance_day()
        self.assertEqual(example.snapshot()["pending_labels"], 0)
        self.assertEqual(example.snapshot()["released_labels"], {"review-feedback": 3, "delayed-labels": 5})
