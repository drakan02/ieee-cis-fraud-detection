from dataclasses import replace
import json
from pathlib import Path
import unittest

from p3.dataset import content_hash
from p3.history import Arrival, HistoryEvent, arrival_schedule, history_spec, replay


FIXTURE = json.loads((Path(__file__).parent / "fixtures/history-a.json").read_text())


def _fixture_input():
    warmup = [HistoryEvent(*values) for values in FIXTURE["warmup"]]
    arrivals = [Arrival(offset, dt, HistoryEvent(*values))
                for offset, (dt, values) in enumerate(FIXTURE["arrivals"])]
    return warmup, arrivals


class HistoryReferenceTest(unittest.TestCase):
    def test_golden_arrivals_warmup_and_state(self):
        warmup, arrivals = _fixture_input()
        results = list(replay(arrivals, warmup=warmup, allowed_lateness_seconds=FIXTURE["allowed_lateness_seconds"]))
        self.assertEqual([row["status"] for row in results], FIXTURE["expected_statuses"])
        names = [f"history_3600s_{metric}" for metric in FIXTURE["feature_order"]]
        for offset, expected in FIXTURE["expected_one_hour"].items():
            for field, values in expected.items():
                self.assertEqual([results[int(offset)][field][name] for name in names], values)
        self.assertEqual(results[3]["features"]["history_86400s_count"], 4)
        self.assertEqual(results[3]["features"]["history_604800s_amount_sum"], 115)
        self.assertEqual(results[9]["watermark_before"], arrivals[9].event.transaction_dt)
        self.assertEqual(results[9]["watermark_after"], results[9]["watermark_before"])
        self.assertIsNone(results[9]["features"])
        spec = history_spec()
        self.assertEqual(spec.pop("spec_hash"), content_hash(spec))
        self.assertEqual([feature["name"] for feature in spec["features"]], list(results[3]["features"]))

    def test_seeded_schedule_changes_only_observable_history(self):
        warmup, arrivals = _fixture_input()
        natural = [item.event for item in arrivals[:7]]
        ordered = arrival_schedule(natural)
        jumbled = arrival_schedule(natural, seed=42, max_jitter_seconds=5_400)
        self.assertEqual(jumbled, arrival_schedule(reversed(natural), seed=42, max_jitter_seconds=5_400))
        self.assertNotEqual([item.event.key for item in ordered], [item.event.key for item in jumbled])
        expected = list(replay(ordered, warmup=warmup))
        changed = list(replay(jumbled, warmup=warmup))
        by_id = {row["transaction_id"]: row for row in expected}
        self.assertTrue(any(row["features"] != by_id[row["transaction_id"]]["features"] for row in changed))

        cutoff = 4
        tail = [replace(arrival, event=replace(arrival.event, amount=3_000))
                for arrival in arrivals[cutoff:]]
        self.assertEqual(list(replay(arrivals[:cutoff] + tail, warmup=warmup))[:cutoff],
                         list(replay(arrivals[:cutoff], warmup=warmup)))
        nan_event = replace(arrivals[0].event, amount=float("nan"))
        nan_arrival = replace(arrivals[0], event=nan_event)
        self.assertEqual(list(replay([nan_arrival, *arrivals[1:]], warmup=warmup)),
                         list(replay(arrivals, warmup=warmup)))

    def test_long_window_boundaries(self):
        anchor = 604_800
        events = [
            HistoryEvent(0, 1, 11, 22, 1),
            HistoryEvent(anchor - 86_401, 2, 11, 22, 2),
            HistoryEvent(anchor - 86_400, 3, 11, 22, 3),
            HistoryEvent(anchor, 4, 11, 22, 4),
            HistoryEvent(anchor + 1, 5, 11, 22, 5),
        ]
        results = list(replay(arrival_schedule(events)))
        self.assertEqual(results[3]["features"]["history_604800s_amount_sum"], 6)
        self.assertEqual(results[4]["features"]["history_604800s_amount_sum"], 9)
        self.assertEqual(results[3]["features"]["history_86400s_amount_sum"], 3)
        self.assertEqual(results[4]["features"]["history_86400s_amount_sum"], 4)


if __name__ == "__main__":
    unittest.main()
