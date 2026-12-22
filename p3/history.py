"""Exact History A reference for causal feature and arrival-order fixtures."""
from bisect import bisect_left, insort
from collections import defaultdict
from dataclasses import dataclass
from math import fsum, isfinite, isnan, sqrt
import random

import numpy as np

from p3.dataset import content_hash

WINDOWS = (3_600, 86_400, 604_800)
ALLOWED_LATENESS_SECONDS = 3_600
SPEC_VERSION = "p3.history-a.v1"
STATE_VERSION = "p3.history-a.state.v1"
FEATURES = {
    "count": (["card1", "addr1"], "zero_for_valid_proxy_with_empty_history"),
    "amount_sum": (["card1", "addr1", "TransactionAmt"], "zero_without_observed_amounts"),
    "amount_mean": (["card1", "addr1", "TransactionAmt"], "null_without_observed_amounts"),
    "amount_std": (["card1", "addr1", "TransactionAmt"], "null_without_observed_amounts"),
    "gap_seconds": (["card1", "addr1"], "null_without_prior_event_in_window"),
    "amount_missing_count": (["card1", "addr1", "TransactionAmt"], "zero_without_prior_missing_amounts"),
}


def history_spec():
    features = [
        {
            "name": f"history_{window}s_{metric}",
            "dtype": "float32",
            "source_columns": [*columns, "transaction_dt", "transaction_id"],
            "availability": "previously_arrived_events_and_strictly_earlier_sort_key",
            "window": {"seconds": window, "inclusive_left": True},
            "missing_policy": f"null_for_missing_proxy_else_{missing}",
            "encoding_fit_scope": "none",
            "spec_version": SPEC_VERSION,
            "state_version": STATE_VERSION,
        } for window in WINDOWS for metric, (columns, missing) in FEATURES.items()
    ]
    spec = {
        "features": features,
        "proxy_columns": ["card1", "addr1"],
        "state_version": STATE_VERSION,
        "standard_deviation": "population_over_non_null_amounts",
        "amount_units": "raw Kaggle TransactionAmt units",
        "gap_units": "seconds since latest qualifying event",
        "parity": {"counts_gaps_and_masks": "exact", "amount_absolute_tolerance": 1e-6,
                   "amount_relative_tolerance": 1e-6},
        "float32_rounding": "IEEE 754 round to nearest, ties to even",
        "watermark": "max_seen_event_dt_minus_allowed_lateness; defer_event_dt_at_or_below_prior_watermark",
        "default_allowed_lateness_seconds": ALLOWED_LATENESS_SECONDS,
    }
    return {**spec, "spec_hash": content_hash(spec)}


def _nullable(number):
    if number is None or isnan(number):
        return None
    if not isfinite(number):
        raise ValueError("history input must be finite or null")
    return number


@dataclass(frozen=True)
class HistoryEvent:
    transaction_dt: int
    transaction_id: int
    card1: float | None
    addr1: float | None
    amount: float | None

    def __post_init__(self):
        if (type(self.transaction_dt) is not int or self.transaction_dt < 0
                or type(self.transaction_id) is not int or self.transaction_id <= 0):
            raise ValueError("invalid event time or ID")
        for name in ("card1", "addr1", "amount"):
            object.__setattr__(self, name, _nullable(getattr(self, name)))

    @property
    def key(self):
        return self.transaction_dt, self.transaction_id


@dataclass(frozen=True)
class Arrival:
    source_offset: int
    simulated_arrival_dt: int
    event: HistoryEvent


def arrival_schedule(events, *, seed=42, max_jitter_seconds=0):
    """Produce deterministic arrivals and preserve original order for exact ties."""
    if max_jitter_seconds < 0:
        raise ValueError("arrival jitter must be non-negative")
    rng = random.Random(seed)
    ranked = sorted(events, key=lambda event: event.key)
    timed = sorted(
        ((event.transaction_dt + rng.randint(0, max_jitter_seconds), index, event)
         for index, event in enumerate(ranked)),
        key=lambda row: row[:2],
    )
    return [Arrival(offset, arrival_dt, event) for offset, (arrival_dt, _, event) in enumerate(timed)]


def _window_features(observations, event_dt):
    amounts = [event.amount for event in observations if event.amount is not None]
    total = fsum(amounts)
    mean = total / len(amounts) if amounts else None
    std = sqrt(fsum((value - mean) ** 2 for value in amounts) / len(amounts)) if amounts else None
    return (
        len(observations), total, mean, std,
        event_dt - observations[-1].transaction_dt if observations else None,
        len(observations) - len(amounts),
    )


class HistoryReference:
    """Process arrivals in source order and emit immutable feature snapshots."""

    def __init__(self, allowed_lateness_seconds=ALLOWED_LATENESS_SECONDS):
        if type(allowed_lateness_seconds) is not int or allowed_lateness_seconds < 0:
            raise ValueError("allowed lateness must be a non-negative integer")
        self.allowed_lateness_seconds = allowed_lateness_seconds
        self.seen = {}
        self.keys = defaultdict(list)
        self.watermark = None

    def observe(self, event):
        if event.transaction_id in self.seen:
            status = "DUPLICATE" if self.seen[event.transaction_id] == event else "CONFLICT"
            return {"status": status, "features": None, "missing_mask": None}
        self.seen[event.transaction_id] = event
        if self.watermark is not None and event.transaction_dt <= self.watermark:
            return {"status": "DEFER_TOO_LATE", "features": None, "missing_mask": None}
        next_watermark = event.transaction_dt - self.allowed_lateness_seconds
        self.watermark = next_watermark if self.watermark is None else max(self.watermark, next_watermark)

        proxy = (event.card1, event.addr1)
        features = {}
        if None in proxy:
            features = {f"history_{window}s_{metric}": None for window in WINDOWS for metric in FEATURES}
        else:
            keys = self.keys[proxy]
            end = bisect_left(keys, event.key)
            for window in WINDOWS:
                start = bisect_left(keys, (event.transaction_dt - window, 0), hi=end)
                observations = [self.seen[key[1]] for key in keys[start:end]]
                for metric, value in zip(FEATURES, _window_features(observations, event.transaction_dt), strict=True):
                    features[f"history_{window}s_{metric}"] = None if value is None else float(np.float32(value))
            insort(keys, event.key, lo=end)
        return {
            "status": "FEATURES_READY", "features": features,
            "missing_mask": {name: value is None for name, value in features.items()},
        }


def replay(arrivals, *, warmup=(), allowed_lateness_seconds=ALLOWED_LATENESS_SECONDS):
    reference = HistoryReference(allowed_lateness_seconds)
    for event in warmup:
        reference.observe(event)
    previous_arrival = None
    for offset, arrival in enumerate(arrivals):
        if (arrival.source_offset != offset
                or (previous_arrival is not None and arrival.simulated_arrival_dt < previous_arrival)):
            raise ValueError("arrivals must be ordered by contiguous source offset and simulated arrival time")
        previous_arrival = arrival.simulated_arrival_dt
        yield {
            "source_offset": offset,
            "simulated_arrival_dt": arrival.simulated_arrival_dt,
            "transaction_id": arrival.event.transaction_id,
            "transaction_dt": arrival.event.transaction_dt,
            "watermark_before": reference.watermark,
            **reference.observe(arrival.event),
            "watermark_after": reference.watermark,
        }
