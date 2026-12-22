"""Paired moving-block bootstrap of the change in average precision."""
import numpy as np


class RankedAveragePrecision:
    """Reuse score order and tie groups when resampling the same transactions."""

    def __init__(self, labels, scores, day_index):
        self.order = np.argsort(-scores, kind="stable")
        ordered = scores[self.order]
        self.starts = np.r_[0, np.flatnonzero(ordered[1:] != ordered[:-1]) + 1]
        self.labels = labels[self.order]
        self.days = day_index[self.order]

    def measure(self, day_weights):
        weights = day_weights[self.days]
        positive = np.add.reduceat(weights * self.labels, self.starts)
        total_positive = int(positive.sum())
        if total_positive == 0 or total_positive == weights.sum():
            return None
        cumulative_total = np.cumsum(np.add.reduceat(weights, self.starts))
        cumulative_positive = np.cumsum(positive)
        included = positive > 0
        return float(np.dot(positive[included],
                            cumulative_positive[included] / cumulative_total[included]) / total_positive)


def paired_ap_interval(labels, baseline, candidate, days, *, block_days, resamples, seed):
    """Sample overlapping consecutive-day blocks, truncating to the original span."""
    if not (len(labels) == len(baseline) == len(candidate) == len(days) and len(days)):
        raise ValueError("paired bootstrap requires equal and nonempty inputs")
    day_index = days - days.min()
    span = int(day_index.max()) + 1
    if not 1 <= block_days <= span or resamples < 1:
        raise ValueError("invalid bootstrap span or resampling budget")

    models = [RankedAveragePrecision(labels, values, day_index) for values in (baseline, candidate)]
    starts = span - block_days + 1
    draws = (span + block_days - 1) // block_days
    offsets = np.arange(block_days)
    rng = np.random.default_rng(seed)
    observations = []
    for _ in range(resamples):
        chosen = (rng.integers(starts, size=draws)[:, None] + offsets).ravel()[:span]
        weights = np.bincount(chosen, minlength=span)
        control, treatment = (model.measure(weights) for model in models)
        if control is not None and treatment is not None:
            observations.append(treatment - control)

    bounds = np.quantile(observations, [0.025, 0.975]).tolist() if observations else None
    return {
        "method": "paired_non_circular_moving_blocks_percentile",
        "interval_95_percent": bounds, "resamples_requested": resamples,
        "resamples_valid": len(observations), "seed": seed,
        "block_days": block_days, "day_span": span, "observed_days": len(np.unique(days)),
        "overlapping_block_starts": starts, "equivalent_non_overlapping_blocks": span / block_days,
    }
