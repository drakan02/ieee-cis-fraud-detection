"""Retrospective ranking metrics on the same labeled transaction IDs."""
import numpy as np
from sklearn.metrics import average_precision_score, roc_auc_score

from p3.features import SECONDS_PER_DAY


def ranking_metrics(labels, scores, ids, timestamps, budgets, *, daily=False):
    if not (np.isfinite(scores).all() and np.logical_and(scores >= 0, scores <= 1).all()):
        raise ValueError("invalid probability scores")
    positive = int(labels.sum())
    if not 0 < positive < len(labels):
        raise ValueError("ranking metrics require both classes")
    days = timestamps // SECONDS_PER_DAY
    order = np.lexsort((ids, -scores, days))
    ordered_labels = labels[order]
    unique_days, starts, sizes = np.unique(days[order], return_index=True, return_counts=True)
    ranked = {}
    for budget in budgets:
        selected_count, hits = 0, 0
        by_day = []
        for day, start, size in zip(unique_days, starts, sizes, strict=True):
            limit = int(size) * budget // 10_000
            retrieved = int(ordered_labels[start:start + limit].sum())
            selected_count += limit
            hits += retrieved
            if daily:
                day_positive = int(ordered_labels[start:start + size].sum())
                by_day.append({
                    "relative_day": int(day), "rows": int(size), "positives": day_positive,
                    "selected": limit, "true_positives": retrieved,
                    "recall": retrieved / day_positive if day_positive else None,
                    "precision": retrieved / limit if limit else None,
                })
        result = {
            "selected": selected_count, "true_positives": hits, "recall": hits / positive,
            "precision": hits / selected_count if selected_count else None,
        }
        if daily:
            result["daily"] = by_day
        ranked[str(budget)] = result
    return {
        "rows": len(labels), "positives": positive, "coverage": 1.0,
        "average_precision": average_precision_score(labels, scores),
        "roc_auc": roc_auc_score(labels, scores), "daily_budgets_bps": ranked,
    }
