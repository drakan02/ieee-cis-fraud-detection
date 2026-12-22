"""Compare individual learners and fixed blends at one prespecified recall target."""
import json
from pathlib import Path
from time import monotonic

import numpy as np
import xgboost as xgb

from train_recall import BASE, CANDIDATES, CUT, ROOT, TARGET, THREADS, dt, policy, report

BLENDS = {
    "blend-depths": {"snapshot-d5": .5, "snapshot-d7": .5},
    "blend-weighted": {"snapshot-d7": .5, "snapshot-d5-weighted": .5},
    "blend-three": {"snapshot-d5": .3, "snapshot-d7": .45, "snapshot-d5-weighted": .25},
}

def main():
    begin = monotonic()
    results = json.loads((ROOT / "selection.json").read_text())
    data = np.load(ROOT / "labels.npz")
    labels, clocks, baseline = (data[k] for k in ("labels", "clocks", "original"))
    matrix = np.load(ROOT / "matrix.npy", mmap_mode="r")
    start, end, test = (int(np.searchsorted(clocks, dt(CUT[k])))
                        for k in ("policy_from", "policy_end_exclusive", "holdout_from"))
    development = slice(start, end)
    holdout = slice(test, None)
    ydev = labels[development]
    boosters = {name: xgb.Booster({"nthread": THREADS}, model_file=ROOT / f"{name}.ubj") for name in CANDIDATES}
    members = {name: {name: 1.0} for name in CANDIDATES} | BLENDS | {"b2-retuned": {"b2": 1.0}}

    def predictions(regime):
        return {"b2": baseline[regime], **{
            name: booster.inplace_predict(matrix[regime], validate_features=False)
            for name, booster in boosters.items()
        }}

    def combine(pool, weights):
        return sum(np.asarray(pool[name], dtype=np.float64) * weight for name, weight in weights.items())

    dev = predictions(development)
    operating = {name: policy(ydev, combine(dev, weights)) for name, weights in members.items()}
    elected = min(members, key=lambda name: (
        operating[name]["alerts"], len(members[name]), -operating[name]["average_precision"]
    ))
    selected = {
        "scope": "retrospective chronological labeled IEEE-CIS replay, not an evaluation of official test",
        "sources": {
            "SCARFF": "https://arxiv.org/abs/1709.08920",
            "Dal Pozzolo et al.": "https://doi.org/10.1109/TNNLS.2017.2736643",
            "IEEE-CIS winning team": "https://www.kaggle.com/solution-write-up-documentation",
            "Project 2": "local README and temporal OOF stack; no Project 2 score artifacts used for fitting",
        },
        "splits_utc": CUT, "policy_recall_target": TARGET,
        "selection_rule": "fewest alerts at the prespecified recall on the policy window; tie break fewer members then AP",
        "candidates": {name: {"members": weights, "policy": operating[name]} for name, weights in members.items()},
        "winner": elected, "weights": members[elected], "threshold": operating[elected]["threshold"],
        "training_recipes": {name: {k: results["policy_candidates"][name][k] for k in ("rounds", "params")}
                             for name in CANDIDATES},
    }
    # Policy and membership are fixed on disk before reading any holdout predictions here.
    lock = ROOT / "recall-selection.json"
    with lock.open("x") as f:
        json.dump(selected, f, indent=2)
        f.write("\n")
    print("Locked model and threshold:", elected, operating[elected], flush=True)
    frozen_threshold = json.loads((BASE / "bundle.json").read_text())["policy"]["threshold"]
    yh = labels[holdout]
    final_scores = combine(predictions(holdout), members[elected])
    days = clocks[holdout] // 86400
    first_day = int(days[0])
    newest_day = int(days[-1])
    for_date = lambda day: (np.datetime64("2018-01-01") + np.timedelta64(int(day), "D")).astype(str)
    final = {**selected, "holdout_metrics": {
        "chosen": report(yh, final_scores, selected["threshold"]),
        "b2_current": report(yh, baseline[holdout], frozen_threshold),
        "b2_same_goal": report(yh, baseline[holdout], operating["b2-retuned"]["threshold"]),
    }, "holdout_by_week": [], "holdout_first_utc": for_date(first_day), "holdout_last_utc": for_date(newest_day)}
    for first in range(first_day, newest_day + 1, 7):
        j = (days >= first) & (days < first + 7)
        final["holdout_by_week"].append({"from": for_date(first), "to": for_date(min(newest_day, first + 6)),
                                         **report(yh[j], final_scores[j], selected["threshold"])})
    (ROOT / "recall-report.json").write_text(json.dumps(final, indent=2) + "\n")
    print(json.dumps(final["holdout_metrics"], indent=2), "seconds", monotonic()-begin, flush=True)

if __name__ == "__main__":
    main()
