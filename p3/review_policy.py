"""Daily review differs from both a threshold alert and a top-K transaction list."""
from collections import defaultdict

DEFAULT_K = 100
POLICY = "p3.review-simulation.top-proxy.v1"
LATENESS = 3600
DAY = 86400
TRANSACTIONS_K = 250


def top_mask(scores, days, ids, k=TRANSACTIONS_K):
    import numpy as np
    if k <= 0 or len(scores) != len(days) or len(days) != len(ids) or (days[1:] < days[:-1]).any():
        raise ValueError("Invalid or unsorted daily cohort")
    flags = np.zeros(len(scores), dtype=bool)
    cuts = np.r_[0, np.flatnonzero(days[1:] != days[:-1]) + 1, len(days)]
    for a, b in zip(cuts[:-1], cuts[1:], strict=True):
        best = np.lexsort((ids[a:b].astype(np.int64), -scores[a:b]))[:k]
        flags[a + best] = True
    return flags


def ranking_rows(db, day, budget):
    if not 1 <= budget <= DEFAULT_K:
        raise ValueError("Invalid daily proxy budget")
    return db.execute("""
        WITH ranked AS (
            SELECT event_id, proxy, score, model_version, ROW_NUMBER() OVER (
                PARTITION BY proxy ORDER BY score DESC, event_id
            ) AS best FROM events WHERE day=? AND stored=1 AND proxy IS NOT NULL AND proxy!=''
        )
        SELECT event_id, proxy AS entity_proxy, score, model_version FROM ranked
        WHERE best=1 ORDER BY score DESC, event_id LIMIT ?
    """, (day, budget)).fetchall()


def policies(db, budget, *, enabled):
    """Keep completed daily reviews separate from transaction alerts and offline capacity."""
    proxy = dict(db.execute("""
        WITH labeled AS (
            SELECT r.day,r.proxy,count(*)=count(e.verification_label) AS known,
                   max(e.verification_label) AS hit
            FROM daily_reviews r JOIN events e ON r.day=e.day AND r.proxy=e.proxy AND e.stored=1
            GROUP BY r.day,r.proxy
        )
        SELECT count(*) AS selected, count(*) FILTER(WHERE known) AS fully_labeled,
               count(*) FILTER(WHERE known AND hit) AS hits FROM labeled
    """).fetchone())
    proxy["missing_proxy_rows"] = db.execute(
        "SELECT count(*) FROM events WHERE stored=1 AND coalesce(proxy,'')=''").fetchone()[0]
    transactions = dict(db.execute("""
        WITH ranked AS (
            SELECT verification_label AS label,
                   row_number() OVER (PARTITION BY day ORDER BY score DESC, transaction_id, offset) AS pos
            FROM events WHERE stored=1
        )
        SELECT count(*) FILTER(WHERE pos<=?) AS selected, count(label) AS labeled,
               count(*) FILTER(WHERE label=1) AS positives,
               count(*) FILTER(WHERE pos<=? AND label=1) AS hits FROM ranked
    """, (TRANSACTIONS_K, TRANSACTIONS_K)).fetchone())
    if not enabled:
        proxy.update(hits=0, fully_labeled=0)
        transactions.update(labeled=0, positives=0, hits=0)
    return {"clock": "UTC", "alerts": THRESHOLD,
            "transactions": {**transactions, "policy": TRANSACTION_POLICY, "budget": TRANSACTIONS_K,
                             "recall": transactions["hits"]/transactions["positives"] if transactions["positives"] else None},
            "closed_proxies": {**proxy, "policy": PROXY_POLICY, "budget": budget,
                               "ProxyPrecision@K": proxy["hits"]/proxy["fully_labeled"] if proxy["fully_labeled"] else None}}



THRESHOLD = "score >= threshold at decision receipt"
PROXY_POLICY = "daily max by card1+addr1, descending score, then lexicographic event_id"
TRANSACTION_POLICY = "daily top 250 transactions, descending score, then numeric TransactionID"


def top_proxies(rows, budget=DEFAULT_K):
    if not 1 <= budget <= DEFAULT_K:
        raise ValueError("Invalid daily proxy budget")
    best = {}
    def order(row):
        return -row["score"], row["event_id"]
    for row in rows:
        key = row["entity_proxy"]
        if key and (key not in best or order(row) < order(best[key])):
            best[key] = row
    return [dict(row, rank=i) for i,row in enumerate(sorted(best.values(),key=order)[:budget],1)]


def proxy_metrics(rows, budget=DEFAULT_K):
    groups = defaultdict(list)
    missing = 0
    for row in rows:
        groups[row["day"]].append(row)
        missing += not row["entity_proxy"]
    selected = hits = reviewed = 0
    for batch in groups.values():
        ranked = top_proxies(batch, budget)
        labels = defaultdict(list)
        for row in batch:
            labels[row["entity_proxy"]].append(row.get("label"))
        selected += len(ranked)
        for row in ranked:
            values = labels[row["entity_proxy"]]
            if None not in values:
                reviewed += 1
                hits += int(any(values))
    return {"policy": PROXY_POLICY, "budget":budget, "selected":selected,
            "missing_proxy_rows":missing, "fully_labeled":reviewed, "hits":hits,
            "ProxyPrecision@K": hits/reviewed if reviewed else None}
