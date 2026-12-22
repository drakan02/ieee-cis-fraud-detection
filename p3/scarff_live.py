"""Cassandra projection and simulated investigation clock for live SCARFF replay."""

import json

from p3.scarff import CHANNELS, DAY, POLICY
from p3.review_policy import top_proxies, LATENESS


def load_truth(prepared, events):
    import pyarrow.parquet as pq

    from p3.dataset import file_hash

    name = "labels/train.parquet"
    manifest = json.loads((prepared / "dataset_manifest.json").read_text())
    path = prepared / name
    if file_hash(path) != manifest["artifacts"][name]["sha256"]:
        raise ValueError("Nhãn P2 khác manifest của tập replay.")
    times = {event["event_id"]: event["transaction_dt"] for event in events}
    labels = pq.read_table(path, columns=["event_id", "transaction_dt", "is_fraud"],
                           filters=[("event_id", "in", list(times))]).to_pylist()
    truth = {row["event_id"]: row["is_fraud"] for row in labels
             if times[row["event_id"]] == row["transaction_dt"] and row["is_fraud"] in (0, 1)}
    if len(labels) != len(times) or truth.keys() != times.keys():
        raise ValueError("Nhãn P2 không khớp toàn bộ giao dịch replay.")
    return truth


def run_partitions(db, run):
    """Enumerate exact keys, including days written before a monitor crash."""
    keys = []
    for table, columns in (("transactions_by_day", ("run_id", "day")),
                           ("alerts_by_day", ("run_id",)),
                           ("labels_by_source", ("run_id", "source"))):
        rows = db.execute(f"SELECT DISTINCT {', '.join(columns)} FROM {table}")
        keys.extend((table, columns, tuple(row)) for row in rows if row[0] == run)
    return keys


def delete_run(db, run):
    for table, columns, values in run_partitions(db, run):
        where = " AND ".join(f"{column}=%s" for column in columns)
        db.execute(f"DELETE FROM {table} WHERE {where}", values)
    if run_partitions(db, run):
        raise RuntimeError("Cassandra vẫn còn dữ liệu của phiên.")


class CassandraStore:
    def __init__(self, port):
        from cassandra.cluster import Cluster

        self.cluster = Cluster(["127.0.0.1"], port=port, connect_timeout=5)
        try:
            self.db = self.cluster.connect()
            self.db.default_timeout = 5
            self.db.execute("""
                CREATE KEYSPACE IF NOT EXISTS p3_scarff
                WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}
            """)
            self.db.set_keyspace("p3_scarff")
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS transactions_by_day (
                    run_id text, day int, source_offset int, event_id text,
                    transaction_dt bigint, entity_proxy text, score double, payload text,
                    PRIMARY KEY ((run_id, day), source_offset)
                )
            """)
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS alerts_by_day (
                    run_id text, day int, closed boolean, ranked_alerts text,
                    PRIMARY KEY (run_id, day)
                )
            """)
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS labels_by_source (
                    run_id text, source text, available_dt bigint, event_id text,
                    is_fraud boolean, review_id text,
                    PRIMARY KEY ((run_id, source), available_dt, event_id)
                )
            """)
            self.transaction = self.db.prepare("""
                INSERT INTO transactions_by_day
                (run_id, day, source_offset, event_id, transaction_dt, entity_proxy, score, payload)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """)
            self.ranking = self.db.prepare("""
                INSERT INTO alerts_by_day (run_id, day, closed, ranked_alerts) VALUES (?, ?, ?, ?)
            """)
            self.rankings = self.db.prepare("""
                SELECT day, closed, ranked_alerts FROM alerts_by_day WHERE run_id = ?
            """)
            self.label = self.db.prepare("""
                INSERT INTO labels_by_source (run_id, source, available_dt, event_id, is_fraud, review_id)
                VALUES (?, ?, ?, ?, ?, ?)
            """)
        except Exception:
            self.close()
            raise

    def record(self, run, day, offset, event, decision, history, alerts):
        from cassandra.query import BatchStatement

        batch = BatchStatement()
        proxy = history["entity_proxy"] if history else None
        payload = json.dumps({"event": event, "decision": decision, "history": history}, allow_nan=False)
        batch.add(self.transaction, (run, day, offset, event["event_id"], event["transaction_dt"],
                                     proxy, decision["score"], payload))
        batch.add(self.ranking, (run, day, False, json.dumps(alerts)))
        self.db.execute(batch)

    def record_many(self, run, rows):
        from cassandra.concurrent import execute_concurrent_with_args

        parameters = []
        for row in rows:
            event = json.loads(row["input_json"])
            payload = ('{"event":' + row["input_json"] + ',"decision":' + row["decision_json"]
                       + ',"history":' + row["history_json"] + '}')
            parameters.append((run, row["day"], row["offset"], row["event_id"],
                               event["transaction_dt"], row["proxy"], row["score"], payload))
        execute_concurrent_with_args(self.db, self.transaction, parameters, concurrency=16)

    def write_ranking(self, run, day, closed, alerts):
        self.db.execute(self.ranking, (run, day, closed, json.dumps(alerts)))

    def close_day(self, run, day, alerts):
        self.write_ranking(run, day, True, alerts)

    def read_rankings(self, run):
        return [{"day": row.day, "closed": row.closed, "alerts": json.loads(row.ranked_alerts)}
                for row in self.db.execute(self.rankings, (run,))]

    def release_label(self, run, source, available, event, value, review_id):
        self.db.execute(self.label, (run, source, available, event, bool(value), review_id))

    def release_many(self, run, source, rows):
        from cassandra.concurrent import execute_concurrent_with_args

        if rows:
            execute_concurrent_with_args(self.db, self.label,
                                         [(run, source, dt, event, bool(value), None) for dt, event, value in rows],
                                         concurrency=16)

    def close(self):
        self.cluster.shutdown()


class Investigation:
    def __init__(self, store, run, truth, budget):
        self.store = store
        self.run = run
        self.truth = truth
        self.budget = budget
        self.clock = None
        self.open_days = {}
        self.pending = []
        self.released = dict.fromkeys(CHANNELS, 0)
        self.rankings = []

    @staticmethod
    def priority(row):
        return -row["score"], row["event_id"]

    def top(self, best):
        return top_proxies(best.values(), self.budget)

    def close_day(self, day):
        alerts = self.top(self.open_days[day])
        self.store.close_day(self.run, day, alerts)
        # Simulated investigator result becomes visible one day after day-close.
        for alert in alerts:
            self.pending.append((CHANNELS[0], (day + 2) * DAY, alert["event_id"], alert["review_id"]))
        del self.open_days[day]
        self.rankings = self.store.read_rankings(self.run)

    def release_due(self, clock):
        self.pending.sort(key=lambda row: row[1])
        while self.pending and self.pending[0][1] <= clock:
            source, available, event, review_id = self.pending[0]
            self.store.release_label(self.run, source, available, event, self.truth[event], review_id)
            self.released[source] += 1
            self.pending.pop(0)
        self.clock = clock

    def record(self, offset, event, decision, history):
        dt = event["transaction_dt"]
        day = dt // DAY
        clock = max(dt, self.clock or 0)
        if dt <= clock - LATENESS:
            raise ValueError("event behind the review watermark")
        for prior_day in sorted(self.open_days):
            if (prior_day + 1) * DAY + LATENESS <= clock:
                self.close_day(prior_day)
        best = self.open_days.get(day, {}).copy()
        proxy = history["entity_proxy"] if history else None
        if proxy and decision["decision_status"] == "SCORED":
            alert = {"event_id": event["event_id"], "entity_proxy": proxy, "score": decision["score"],
                     "review_id": f"{self.run}/{day}/{proxy}/{POLICY}"}
            prior = best.get(proxy)
            if prior is None or self.priority(alert) < self.priority(prior):
                best[proxy] = alert
        self.store.record(self.run, day, offset, event, decision, history, self.top(best))
        self.open_days[day] = best
        self.pending.append((CHANNELS[1], dt + 7 * DAY, event["event_id"], None))
        self.release_due(clock)
        self.rankings = self.store.read_rankings(self.run)

    def finish(self):
        if self.open_days:
            cutoff = (max(self.open_days) + 1) * DAY
            for day in sorted(self.open_days):
                self.close_day(day)
            self.release_due(cutoff)

    def advance_day(self):
        self.release_due(self.clock + DAY)

    def snapshot(self):
        return {"clock": self.clock, "budget": self.budget, "rankings": self.rankings,
                "pending_labels": len(self.pending), "released_labels": self.released.copy()}
