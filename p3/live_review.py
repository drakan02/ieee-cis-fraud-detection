"""Disclose historical verification labels on the replay's event-time clock."""

from collections import Counter
from pathlib import Path
import json

from p3.csv_replay import MAX_DT

DAY = 86_400
DELAY_DAYS = 7
SOURCE = "delayed-labels"


def label_digest(path):
    from hashlib import file_digest
    with Path(path).open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


OFFICIAL = {
    "train": ("3a5c83ab6b3cc13dcabe5ffa9f522307fd5f7f7b6e6f6a60c32284ca6283d642",
              "b63c725d8377be90a995268d97f347c17d456b95db45807adcf9f59cd603c37c"),
    "test": ("2a8e51f1d335a86025d2b7f45beb9b78d0ab1edd726ef531d8b71a8a0065c011",
             "3e5978cb13ca5e72f52babc4349ae0125e14b87ca8bfabe952ab67bb4ff1e10b"),
}


def provenance(csv, identity, split):
    hashes = label_digest(csv), label_digest(identity) if identity else None
    profile = "official_" + split if hashes == OFFICIAL.get(split) else "custom"
    return {"source_profile": profile, "csv_sha256": hashes[0], "identity_sha256": hashes[1]}


def scope(meta, policy):
    return {**{k: meta.get(k) for k in ("csv_sha256", "identity_sha256", "labels_sha256")},
            "source_profile": meta.get("source_profile", "unknown"),
            "protocol": policy.get("protocol", {"protocol": "unknown"})}


def replay_groups(db, meta, policy, enabled):
    """Descriptive replay metrics, grouped by dataset role and threshold in effect on receipt."""
    roles = policy.get("protocol", {}).get("roles", {}) if meta.get("source_profile") == "official_train" else {}
    cases, args = [], []
    for name, bounds in roles.items():
        cases.append("WHEN e.transaction_dt BETWEEN ? AND ? THEN ?")
        args.extend((bounds["first"], bounds["last"], name))
    role = "CASE " + " ".join(cases) + " ELSE 'unassigned' END" if cases else "'unknown'"
    rows = db.execute(f"""
        SELECT {role} AS data_role, v.threshold, count(*) AS inputs,
               count(*) FILTER (WHERE e.status='DLQ') AS dlq, count(e.score) AS scored,
               count(a.offset) AS alerts, count(e.verification_label) AS matched,
               count(*) FILTER (WHERE e.verification_checked AND e.verification_label IS NULL) AS unavailable,
               count(*) FILTER (WHERE e.verification_label=1) AS positives,
               count(*) FILTER (WHERE a.offset IS NOT NULL AND e.verification_label=1) AS tp,
               count(*) FILTER (WHERE a.offset IS NOT NULL AND e.verification_label=0) AS fp
        FROM events e LEFT JOIN evidence v ON e.offset=v.offset AND v.kind='terminal'
        LEFT JOIN alerts a ON e.offset=a.offset WHERE e.source_seen=1
        GROUP BY 1,2 ORDER BY 1,2
    """, args)
    result = []
    for raw in rows:
        row = dict(raw)
        if not enabled:
            row.update(matched=0, unavailable=row["scored"], tp=0, fp=0, positives=0)
        row["pending"] = row["scored"] - row["matched"] - row["unavailable"]
        valid = row["data_role"] in roles and row["threshold"] is not None
        row["recall"] = row["tp"]/row["positives"] if valid and row["positives"] else None
        reviewed = row["tp"]+row["fp"]
        row["precision"] = row["tp"]/reviewed if valid and reviewed else None
        result.append(row)
    return result


def label_batches(path):
    import pyarrow as pa
    from pyarrow.parquet import ParquetFile

    source = ParquetFile(path)
    schema = source.schema_arrow
    keys = ["event_id", "transaction_dt", "is_fraud"]
    if (not set(keys).issubset(schema.names) or len(set(schema.names)) != len(schema.names)
            or not (pa.types.is_string(schema.field("event_id").type)
                    or pa.types.is_large_string(schema.field("event_id").type))
            or not all(pa.types.is_integer(schema.field(key).type) for key in keys[1:])):
        raise ValueError("Nhãn cần event_id dạng chuỗi và transaction_dt, is_fraud dạng số nguyên.")
    for batch in source.iter_batches(columns=keys):
        rows = list(zip(*(col.to_pylist() for col in batch.columns), strict=True))
        if any(not event or not event.strip() or dt is None or not 0 <= dt <= MAX_DT or label not in (0, 1)
               for event, dt, label in rows):
            raise ValueError("Nhãn có ID, thời gian hoặc giá trị nhị phân không hợp lệ.")
        yield rows


def validate_labels(path):
    digest = label_digest(path)
    path = Path(path)
    manifest = path.parent.parent / "dataset_manifest.json"
    if manifest.is_file():
        relative = path.relative_to(manifest.parent).as_posix()
        if json.loads(manifest.read_text())["artifacts"][relative]["sha256"] != digest:
            raise ValueError("Tệp nhãn không khớp manifest.")
    seen = set()
    for batch in label_batches(path):
        for key, _, _ in batch:
            if key in seen:
                raise ValueError("Nhãn chứa event_id trùng.")
            seen.add(key)
    if not seen:
        raise ValueError("Tệp nhãn trống.")
    return digest


def index_labels(db, path, stopped, expected=None):
    if expected and label_digest(path) != expected:
        raise ValueError("Tệp nhãn đã thay đổi sau khi bắt đầu phiên.")
    with db:
        db.execute("BEGIN IMMEDIATE")
        for rows in label_batches(path):
            if stopped.is_set():
                db.rollback()
                return
            db.executemany("INSERT INTO truth VALUES (?, ?, ?)", rows)
        if not db.execute("SELECT 1 FROM truth LIMIT 1").fetchone() or expected and label_digest(path) != expected:
            raise ValueError("Tệp nhãn trống hoặc bị thay đổi khi đọc.")
        db.execute("INSERT INTO state VALUES ('labels_indexed', 'true')")


def due_labels(db, clock):
    return db.execute("""
        SELECT e.offset, e.event_id, e.transaction_dt, t.label,
               EXISTS(SELECT 1 FROM alerts a WHERE a.offset=e.offset) AS alerted
        FROM events e LEFT JOIN truth t ON e.event_id=t.event_id AND e.transaction_dt=t.dt
        WHERE e.verification_checked=0 AND e.stored=1 AND e.transaction_dt<=?
        ORDER BY e.transaction_dt, e.offset LIMIT 512
    """, (clock - DELAY_DAYS * DAY,)).fetchall()


def disclose(db, rows):
    tally = Counter()
    for row in rows:
        label = row["label"]
        if label is None:
            tally["unavailable"] += 1
        elif label:
            tally["tp" if row["alerted"] else "fn"] += 1
        else:
            tally["fp" if row["alerted"] else "tn"] += 1
    db.executemany("""
        UPDATE events SET verification_checked=1, verification_label=?, verification_dt=? WHERE offset=?
    """, [(row["label"], row["transaction_dt"] + DELAY_DAYS * DAY if row["label"] is not None else None,
           row["offset"]) for row in rows])
    return tally
