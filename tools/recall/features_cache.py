"""Prepare a bounded-memory feature cache for the temporal recall experiments."""
import os
import json
from p3.dataset import file_hash
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from p3.bundle import Bundle
from p3.dataset import ID, LABEL, TIME, csv_columns, csv_reader, events_for
from p3.features import build_profile, feature_spec

ROOT = Path(os.environ["P3_RECALL_WORK"]).resolve()
ROOT.mkdir(parents=True, exist_ok=True)
DATA = Path(os.environ.get("P3_RECALL_RAW","data/raw/ieee_cis"))
ROWS = 590_540
BASE = Path(os.environ.get("P3_RECALL_BASE","bundles/p2-001/baseline"))
SPEC = feature_spec("snapshot")
NAMES = [feature["name"] for feature in SPEC["features"]]
CATEGORIES = [f["name"] for f in SPEC["features"] if f["dtype"] == "categorical_utf8"]

def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(1)
    b2 = Bundle(BASE)
    vocab = BASE/"bundle.json"
    (ROOT/"labels-source.json").write_text(json.dumps({"path":str(vocab),"sha256":file_hash(vocab)}))
    _, _, model, encoder = b2.models[0]
    identity = DATA / "train_identity.csv"
    id_columns = csv_columns(identity)
    identities = csv_reader(identity, id_columns).read_all().rename_columns(list(id_columns.values()))
    assert pc.count_distinct(identities[ID]).as_py() == len(identities)

    matrix = np.lib.format.open_memmap(ROOT / "matrix.npy", "w+", dtype=np.float32, shape=(ROWS, len(NAMES)))
    labels = np.zeros(ROWS, dtype=np.uint8)
    clocks = np.zeros(ROWS, dtype=np.int64)
    original = np.zeros(ROWS, dtype=np.float32)
    ids = np.zeros(ROWS, dtype=np.int64)
    offset = 0
    transaction = DATA / "train_transaction.csv"
    for batch in csv_reader(transaction, csv_columns(transaction)):
        table = pa.Table.from_batches([batch])
        features = encoder.transform(build_profile(events_for(table, identities), SPEC))
        sl = slice(offset, offset + len(table))
        for i, name in enumerate(NAMES):
            column = features[name]
            if name in encoder.vocabulary:
                codes = column.cat.codes.to_numpy(dtype=np.float32, copy=True)
                codes[codes < 0] = np.nan
                matrix[sl, i] = codes
            else:
                matrix[sl, i] = column.to_numpy()
        labels[sl] = pc.cast(table[LABEL], pa.uint8()).to_numpy()
        clocks[sl] = table[TIME].to_numpy()
        ids[sl] = table[ID].to_numpy()
        original[sl] = model.predict_proba(matrix[sl], validate_features=False)[:, 1]
        offset += len(table)
        if offset // 75_000 != sl.start // 75_000:
            print(f"Prepared {offset:,} feature rows.", flush=True)
    assert offset == ROWS and np.unique(ids).size == ROWS and np.all(clocks[1:] >= clocks[:-1])
    assert np.isin(labels, [0, 1]).all() and np.isfinite(original).all()
    matrix.flush()
    np.savez(ROOT / "labels.npz", labels=labels, clocks=clocks, original=original, ids=ids)
    print(f"Prepared {offset:,} rows and {len(NAMES)} features.", flush=True)

if __name__ == "__main__":
    main()
