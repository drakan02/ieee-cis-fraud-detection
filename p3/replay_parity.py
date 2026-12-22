"""Check the pinned Java feature contract against Python for train and test from a cold start."""
import argparse
from contextlib import closing
from itertools import islice
import json
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from threading import Event

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from p3.capacity import ANCHOR_FIELDS
from p3.csv_replay import events
from p3.features import build_profile, feature_spec
from p3.history import HistoryEvent, HistoryReference
from p3.live_model import scoring_model
from p3.serving import CapacityHistoryScorer


def offline(raw, prepared, split, rows):
    if split == "train":
        return pa.Table.from_batches([next(pq.ParquetFile(prepared/"events.parquet").iter_batches(batch_size=rows))])
    opts = dict(keep_default_na=False, na_values=[""], float_precision="round_trip")
    tx = pd.read_csv(raw/"test_transaction.csv",nrows=rows,**opts)
    identity = pd.read_csv(raw/"test_identity.csv",**opts)
    identity.columns = [c.replace("id-","id_") for c in identity]
    identity["identity_present"] = True
    frame = tx.merge(identity, on="TransactionID", how="left", validate="1:1")
    frame["identity_present"] = frame["identity_present"].notna()
    frame = frame.rename(columns={"TransactionDT":"transaction_dt", "TransactionID":"transaction_id"})
    return pa.Table.from_pandas(frame, preserve_index=False)


def compare(scorer, path, table, split):
    snapshot = build_profile(table,feature_spec("snapshot"))
    ref = HistoryReference()
    decoded, expected = [], []
    ids = table["transaction_id"].to_numpy()
    raw = table.select(["transaction_dt","card1","addr1","TransactionAmt",*ANCHOR_FIELDS]).to_pylist()
    with path.open() as handle:
        for i,(line,values,row) in enumerate(zip(handle,snapshot.itertuples(index=False,name=None),raw,strict=True)):
            payload = json.loads(line)
            java_hash = payload.pop("java_hash")
            request = scorer.decode(payload)
            if request[0] != f"ieee-cis-2019:{split}:{ids[i]}" or java_hash != request[2]:
                raise ValueError(f"Identity or vector hash mismatch at {i}")
            decoded.append(request)
            dt, amount = row["transaction_dt"],row["TransactionAmt"]
            features = ref.observe(HistoryEvent(dt,int(ids[i]),row["card1"],row["addr1"],amount))["features"]
            anchors = [None if row[k] is None else np.floor(dt/86400-row[k]) for k in ANCHOR_FIELDS]
            vector = [*values,*features.values(),*anchors,amount-np.floor(amount),dt//86400%7]
            for item, actual, value in zip(scorer.items, request[1], vector, strict=True):
                agree = actual is None if pd.isna(value) else actual is not None and (
                    actual == value if isinstance(value,str) else np.float32(actual) == np.float32(value))
                if not agree:
                    raise ValueError(f"Feature mismatch at {split} row {i}, column {item['name']}")
            expected.append((request[0], [None if pd.isna(x) else x for x in vector], None))
    scores = lambda rows: np.array([item["score"] for item in scorer.rank_decoded(rows)])
    delta = np.max(np.abs(scores(decoded)-scores(expected)))
    if delta != 0:
        raise ValueError(f"Score mismatch in {split}: {delta}")
    return {"rows":len(ids),"features":len(scorer.items),"max_score_delta":float(delta)}


def check(args):
    model = scoring_model()
    with TemporaryDirectory() as folder:
        root = Path(folder)
        shutil.copyfile(model["spec"],root/"spec.json")
        shutil.copyfile(model["lock"],root/"lock.json")
        sizes = {"train":10001,"test":2048}
        for split, cap in sizes.items():
            source = events(args.raw/f"{split}_transaction.csv",args.raw/f"{split}_identity.csv",
                            model["spec"],root/f"{split}.sqlite","parity",split,Event())
            with closing(source), (root/f"{split}.ndjson").open("w") as handle:
                for _,_,event in islice(source,cap):
                    handle.write(json.dumps(event,separators=(",",":"),ensure_ascii=False)+"\n")
        subprocess.run(["mvn",*(["-o"] if args.offline else []),"-B","-ntp","-f","streaming/pom.xml",
                        "-Dtest=ReplayParityIT",f"-Dp3.parity={root}","test"],check=True)
        scorer = CapacityHistoryScorer(model["bundle"],model["lock"])
        result = {"bundle":model["manifest_hash"]}
        for split, cap in sizes.items():
            table = offline(args.raw,args.prepared,split,cap)
            result[split] = compare(scorer,root/f"{split}-features.ndjson",table,split)
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw",type=Path,default=Path("data/raw/ieee_cis"))
    parser.add_argument("--prepared",type=Path,default=Path("runs/prepared-p2-001"))
    parser.add_argument("--offline",action="store_true")
    print(json.dumps(check(parser.parse_args())))
