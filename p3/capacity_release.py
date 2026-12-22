"""Build a separate, causal P2 capacity candidate without a prior trained bundle."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from p3.ablation import chronological_history
from p3.baseline import _split_manifest
from p3.capacity import ANCHOR_FIELDS, CapacityEnsemble, capacity_feature_spec
from p3.dataset import file_hash, content_hash
from p3.features import build_profile, feature_spec, source_columns
from p3.history import history_spec
from p3.protocol import validate_prepared
from p3.review_policy import proxy_metrics
from tools.recall.package_capacity_live import golden_requests, write_json
from tools.recall.train_capacity_recall import train

DAY = 86400
LIMIT = 12192900


def mature(times, cutoff, delay):
    if delay < 0:
        raise ValueError("Negative label delay")
    return (times < cutoff) & (times + delay <= cutoff)


def cohorts(prepared, split_dir):
    dataset = validate_prepared(prepared)
    split = _split_manifest(split_dir, dataset)
    delay = split["config"]["label_delay_seconds"]
    if dataset["holdout_cutoff_dt"] != LIMIT or dataset["rows"] != 472432 or delay != 7*DAY:
        raise ValueError("Unexpected historical boundary, population or label delay")
    fold = split["folds"][-1]
    times = split["cutoffs"]
    layout = {"fit": (fold["inner_fit"], fold["inner_cutoff_dt"]),
              "early_stop": (fold["inner_stop"], fold["outer_cutoff_dt"]),
              "selection": (fold["outer_validation"], times["calibration_start"]),
              "policy": ("policy-mature-before-next.parquet", times["report_start"])}
    table = pq.read_table(prepared/"events.parquet",columns=["event_id","transaction_id","transaction_dt",
                                                               "card1","addr1","TransactionAmt",*ANCHOR_FIELDS])
    ids, dt = (table[k].to_numpy() for k in ("transaction_id","transaction_dt"))
    if (len(ids) != dataset["rows"] or len(np.unique(ids)) != len(ids) or np.any(dt >= LIMIT)
            or not np.all((dt[1:]>dt[:-1]) | ((dt[1:]==dt[:-1]) & (ids[1:]>ids[:-1])))):
        raise ValueError("P2 events out of bounds or unordered")
    roles, metadata, end = {}, {}, 0
    for role,(name,cutoff) in layout.items():
        if Path(name).name != name or file_hash(split_dir/name) != split["artifacts"][name]["sha256"]:
            raise ValueError("Unexpected split artifact")
        part = pq.read_table(split_dir/name)
        clock = part["transaction_dt"].to_numpy()
        start = int(np.searchsorted(dt,clock[0]))
        window = slice(start, start+len(clock))
        if (start < end or cutoff > LIMIT or np.any(clock >= LIMIT) or not mature(clock,cutoff,delay).all()
                or not np.array_equal(part["label_available_dt"].to_numpy(),clock+delay)
                or not part.select(["event_id","transaction_id","transaction_dt"]).equals(
                    table.slice(start,len(clock)).select(["event_id","transaction_id","transaction_dt"]))):
            raise ValueError(f"Ineligible IDs or labels in {role}")
        roles[role] = window
        end = window.stop
        metadata[role] = {"file":name,"cutoff":cutoff,"first":int(clock[0]),"last":int(clock[-1]),
                          "rows":len(clock),"ids_sha256":sha256(ids[window].astype(">i8").tobytes()).hexdigest()}
    return table.slice(0,end), roles, {"protocol":"P2_causal_offline", "evaluation":"retrospective",
            "split_hash":split["manifest_hash"], "dataset_hash":dataset["manifest_hash"],
            "exclusion":LIMIT, "delay":delay,"roles":metadata, "report_labels_read":False}


def matrix_for(prepared, table, fit, out, spec):
    snapshot = feature_spec("snapshot")
    categories = [x["name"] for x in snapshot["features"] if x["dtype"]=="categorical_utf8"]
    vocabulary = {key:set() for key in categories}
    path = prepared/"events.parquet"
    def frames(limit):
        start = 0
        for batch in pq.ParquetFile(path).iter_batches(batch_size=8192, columns=source_columns(snapshot)):
            rows = batch.slice(0, limit-start)
            yield start, build_profile(pa.Table.from_batches([rows]),snapshot)
            start += len(rows)
            if start == limit:
                return
    if fit.start:
        raise ValueError("Expected expanding training window")
    for _,frame in frames(fit.stop):
        for name in categories:
            vocabulary[name].update(frame[name].dropna().unique().tolist())
    vocab = {name:sorted(values) for name,values in vocabulary.items()}
    target = np.lib.format.open_memmap(out/"matrix.npy",mode="w+",dtype=np.float32,
                                       shape=(len(table),len(spec["features"])))
    for start,frame in frames(len(table)):
        for i,key in enumerate(frame):
            values = frame[key].to_numpy()
            if key in vocab:
                values = pd.Categorical(values,categories=vocab[key]).codes.astype(np.float32)
                values[values<0] = np.nan
            target[start:start+len(frame),i] = values
    history,_ = chronological_history(table,history_spec())
    j = len(snapshot["features"])
    target[:,j:j+history.shape[1]] = history.to_numpy()
    j += history.shape[1]
    dt = table["transaction_dt"].to_numpy()
    for name in ANCHOR_FIELDS:
        target[:,j] = np.floor(dt / DAY-table[name].to_numpy())
        j += 1
    amount = table["TransactionAmt"].to_numpy()
    target[:,j] = amount - np.floor(amount)
    target[:,j+1] = dt // DAY % 7
    target.flush()
    return target,vocab


def build(prepared, split_dir, out):
    table, roles, protocol = cohorts(prepared,split_dir)
    out.mkdir(parents=True,exist_ok=False)
    write_json(out/"protocol.json",protocol)
    spec = capacity_feature_spec()
    names = [item["name"] for item in spec["features"]]
    matrix,vocab = matrix_for(prepared,table,roles["fit"],out,spec)
    ids = table["transaction_id"].to_numpy()
    dt = table["transaction_dt"].to_numpy()
    events = table["event_id"].to_numpy()
    labels = np.full(len(table),-1,dtype=np.int8)
    for role in ("fit","early_stop","selection"):
        sl = roles[role]
        part = pq.read_table(prepared/"labels/train.parquet",filters=[
            ("transaction_dt",">=",int(dt[sl.start])),("transaction_dt","<=",int(dt[sl.stop-1]))])
        if (not np.array_equal(events[sl],part["event_id"].to_numpy())
                or not np.array_equal(dt[sl],part["transaction_dt"].to_numpy())
                or not np.isin(part["is_fraud"].to_numpy(),[0,1]).all()):
            raise ValueError("Labels differ from the registered cohort")
        labels[sl] = part["is_fraud"].to_numpy()
        protocol["roles"][role]["positives"] = int(labels[sl].sum())
    inputs = {"matrices":{True:matrix},"labels":labels,"categories":list(vocab),"names":{True:names}}
    members = []
    for family,suffix in (("lightgbm",".txt"),("xgboost",".ubj")):
        name = family+"-causal-history"
        _,params,rounds = train(name,family,inputs,True,out,roles["fit"],roles["early_stop"])
        members.append({"model":name+suffix,"family":family,"feature_names":names,"weight":.5,
                        "sha256":file_hash(out/(name+suffix)),"parameters":params,"rounds":rounds})
    candidate = out/"candidate"
    candidate.mkdir()
    selection = roles["selection"]
    addresses = table.select(["card1","addr1"]).to_pandas()
    keys = [None if pd.isna(c) or pd.isna(a) else (int(c),int(a)) for c,a in addresses.iloc[selection].itertuples(index=False,name=None)]
    # Weights are chosen on a mature outer fold, never on policy or report rows.
    choices = []
    for weight in (.5,1.,0.):
        members[0]["weight"],members[1]["weight"] = weight,1-weight
        scores = CapacityEnsemble(out,members,names).predict(matrix[selection])
        metrics = proxy_metrics(dict(event_id=e,day=int(d)//DAY,score=float(s),entity_proxy=k,label=int(y))
                                for e,d,s,k,y in zip(events[selection],dt[selection],scores,keys,labels[selection],strict=True))
        choices.append({"weight_lightgbm":weight,**metrics})
    winner = max(choices,key=lambda x:x["ProxyPrecision@K"])
    members[0]["weight"] = winner["weight_lightgbm"]
    members[1]["weight"] = 1-members[0]["weight"]
    write_json(out/"selection.json",{"candidates":choices,"winner":winner,"members":members,"protocol":protocol})
    write_json(candidate/"manifest.json",{"members":members,"selection_sha256":file_hash(out/"selection.json"),
                                          "spec_hash":spec["spec_hash"],"protocol":protocol,"vocabulary":vocab})
    for member in members:
        copyfile(out/member["model"],candidate/member["model"])
    model = CapacityEnsemble(candidate,members,names)
    scores = np.concatenate([model.predict(matrix[i:i+8192]) for i in range(0,len(matrix),8192)])
    policy = roles["policy"]
    target = max(1,len(scores[policy])//100)
    threshold = float(np.partition(scores[policy],-target)[-target])
    write_json(candidate/"features-snapshot.json",spec)
    write_json(candidate/"golden.json",list(golden_requests(matrix,scores,ids,spec["features"],vocab,
                                                         spec["state_version"],addresses)))
    contract = {"schema_version":"p3.capacity-bundle.v1","model_version":"capacity-p2-"+protocol["split_hash"][:12],
                "candidate_manifest_sha256":file_hash(candidate/"manifest.json"),"members":members,
                "protocol":protocol, "vocabulary":vocab,"golden_sha256":file_hash(candidate/"golden.json"),
                "policy":{"threshold":threshold,"operator":"ranking_score_greater_or_equal","target_fraction":.01}}
    digest = content_hash(contract)
    write_json(candidate/"bundle.json",{**contract,"manifest_hash":digest})
    lock = {"model_version":contract["model_version"],"scorer":"capacity_history","score_semantics":"ranking_score",
            "bundle_manifest_hash":digest,"policy_version":"p3.shadow.v1","feature_order_hash":content_hash(names),
            "feature_spec_hash":spec["spec_hash"],"feature_spec_file_sha256":file_hash(candidate/"features-snapshot.json"),
            "deadline_ms":1500,"max_attempts":2,"async_capacity":2}
    write_json(out/"lock.json",lock)
    from p3.serving import CapacityHistoryScorer
    verification = CapacityHistoryScorer(candidate,out/"lock.json").verification
    write_json(out/"verified.json",verification)
    return verification


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepared",required=True,type=Path)
    parser.add_argument("--split",required=True,type=Path)
    parser.add_argument("--out",type=Path)
    args = parser.parse_args()
    print(json.dumps(build(args.prepared,args.split,args.out) if args.out else cohorts(args.prepared,args.split)[2],indent=2))
