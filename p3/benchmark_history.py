"""Compare committed witnesses of an isolated live trial to the ordered Python reference."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import re
from time import monotonic
import numpy as np
from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING

from p3.history import HistoryReference, HistoryEvent
from p3.dataset import content_hash
from p3.live_evidence import load_record


def verify(root, limit, timeout):
    if not re.fullmatch(r"live-bench-[0-9a-f]{12}", root.name):
        raise ValueError("Expected an isolated benchmark run")
    infra = json.loads((root/"runtime/infra.json").read_text())
    if infra["run_id"] != root.name:
        raise ValueError("Wrong deployment")
    prefix = "p3." + root.name + "."
    source = prefix+"transactions"
    witness = prefix+"history"
    config = {"bootstrap.servers":f"127.0.0.1:{infra['ports']['P3_KAFKA_PORT']}", "enable.auto.commit":False,
              "group.id":prefix+"history-check", "isolation.level":"read_committed",
              "allow.auto.create.topics":False, "queued.max.messages.kbytes":8192}
    ref = HistoryReference()
    inputs, outcomes = {}, {}
    cursor = 0
    deadline = monotonic()+timeout
    largest = work = 0
    with closing(Consumer(config)) as consumer:
        consumer.assign([TopicPartition(topic,0,OFFSET_BEGINNING) for topic in (source, witness)])
        while cursor < limit:
            if monotonic() >= deadline:
                raise TimeoutError(f"missing or late witness after {cursor} rows")
            for msg in consumer.consume(128,timeout=.5):
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                record = load_record(msg.value())
                if record["run_id"] != root.name:
                    raise ValueError("wrong run")
                if msg.topic() == source:
                    inputs[msg.offset()] = record
                else:
                    pos = record["source"]
                    if pos["partition"] or pos["topic"] != source or pos["offset"] < cursor or pos["offset"] in outcomes:
                        raise ValueError("duplicate or unexpected source")
                    outcomes[pos["offset"]] = record
            while cursor < limit and cursor in inputs and cursor in outcomes:
                row, history = inputs.pop(cursor), outcomes.pop(cursor)
                attrs = row["attributes"]
                item = HistoryEvent(row["transaction_dt"],row["transaction_id"],attrs["card1"],attrs["addr1"],
                                    attrs["TransactionAmt"])
                key = None if item.card1 is None or item.addr1 is None else content_hash([int(item.card1),int(item.addr1)])
                if (history["event_id"] != row["event_id"] or history["entity_proxy"] != key
                        or history["watermark_before"] != ref.watermark):
                    raise ValueError(f"history identity or watermark mismatch at {cursor}")
                expected = ref.observe(item)
                values = {k:None if v is None else float(np.float32(v)) for k,v in history["features"].items()}
                if values != expected["features"] or history["missing_mask"] != expected["missing_mask"]:
                    raise ValueError(f"history feature mismatch at {cursor}")
                width = int(values["history_604800s_count"] or 0)
                largest = max(largest,width)
                work += width
                cursor += 1
    return {"run_id":root.name,"checked":cursor,"max_prior_7d":largest,"sum_prior_7d":work,
            "feature_count":len(values),"distinct_ids":len(ref.seen),"matched":True}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run",type=Path)
    parser.add_argument("--rows",type=int,required=True)
    parser.add_argument("--timeout",type=int,default=240)
    args = parser.parse_args()
    result = verify(args.run,args.rows,args.timeout)
    (args.run/"history-check.json").write_text(json.dumps(result)+"\n")
    print(result)
