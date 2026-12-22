"""Run the paced CSV producer in the operator's terminal."""

import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import signal
from threading import Event
from time import monotonic

from p3.csv_replay import events, publish, replay_speed
from p3.live_reconciliation import AckLedger
from p3.live_review import provenance


class ProducerRun:
    def __init__(self, run, run_id, broker, meta):
        self.path = run / "producer.json"
        self.control_file = run / "replay-control.json"
        self.prefix = "p3." + run_id
        self.broker = broker
        self.speed = replay_speed(meta["speed"])
        self.meta = meta
        self.acks = AckLedger(run, run_id)
        self.cancel = Event()
        self.next_update = 0

    def update(self, state=None, error=None):
        if state is None and monotonic() < self.next_update:
            return
        if state in {"sent", "interrupted"}:
            if self.meta.get("csv_sha256"):
                final = provenance(self.meta["csv"], self.meta["identity"], self.meta["split"])
                if any(self.meta[k] != v for k, v in final.items()):
                    self.meta["source_profile"] = "custom"
                    raise ValueError("Tệp nguồn đã thay đổi trong khi phát.")
            self.acks.flush(seal=True)
            self.meta["ack_id"] = self.acks.ack_id
        if state:
            self.meta["state"] = state
        self.meta["unknown"] = self.meta["sent"] - self.meta["received"] - self.meta.get("failed", 0)
        self.meta["error"] = error
        temp = self.path.with_suffix(".tmp")
        temp.write_text(json.dumps(self.meta) + "\n")
        temp.replace(self.path)
        self.next_update = monotonic() + 1

    def offered(self, _event_time_ms):
        self.meta["sent"] += 1
        self.update()

    def acknowledged(self, time_ms, offset, offered_ms=None, offer_tick_ms=None):
        self.acks.record(offset, offered_ms, time_ms, offer_tick_ms)
        self.meta["received"] += 1

    def producer_finished(self):
        if not self.meta["sent"]:
            raise ValueError("CSV không chứa dòng giao dịch.")
        self.update("sent")
        print(f'Kafka đã xác nhận {self.meta["received"]:,} bản tin. Dashboard tiếp tục đối soát.', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--broker", required=True)
    args = parser.parse_args()
    run = args.run
    meta = json.loads((run / "producer.json").read_text())
    stream = ProducerRun(run, args.run_id, args.broker, meta)
    signal.signal(signal.SIGINT, lambda *_: stream.cancel.set())
    signal.signal(signal.SIGTERM, lambda *_: stream.cancel.set())
    csv = Path(meta["csv"])
    identity = Path(meta["identity"]) if meta["identity"] else None
    try:
        spec = Path(meta["spec"])
        if hashlib.sha256(spec.read_bytes()).hexdigest() != meta["spec_sha256"]:
            raise ValueError("Đặc tả đã thay đổi sau khi khóa phiên.")
        stream.update("running")
        with closing(events(csv, identity, spec, run / "identity.sqlite",
                            args.run_id, meta["split"], stream.cancel)) as rows:
            publish(stream, rows)
        if stream.cancel.is_set():
            stream.update("interrupted")
            print("Đã dừng phát CSV. Dashboard tiếp tục theo dõi hàng đợi.", flush=True)
    except Exception as exc:
        try:
            stream.acks.flush()
        except Exception as ledger_error:
            meta["ledger_error"] = str(ledger_error)
        stream.update("error", str(exc))
        raise SystemExit(str(exc)) from None


if __name__ == "__main__":
    main()
