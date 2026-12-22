"""Serve only generated fixtures to a temporary local Chrome profile."""
from contextlib import closing
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
from unittest.mock import patch

from p3.live_dashboard import Handler
from p3.live_review import DAY
from p3.live_stream import LiveStream, REPLAY_EPOCH_MS, put_state


def run():
    with TemporaryDirectory() as folder, ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        root = Path(folder)
        server.assets = Path("dashboard").resolve()
        server.host = f"127.0.0.1:{server.server_port}"
        server.stream = make_stream(root)
        worker = Thread(target=server.serve_forever,daemon=True)
        worker.start()
        try:
            subprocess.run(["node","tests/check_dashboard.mjs",server.host,str(root)],check=True,timeout=80)
        finally:
            server.shutdown()
            worker.join()


def make_stream(root):
    model = dict(version="fixture",manifest_hash="ad1678cbfd8fe014aa6f742360854b71c8f3b5b82f883ab7789ebb01535e510f",
                 threshold=0.045225443910386014, protocol={"protocol":"full_train_demo"})
    with patch("p3.live_stream.scoring_model",return_value=model):
        s = LiveStream(root,"live-test","unused",9042,100)
    start = 213*DAY
    with closing(s.connect()) as db, db:
        put_state(db, "first_event_clock",start)
        put_state(db, "event_clock", start+60)
        put_state(db, "totals", {"input_seen":60,"stored":60,"scored":60})
        db.executemany("""INSERT INTO events(offset,event_id,transaction_id,transaction_dt,day,event_time_ms,
                       amount,status,score,stored,source_seen) VALUES(?,?,?,?,213,?,100,'SCORED',.01,1,1)""",
                       [(i,f"test:{i}",i+1,start+i,REPLAY_EPOCH_MS+1000*(start+i)) for i in range(60)])
    return LiveStream(root, "live-test","unused",9042,100,read_only=True)


if __name__ == "__main__":
    run()
