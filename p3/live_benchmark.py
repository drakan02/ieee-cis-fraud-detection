"""Run a bounded live throughput experiment in a fresh, uniquely named Compose project."""
import argparse
from contextlib import closing
import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import shutil
import subprocess
import threading
import time
from uuid import uuid4

from p3 import live_ops as ops
from p3.csv_replay import events, publish
from p3.live_producer import ProducerRun
from p3.live_review import provenance
from p3.live_stream import LiveStream
from p3.load_profile import live_summary, repeats


# The previous 195k-event replay peaked at 2,325 MiB in Docker. Reserve additional
# space for the Python producer, monitor, SQLite queries and other activity.
START_MIB = 3456
RESERVE_MIB = 768


def memory_available_mib():
    return int(next(line.split()[1] for line in Path("/proc/meminfo").read_text().splitlines()
                    if line.startswith("MemAvailable:"))) // 1024


def check_resources(wait=900):
    deadline = time.monotonic() + wait
    while True:
        if shutil.disk_usage(ops.ROOT).free < 12 * 2**30:
            raise RuntimeError("The benchmark needs 12 GiB available disk.")
        memory = memory_available_mib()
        if memory >= START_MIB:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(f"The benchmark needs {START_MIB} MiB available RAM, found {memory} MiB.")
        time.sleep(5)


def history_metrics(project, job_id, cached):
    if not cached:
        for vertex in project.flink(f"/jobs/{job_id}")["vertices"]:
            api = f"/jobs/{job_id}/vertices/{vertex['id']}/subtasks/0/metrics"
            names = [m["id"] for m in project.flink(api) if ".historyA." in m["id"] or m["id"].startswith("historyA.")]
            if names:
                from urllib.parse import urlencode
                cached.append(api + "?" + urlencode({"get": ",".join(names)}))
    return {m["id"]: m["value"] for endpoint in cached for m in project.flink(endpoint)}


def trial(mode, rate, warmup, measured):
    check_resources()
    run_id = "live-bench-" + uuid4().hex[:12]
    root = ops.ROOT / "runs" / run_id
    root.mkdir(exist_ok=False)
    print("Benchmark:", root, flush=True)
    ops.PROJECT = ["docker","compose","-p","p3-"+run_id,"-f","compose.live.yaml"]
    ops.RUNTIME = root/"runtime"
    ops.MARKER = ops.RUNTIME/".p3-live-simulation"
    os.environ.update(RUN_ID=run_id, **{key:str(port+12000) for key,port in ops.SERVICE_PORTS.items()})
    project = ops.Compose(ops.requested_settings())
    ports = project.settings["ports"]
    run = ops.RUNTIME/run_id
    source = ops.ROOT/"data/raw/ieee_cis/train_transaction.csv"
    identity = source.with_name("train_identity.csv")
    if project("ps","-aq",capture=True):
        raise RuntimeError("Benchmark project already exists")
    limit = (measured+warmup)*rate
    results = {}
    stream = None
    finished = threading.Event()
    try:
        ops.infra_up()
        ops.submit_job()
        project("up","-d","--no-deps","--wait","--wait-timeout","30","ports",timeout=45)
        run.mkdir()
        broker = f"127.0.0.1:{ports['P3_KAFKA_PORT']}"
        stream = LiveStream(run, run_id, broker, ports["P3_CASSANDRA_PORT"], 100)
        stream.start()
        if not stream.ready.wait(45):
            raise RuntimeError(stream.error or "monitor unavailable")
        origin = provenance(source, identity, "train")
        producer = ProducerRun(run, run_id, broker, dict(speed=1, sent=0, received=0, csv=str(source),
                                                         identity=str(identity), split="train", labels=None,
                                                         benchmark=True, **origin))
        job = json.loads((ops.RUNTIME/"job.json").read_text())
        conf = {k:v for k,v in job["deployment"].items() if k not in ("run_id","topic")}
        for code in ("p3/live_stream.py","p3/live_evidence.py","p3/live_producer.py","p3/csv_replay.py",
                     "p3/live_reconciliation.py","p3/review_policy.py","p3/load_profile.py","p3/scarff_live.py",
                     "p3/live_benchmark.py","p3/live_review.py","p3/live_model.py","compose.live.yaml",
                     "compose.base.yaml","compose.scarff.yaml","configs/s2-b2.json"):
            conf[code] = hashlib.sha256((ops.ROOT/code).read_bytes()).hexdigest()
        scorer = project("ps","-q","scorer", capture=True)
        conf["scorer_image"] = subprocess.check_output(
            ["docker","inspect","--format","{{.Image}}",scorer], text=True, timeout=10).strip()
        conf["identity_sha256"] = origin["identity_sha256"]
        events_hash = origin["csv_sha256"]
        profile = dict(mode=mode,rate=rate,warmup=warmup,seconds=measured,config=conf,load_clock="CLOCK_BOOTTIME",
                       start_mib=START_MIB,reserve_mib=RESERVE_MIB,
                       cassandra_p95_ms=8000,cassandra_p99_ms=15000, max_gap_ms=1000,window_seconds=10,
                       window_tolerance=.05, overall_tolerance=.01, events_sha256=events_hash,
                       recovery={"limit_s":120, "stable_s":10, "sample_s":2.5, "max_lag_s":5})
        ops.atomic_json(root/"profile.json",profile)

        def observe():
            cache = []
            with (root/"resources.log").open("w") as log:
                while not finished.is_set():
                    try:
                        ids = project("ps","-q",capture=True).splitlines()
                        if ids:
                            subprocess.run(["docker","stats","--no-stream","--format","{{json .}}",*ids],
                                           stdout=log,timeout=15,check=True)
                        latest = project.flink(f"/jobs/{job['id']}/checkpoints")["latest"]["completed"]
                        stats = stream.snapshot(summary=True)
                        disk = sum(f.stat().st_size for f in run.glob("*.sqlite*") if f.is_file())
                        print(json.dumps({"ts":time.time(),"stats":stats["stats"],"checkpoint":latest,
                                          "history":history_metrics(project,job["id"],cache), "local_bytes":disk,
                                          "host_available_mib":memory_available_mib(),
                                          "disk_free":shutil.disk_usage(run).free,
                                          "error":stats["error"]}),file=log,flush=True)
                    except Exception as exc:
                        print(str(exc),file=log,flush=True)
                    finished.wait(15)

        recovery = {}
        def exercise_restart():
            nonlocal stream
            try:
                prior = project.flink(f"/jobs/{job['id']}/checkpoints")["latest"]["completed"]
                recovery["last_observed_checkpoint"] = prior["id"]
                recovery["fault_requested_ms"] = time.time_ns()//1_000_000
                started = time.monotonic()
                if mode == "monitor":
                    stream.close()
                    if stream.worker.is_alive():
                        raise RuntimeError("monitor did not stop")
                    stream = LiveStream(run, run_id, broker, ports["P3_CASSANDRA_PORT"],100)
                    stream.start()
                else:
                    project("restart","-t","1","taskmanager",timeout=45)
                previous, stable = 0, None
                # A one-second poll can land between two Kafka commits (checkpoint interval is two seconds).
                # Require progress on every 2.5-second sample for ten seconds, including after recovery.
                recovery["samples"] = []
                while not finished.wait(profile["recovery"]["sample_s"]):
                    stats = stream.snapshot(summary=True)["stats"]
                    done = stats["stored"]+stats["dlq"]
                    gap = producer.meta["received"] - done
                    recovery["samples"].append({"elapsed_s": time.monotonic()-started, "lag":gap, "stored_or_dlq":done})
                    if stream.ready.is_set() and 0 <= gap <= 5*rate and done > previous:
                        stable = stable or time.monotonic()
                        if time.monotonic()-stable >= 10:
                            recovery.update(rto_seconds=time.monotonic()-started,lag=gap)
                            latest = project.flink(f"/jobs/{job['id']}/checkpoints")["latest"]
                            recovery["restored"] = latest.get("restored")
                            break
                    else:
                        stable = None
                    previous = done
            except Exception as exc:
                recovery["error"] = str(exc)

        fault = threading.Thread(target=exercise_restart, daemon=True)
        producer.update("running")
        def paced(rows):
            for i, (_,key,event) in enumerate(islice(rows,limit)):
                if i % (5 * rate) == 0 and memory_available_mib() < RESERVE_MIB:
                    raise RuntimeError("Host RAM below reserve. Ending this trial without accepting partial evidence.")
                if mode in ("monitor","taskmanager") and i == rate*warmup:
                    fault.start()
                if mode not in ("monitor","taskmanager") and (stream.error or not stream.ready.is_set()):
                    raise RuntimeError(stream.error or "monitor no longer ready")
                if i == 0:
                    threading.Thread(target=observe, daemon=True).start()
                if i and i % (30*rate)==0:
                    print("offered",i,"stats",stream.snapshot(summary=True)["stats"],flush=True)
                yield i/rate,key,event

        with closing(events(source,identity,project.model["spec"],run/"identity.sqlite",
                            run_id,"train",producer.cancel)) as rows:
            publish(producer,paced(rows))
        if producer.meta["sent"] != limit:
            raise RuntimeError("Input ended early")
        def ready():
            snapshot = stream.snapshot(summary=True)
            if snapshot["error"] or snapshot["stats"]["quarantined"]:
                raise RuntimeError(str(snapshot))
            return snapshot["phase"]=="complete"
        ops.wait_for(ready, 180, "drain timed out")
        results = live_summary(run,rate,warmup*rate,mode)
        if mode in ("monitor","taskmanager"):
            fault.join(15)
            if "restored" not in recovery:
                recovery["restored"] = project.flink(f"/jobs/{job['id']}/checkpoints")["latest"].get("restored")
            from p3.benchmark_history import verify
            results["history"] = verify(root,limit,90)
            recovery["rto_ok"] = (results["history"]["matched"] and not recovery.get("error") and recovery.get("rto_seconds", float("inf")) <= 120
                                  and (mode != "taskmanager" or bool(recovery.get("restored"))))
            results["recovery"] = recovery
        results["config_hash"] = hashlib.sha256(json.dumps(conf,sort_keys=True).encode()).hexdigest()
        results["events_sha256"] = events_hash
        ops.atomic_json(root/"result.json",results)
        print(json.dumps(results),flush=True)
        return results
    finally:
        finished.set()
        if stream is not None and stream.worker.is_alive():
            stream.close()
        with (root/"stack.log").open("w") as log:
            subprocess.run([*ops.PROJECT,"--profile","*","logs","--tail","90"],stdout=log,stderr=subprocess.STDOUT)
        project("--profile","*","down","--volumes","--timeout","12",timeout=110)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("pilot","normal","monitor","taskmanager","suite","acceptance","verify"), default="pilot")
    parser.add_argument("--rate", type=int, default=50)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--warmup", type=int, default=10)
    args = parser.parse_args()
    if args.mode == "normal":
        args.rate, args.seconds, args.warmup = 50, 3600, 300
    if args.rate <= 0 or args.seconds <= 0 or args.warmup < 0:
        parser.error("Invalid load")
    series = []
    if args.mode == "suite":
        for target in (100,200):
            series.append(trial("pilot",target,15,45))
        for name in ("monitor","taskmanager"):
            series.append(trial(name,50,30,150))
        series.append(trial("pilot",50,300,900))
    if args.mode == "verify":
        for name in ("monitor","taskmanager"):
            series.append(trial(name,50,30,150))
    if args.mode in ("suite","acceptance","verify"):
        normals = [trial("normal",50,300,3600) for _ in range(3)]
        recovery = [row for row in series if row["mode"] in ("monitor", "taskmanager")]
        recovery_ok = all(row["coverage_ok"] and row["recovery"]["rto_ok"] for row in recovery) if recovery else None
        ops.atomic_json(ops.ROOT/"runs"/normals[0]["run_id"]/"suite.json",
                        {"normal_accepted":repeats(normals),"recovery_accepted":recovery_ok,"runs":series+normals})
    else:
        trial(args.mode,args.rate,args.warmup,args.seconds)
