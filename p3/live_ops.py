"""Operations for the disposable IEEE-CIS pipeline Docker Compose session."""

from contextlib import closing, contextmanager
from hashlib import file_digest
from types import SimpleNamespace
from urllib.parse import urlsplit
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import sqlite3
import subprocess
import sys
from zipfile import BadZipFile, ZipFile
from time import monotonic, sleep
from urllib.request import urlopen

from p3.csv_replay import replay_control, replay_speed
from p3.live_model import scoring_model
from p3.live_review import provenance, validate_labels
from p3.live_stream import LiveStream

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT / "runs" / "live-simulation"
MARKER = RUNTIME / ".p3-live-simulation"
PROJECT = ["docker", "compose", "-p", "p3-live-simulation", "-f", "compose.live.yaml"]
JOB_NAME = "Fraud Detection Pipeline"
TERMINAL = {"FINISHED", "FAILED", "CANCELED", "SUSPENDED"}
SERVICE_PORTS = {"P3_LIVE_PORT": 8765, "P3_FLINK_PORT": 8081, "P3_B2_PORT": 8088,
                 "P3_KAFKA_PORT": 19092, "P3_CASSANDRA_PORT": 19042}
REST = """
import json, sys
from urllib.request import Request, urlopen
request = Request("http://jobmanager:8081" + sys.argv[2], method=sys.argv[1])
with urlopen(request, timeout=8) as response:
    print(response.read().decode() or "{}")
"""


def atomic_json(path, value):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value) + "\n")
    temp.replace(path)


def runtime_guard():
    if RUNTIME.parent.is_symlink() or RUNTIME.is_symlink() or MARKER.is_symlink():
        raise ValueError("Đường dẫn dữ liệu mô phỏng không được là liên kết tượng trưng.")
    if RUNTIME.exists() and not MARKER.is_file():
        raise ValueError(f"{RUNTIME} không phải thư mục dữ liệu mô phỏng được quản lý.")


@contextmanager
def administration():
    runtime_guard()
    RUNTIME.parent.mkdir(exist_ok=True)
    path = RUNTIME.parent / ".live-simulation.lock"
    if path.is_symlink():
        raise ValueError("Đường dẫn khóa mô phỏng không hợp lệ.")
    with path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        runtime_guard()
        yield


def requested_settings():
    run = os.environ.get("RUN_ID", "live-001")
    if not re.fullmatch(r"live-[a-z0-9-]{1,48}", run):
        raise ValueError("RUN_ID phải có dạng live-001.")
    ports = {name: int(os.environ.get(name, default)) for name, default in SERVICE_PORTS.items()}
    if any(not 1 <= port <= 65535 for port in ports.values()) or len(set(ports.values())) != len(ports):
        raise ValueError("Các cổng phải khác nhau và nằm trong khoảng 1 đến 65535.")
    budget = int(os.environ.get("REVIEW_K", "100"))
    if not 1 <= budget <= 100:
        raise ValueError("REVIEW_K phải nằm trong khoảng 1 đến 100.")
    image = os.environ.get("S1_SCORER_IMAGE", "p3-s1-scorer:local")
    return {"run_id": run, "ports": ports,
            "scorer_image": image, "review_budget": budget}


def require_clean_session():
    if (RUNTIME / "clear-progress.json").exists():
        raise ValueError("Phiên đang dọn dở. Kiểm tra clear-progress.json và hoàn tất make clear-data.")


def settings():
    path = RUNTIME / "infra.json"
    if not path.is_file():
        raise ValueError("Chưa có hạ tầng mô phỏng. Chạy make infra-up trước.")
    return json.loads(path.read_text())


class Compose:
    def __init__(self, config):
        self.settings = config
        self.run = config["run_id"]
        self.prefix = "p3." + self.run
        self.model = scoring_model()
        self.base = PROJECT + ["--profile", "scarff"]
        self.env = {**os.environ, **{key: str(port) for key, port in config["ports"].items()},
                    "S1_TOPIC_PREFIX": self.prefix, "S1_SCORER_IMAGE": config["scorer_image"],
                    "P3_SCORE_BUNDLE": str(self.model["bundle"]), "P3_SCORE_LOCK": str(self.model["lock"])}

    def __call__(self, *arguments, capture=False, timeout=None):
        result = subprocess.run([*self.base, *arguments], env=self.env, check=True, text=True,
                                stdout=subprocess.PIPE if capture else None, timeout=timeout)
        return result.stdout.strip() if capture else None

    def flink(self, path, method="GET"):
        return json.loads(self("exec", "-T", "scorer", "python", "-c", REST, method, path,
                               capture=True, timeout=15))

    def scorer_identity(self):
        probe = ('import urllib.request; '
                 'print(urllib.request.urlopen("http://127.0.0.1:8088/health/ready",timeout=4).read().decode())')
        return json.loads(self("exec", "-T", "scorer", "python", "-c", probe, capture=True, timeout=10))

    def active_jobs(self):
        jobs = self.flink("/jobs/overview")["jobs"]
        return [job for job in jobs if job["name"] == JOB_NAME and job["state"] not in TERMINAL]


def wait_for(check, limit, message):
    end = monotonic() + limit
    while monotonic() < end:
        if result := check():
            return result
        sleep(.7)
    raise TimeoutError(message)


def docker():
    subprocess.run(["docker", "info", "--format", "Docker Engine {{.ServerVersion}}"], check=True)
    subprocess.run(["docker", "compose", "version"], check=True)


def build_image():
    Compose(requested_settings())("build", "scorer")


def infra_up():
    config = requested_settings()
    with administration():
        require_clean_session()
        path = RUNTIME / "infra.json"
        if path.exists() and {**config, **settings()} != config:
            raise ValueError("Phiên đang dùng RUN_ID, image hoặc cổng khác. Chạy make reset để tạo phiên mới.")
        if RUNTIME.exists() and not path.exists() and any(x != MARKER for x in RUNTIME.iterdir()):
            raise ValueError("Có dữ liệu từ quy trình cũ. Chạy make reset để dựng Session Cluster.")
        subprocess.run(["docker", "image", "inspect", config["scorer_image"]],
                       stdout=subprocess.DEVNULL, check=True)
        RUNTIME.mkdir(exist_ok=True)
        MARKER.touch(exist_ok=True)
        atomic_json(path, config)
        project = Compose(config)
        services = ["kafka", "scorer", "jobmanager", "taskmanager", "cassandra"]
        project("up", "-d", "--no-build", "--wait", "--wait-timeout", "145", *services, timeout=170)
        wait_for(lambda: project.flink("/overview")["slots-total"] > 0,
                 35, "TaskManager chưa đăng ký slot với Flink.")
        print("Hạ tầng sẵn sàng. Dùng make submit-job để nạp JAR.", flush=True)


def checkpoint(project, job_id):
    result = project.flink(f"/jobs/{job_id}/checkpoints").get("latest", {}).get("completed")
    if result:
        path = result.get("external_path")
        if isinstance(path, str) and path.startswith(f"file:/") and f"/checkpoints/{project.run}/" in path:
            return path
    return None


def deployment(project, jar):
    def sha(path):
        with Path(path).open("rb") as handle:
            return file_digest(handle, "sha256").hexdigest()
    return {"run_id": project.run, "topic": project.prefix + ".transactions", "partition": 0,
            "parallelism": 1, "jar": sha(jar), "bundle": project.model["manifest_hash"],
            "spec": sha(project.model["spec"]), "lock": sha(project.model["lock"]),
            "history": project.model["history_spec_hash"], "stream": sha(ROOT / "configs/s2-b2.json")}


def compatible(previous, current):
    old = previous.get("deployment", {})
    changed = [key for key, value in current.items() if old.get(key) != value]
    if changed:
        raise ValueError("Phiên không tương thích với checkpoint: " + ", ".join(changed))


def check_restore(project, restore):
    if not restore:
        raise ValueError("Thiếu checkpoint cho phiên đã có dữ liệu.")
    url = urlsplit(restore)
    if url.scheme != "file" or url.netloc or url.query or url.fragment or not re.fullmatch(
            rf"/checkpoints/{re.escape(project.run)}/[0-9a-f]{{32}}/chk-\d+/?", url.path):
        raise ValueError("Đường dẫn checkpoint không khớp phiên.")
    project("exec", "-T", "jobmanager", "test", "-s", url.path.rstrip("/") + "/_metadata", timeout=10)


def cancel_existing(project, previous):
    active = project.active_jobs()
    if not active:
        job_id = previous.get("id", "")
        if re.fullmatch(r"[0-9a-f]{32}", job_id):
            jobs = project.flink("/jobs/overview")["jobs"]
            if any(job["jid"] == job_id and job["name"] == JOB_NAME for job in jobs):
                return checkpoint(project, job_id) or previous.get("checkpoint")
        return previous.get("checkpoint")
    if len(active) != 1 or active[0]["jid"] != previous.get("id"):
        raise ValueError("Job đang chạy không khớp hồ sơ phiên. Giữ nguyên job.")
    primary = active[0]["jid"]
    latest = checkpoint(project, primary)
    if latest or (RUNTIME / project.run / "producer.json").is_file():
        check_restore(project, latest)
    atomic_json(RUNTIME / "job.json", {**previous, "checkpoint": latest})
    job_ids = {job["jid"] for job in active}
    if any(not re.fullmatch(r"[0-9a-f]{32}", job_id) for job_id in job_ids):
        raise ValueError("Flink trả JobID không hợp lệ.")
    for job_id in sorted(job_ids):
        print(f"Cancel {JOB_NAME} ({job_id})", flush=True)
        project.flink(f"/jobs/{job_id}?mode=cancel", "PATCH")
    wait_for(lambda: not any(job["jid"] in job_ids for job in project.active_jobs()),
             45, "Job cũ chưa dừng. Hủy submit để tránh chạy song song.")
    return checkpoint(project, primary) or latest


def submit_job():
    jar = Path(os.environ.get("P3_JOB_JAR", "streaming/target/p3-flink-s1-1.0.0.jar")).resolve()
    if not jar.is_file():
        raise ValueError("Chưa có JAR Flink. Chạy make build-job.")
    try:
        with ZipFile(jar) as archive:
            archive.getinfo("p3/s1/StatefulJob.class")
            archive.getinfo("org/apache/flink/connector/kafka/source/KafkaSource.class")
    except (BadZipFile, KeyError) as exc:
        raise ValueError("JAR Flink không hợp lệ. Chạy lại make build-job.") from exc
    with administration():
        require_clean_session()
        project = Compose(settings())
        path = RUNTIME / "job.json"
        previous = json.loads(path.read_text()) if path.exists() else {}
        current = deployment(project, jar)
        if previous or (RUNTIME / project.run / "producer.json").exists():
            compatible(previous, current)
        if project.scorer_identity()["bundle_manifest_hash"] != project.model["manifest_hash"]:
            raise ValueError("Bộ đánh giá đang dùng phiên bản khác. Chạy make refresh-scorer trước.")
        project("cp", str(jar), "jobmanager:/tmp/p3-job.jar", timeout=25)
        project("cp", str(project.model["lock"]), "jobmanager:/tmp/p3-live-model-lock.json", timeout=20)
        project("cp", str(project.model["bundle"] / "features-snapshot.json"),
                "jobmanager:/tmp/p3-live-feature-spec.json", timeout=20)
        restore = cancel_existing(project, previous)
        if restore or (RUNTIME / project.run / "producer.json").exists():
            check_restore(project, restore)
        record = {"deployment": current, "checkpoint": restore, "previous_id": previous.get("id")}
        atomic_json(path, record)
        if project.active_jobs():
            raise RuntimeError("Flink vẫn có job cùng tên. Hủy submit để tránh chạy song song.")
        args = ["exec", "-T", "jobmanager", "flink", "run", "-d", "-m", "jobmanager:8081", "-p", "1"]
        if restore:
            print(f"Khôi phục từ checkpoint {restore}", flush=True)
            args += ["-s", restore]
        config = "/config/s2-b2.json"
        args += ["-c", "p3.s1.StatefulJob", "/tmp/p3-job.jar", "/tmp/p3-live-model-lock.json",
                 "/tmp/p3-live-feature-spec.json", config, "kafka:9092", project.prefix, project.run,
                 project.prefix + "-" + project.run, f"file:///checkpoints/{project.run}",
                 "http://scorer:8088/v1/predict"]
        output = project(*args, capture=True, timeout=55)
        print(output, flush=True)
        match = re.search(r"JobID\s+([0-9a-f]{32})", output)
        if not match:
            raise RuntimeError("Flink chưa trả JobID sau khi submit.")
        job_id = match[1]
        atomic_json(path, {**record, "id": job_id})
        def ready():
            state = project.flink(f"/jobs/{job_id}")["state"]
            if state in TERMINAL:
                raise RuntimeError(f"Job mới kết thúc với trạng thái {state}.")
            return state == "RUNNING" and checkpoint(project, job_id)
        finished_checkpoint = wait_for(ready, 55, "Job mới chưa hoàn tất checkpoint đầu tiên.")
        atomic_json(path, {**record, "id": job_id, "checkpoint": finished_checkpoint})
        print(f"{JOB_NAME} sẵn sàng ({job_id}).", flush=True)


def refresh_scorer():
    with administration():
        project = Compose(settings())
        path = RUNTIME / "job.json"
        if path.exists() or project.active_jobs() or (RUNTIME / project.run / "producer.json").exists():
            prior = json.loads(path.read_text()) if path.is_file() else {}
            compatible(prior, {"bundle": project.model["manifest_hash"], "spec": project.model["feature_spec_file_sha256"]})
        project("up", "-d", "--no-build", "--no-deps", "--wait", "--wait-timeout", "65", "scorer", timeout=85)
        if project.scorer_identity()["bundle_manifest_hash"] != project.model["manifest_hash"]:
            raise ValueError("Phiên bản điểm rủi ro chưa khớp.")
        print(f"Bộ đánh giá sẵn sàng ({project.model['version']}).", flush=True)


def port_forward():
    with administration():
        project = Compose(settings())
        project.flink("/overview")
        project("up", "-d", "--no-deps", "--wait", "--wait-timeout", "20", "ports", timeout=35)
        ports = project.settings["ports"]
        print(f"Flink http://127.0.0.1:{ports['P3_FLINK_PORT']}/")
        print(f"Bộ chấm điểm http://127.0.0.1:{ports['P3_B2_PORT']}/health/ready")
        print(f"Kafka 127.0.0.1:{ports['P3_KAFKA_PORT']}")
        print(f"Cassandra 127.0.0.1:{ports['P3_CASSANDRA_PORT']}")
        ensure_monitor(project)


def replay_file():
    csv = Path(os.environ.get("CSV_FILE", "data/raw/ieee_cis/test_transaction.csv")).resolve()
    identity = os.environ.get("IDENTITY_CSV")
    identity = Path(identity).resolve() if identity else None
    for path in (csv, identity):
        if path is not None and not path.is_file():
            raise ValueError(f"Không tìm thấy file CSV {path}.")
    return csv, identity


def enabled(lock):
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    fcntl.flock(lock, fcntl.LOCK_UN)
    return False


def monitor_ready(project, saved=False):
    port = project.settings["ports"]["P3_LIVE_PORT"]
    try:
        with urlopen(f"http://127.0.0.1:{port}/api/live/health", timeout=2) as response:
            health = json.load(response)
        path = RUNTIME / project.run / "monitor.sqlite"
        if not path.is_file():
            return False
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            session = db.execute("SELECT value FROM state WHERE key='session_id'").fetchone()
        return (health.get("run_id") == project.run and health.get("ready") and not health.get("error")
                and ((session and health.get("session_id") == json.loads(session[0]))
                     or (saved and not session and health.get("session_id") is None))
                and health.get("mode") == ("saved" if saved else "live")
                and (saved or health.get("worker_alive") and health.get("model_hash") == project.model["manifest_hash"]))
    except (OSError, ValueError, sqlite3.Error):
        return False


def ensure_monitor(project, *, saved=False):
    if not saved:
        require_clean_session()
    ports = project.settings["ports"]
    python = os.environ.get("P3_PYTHON", ".venv/bin/python")
    run = RUNTIME / project.run
    if saved and not (run / "monitor.sqlite").is_file():
        raise ValueError("Chưa có dữ liệu giao dịch đã lưu cho phiên này.")
    run.mkdir(exist_ok=True)
    monitor_state = RUNTIME / "monitor.json"
    if not saved and monitor_state.is_file():
        prior = json.loads(monitor_state.read_text())
        if prior.get("saved") or prior.get("model_hash") != project.model["manifest_hash"]:
            stop_process(project.settings, "monitor", {b"p3.live_dashboard"})
    with (RUNTIME / "monitor.lock").open("a") as lock:
        running = enabled(lock)
        if running and saved and (not monitor_state.exists() or not json.loads(monitor_state.read_text()).get("saved")):
            raise ValueError("Monitor live đang ghi dữ liệu. Dừng luồng trước khi mở phiên chỉ đọc.")
        if not running:
            if not saved:
                subprocess.run([python, "-B", "-c", "import confluent_kafka, cassandra"], check=True)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            cmd = [python, "-B", "-m", "p3.live_dashboard", "--run", str(run), "--run-id", project.run,
                   "--port", str(ports["P3_LIVE_PORT"]), "--broker", f"127.0.0.1:{ports['P3_KAFKA_PORT']}",
                   "--review-budget", str(project.settings.get("review_budget", 100))]
            cmd += ["--cassandra-port", str(ports["P3_CASSANDRA_PORT"])]
            if saved:
                cmd += ["--saved"]
            with (run / "monitor.log").open("a") as log:
                child = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                         start_new_session=True, pass_fds=(lock.fileno(),))
            atomic_json(monitor_state, {"pid": child.pid, "saved": saved,
                                        "model_hash": None if saved else project.model["manifest_hash"]})
    wait_for(lambda: monitor_ready(project, saved), 25, f"Dashboard chưa sẵn sàng. Xem {run / 'monitor.log'}.")
    print(f"Dashboard http://127.0.0.1:{ports['P3_LIVE_PORT']}/live", flush=True)


def monitor():
    with administration():
        ensure_monitor(Compose(settings()))


def view_saved():
    with administration():
        config = settings()
        ensure_monitor(SimpleNamespace(settings=config, run=config["run_id"]), saved=True)


def label_source(csv):
    custom = os.environ.get("REVIEW_LABELS")
    if custom == "off":
        return None
    default = ROOT / "runs/prepared-p2-001/labels/train.parquet"
    if custom:
        path = Path(custom).resolve()
        if not path.is_file():
            raise ValueError(f"Không tìm thấy tập nhãn xác minh {path}.")
        return str(path)
    if csv == (ROOT / "data/raw/ieee_cis/train_transaction.csv").resolve() and default.is_file():
        return str(default)
    return None


def replay():
    csv, identity = replay_file()
    speed = replay_speed(os.environ.get("REPLAY_SPEED", "1000"))
    labels = label_source(csv)
    label_hash = validate_labels(labels) if labels else None
    split = "test" if csv.name == "test_transaction.csv" else "train"
    if identity is None and csv.name == split + "_transaction.csv":
        default_identity = csv.with_name(split + "_identity.csv")
        if default_identity.is_file():
            identity = default_identity
    origin = provenance(csv, identity, split)
    python = os.environ.get("P3_PYTHON", ".venv/bin/python")
    with administration():
        project = Compose(settings())
        ports = project.settings["ports"]
        try:
            with urlopen(f"http://127.0.0.1:{ports['P3_FLINK_PORT']}/jobs/overview", timeout=4) as response:
                jobs = json.load(response)["jobs"]
        except OSError as exc:
            raise ValueError("Chưa kết nối được Flink trên localhost. Chạy make port-forward.") from exc
        job_info = json.loads((RUNTIME / "job.json").read_text())
        compatible(job_info, deployment(project, Path(os.environ.get("P3_JOB_JAR", "streaming/target/p3-flink-s1-1.0.0.jar"))))
        if not any(job["name"] == JOB_NAME and job["jid"] == job_info["id"] and job["state"] == "RUNNING" for job in jobs):
            raise ValueError("Chưa có job Fraud Detection Pipeline đang chạy. Chạy make submit-job.")
        ensure_monitor(project)
        subprocess.run([python, "-B", "-c", "import confluent_kafka"], check=True)
        output = RUNTIME / project.run
        if (output / "producer.json").exists():
            raise ValueError("Phiên đã phát dữ liệu. Chạy make reset trước khi phát lại từ đầu.")
        lock = (RUNTIME / "replay.lock").open("a")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        atomic_json(output / "producer.json", {**origin, "csv": str(csv), "identity": str(identity) if identity else None,
                    "labels": labels, "labels_sha256": label_hash, "spec": str(project.model["spec"]),
                    "spec_sha256": project.model["feature_spec_file_sha256"],
                    "bundle_hash": project.model["manifest_hash"], "split": split, "speed": speed, "state": "starting",
                    "sent": 0, "received": 0, "error": None})
        atomic_json(RUNTIME / "replay.json", {"pid": os.getpid()})
        if labels:
            print(f"Nguồn nhãn đối soát: {Path(labels).name}", flush=True)
        os.set_inheritable(lock.fileno(), True)
        cmd = [python, "-B", "-m", "p3.live_producer", "--run", str(output), "--run-id", project.run,
               "--broker", f"127.0.0.1:{ports['P3_KAFKA_PORT']}"]
    os.execvpe(python, cmd, os.environ)


def pause_or_resume(paused):
    with administration():
        config = settings()
        with (RUNTIME / "replay.lock").open("a") as lock:
            if not enabled(lock):
                raise ValueError("Chưa có tiến trình replay. Chạy make replay trước.")
        marker = RUNTIME / config["run_id"] / "replay-control.json"
        producer = json.loads(marker.with_name("producer.json").read_text())
        if producer["state"] not in {"starting", "running"}:
            raise ValueError("Producer đã phát hết CSV hoặc đã dừng.")
        control = replay_control(marker)
        paused_since = control["paused_since"]
        if paused:
            if paused_since is None:
                control["paused_since"] = monotonic()
                atomic_json(marker, control)
            print("Tạm dừng producer. Kafka và Flink tiếp tục xử lý bản tin đã nhận.")
        else:
            if paused_since is not None:
                control["paused_seconds"] += monotonic() - paused_since
                control["paused_since"] = None
                atomic_json(marker, control)
            print("Tiếp tục producer theo đồng hồ replay.")


def stop_process(config, name, modules):
    with (RUNTIME / f"{name}.lock").open("a") as lock:
        if not enabled(lock):
            return
        pid = json.loads((RUNTIME / f"{name}.json").read_text())["pid"]
        try:
            args = Path(f"/proc/{pid}/cmdline").read_bytes().rstrip(b"\0").split(b"\0")
        except FileNotFoundError:
            if not enabled(lock):
                return
            raise
        run = str(RUNTIME / config["run_id"]).encode()
        if len(args) < 4 or args[1:3] != [b"-B", b"-m"] or args[3] not in modules or run not in args:
            raise ValueError(f"Không xác định được đúng tiến trình {name}.")
        try:
            os.kill(pid, signal.SIGINT)
        except ProcessLookupError:
            pass
        wait_for(lambda: not enabled(lock), 35, f"Tiến trình {name} chưa dừng.")


def report():
    with administration():
        run = RUNTIME / settings()["run_id"]
        path = run / "report.json"
        if not path.is_file():
            index = run / "monitor.sqlite"
            if index.is_file():
                try:
                    with closing(sqlite3.connect(index.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                        check = LiveStream.reconciliation(db)
                except sqlite3.Error as exc:
                    raise ValueError("Chưa đọc được kết quả đối soát của phiên.") from exc
                if check.get("reason"):
                    raise ValueError(check["reason"] + " Xem chi tiết ở tab Đối soát.")
            raise ValueError("Phiên chưa hoàn tất đối soát. Xem trạng thái trên dashboard.")
        raw = path.read_text()
        data = json.loads(raw)
        if "revision" in data:
            with closing(sqlite3.connect((run / "monitor.sqlite").resolve().as_uri() + "?mode=ro", uri=True)) as db:
                row = db.execute("SELECT value FROM state WHERE key='revision'").fetchone()
                producer = json.loads((run / "producer.json").read_text())
                check = LiveStream.reconciliation(db)
                if (data["revision"] != (json.loads(row[0]) if row else 0)
                        or check.get("status") != "matched" or check != data.get("reconciliation")
                        or producer.get("ack_id") != check.get("ack_id")
                        or producer.get("received") != data.get("producer_acknowledged")
                        or producer.get("sent") != data.get("offered")
                        or producer.get("state") != ("sent" if data.get("source_complete") else "interrupted")):
                    raise ValueError("Báo cáo đã cũ. Phiên đang đối soát lại.")
        if data.get("reconciliation", {}).get("status") != "matched":
            print("Báo cáo cũ chưa xác minh theo từng offset ACK.", file=sys.stderr)
        if not data.get("source_complete"):
            print("Nguồn dừng giữa phiên. Báo cáo chỉ bao gồm phần đã phát.", file=sys.stderr)
        print(raw, end="")


@contextmanager
def closing_cluster(port):
    from cassandra.cluster import Cluster

    cluster = Cluster(["127.0.0.1"], port=port, connect_timeout=5)
    try:
        yield cluster
    finally:
        cluster.shutdown()


def clear_data():
    import shutil
    from contextlib import ExitStack
    from p3.scarff_live import delete_run, run_partitions

    with administration(), ExitStack() as stack:
        if not (RUNTIME / "infra.json").is_file():
            raise ValueError("Chưa có hạ tầng mô phỏng đang chạy. Dùng make live để khởi động.")
        config = settings()
        project = Compose(config)
        project.flink("/overview")
        jar = Path(os.environ.get("P3_JOB_JAR", "streaming/target/p3-flink-s1-1.0.0.jar")).resolve()
        if not jar.is_file():
            raise ValueError("Chưa có JAR Flink. Chạy make build-job trước khi xóa dữ liệu phiên.")
        with ZipFile(jar) as archive:
            archive.getinfo("p3/s1/StatefulJob.class")
        directory = RUNTIME / project.run
        if not re.fullmatch(r"live-[a-z0-9-]{1,48}", project.run) or directory.is_symlink():
            raise ValueError("Thư mục phiên không hợp lệ.")
        cluster = stack.enter_context(closing_cluster(config["ports"]["P3_CASSANDRA_PORT"]))
        db = cluster.connect("p3_scarff")
        run_partitions(db, project.run)
        progress = RUNTIME / "clear-progress.json"
        job_path = RUNTIME / "job.json"
        owner = json.loads(job_path.read_text()) if job_path.is_file() else {}
        if progress.is_file() and json.loads(progress.read_text()).get("run_id") != project.run:
            raise ValueError("Lần dọn trước thuộc phiên khác.")
        if owner and owner.get("deployment", {}).get("run_id") != project.run:
            raise ValueError("Hồ sơ triển khai không xác định đúng run cần dọn.")
        if any(job["jid"] != owner.get("id") for job in project.active_jobs()):
            raise ValueError("Có job Flink không thuộc hồ sơ phiên.")
        atomic_json(progress, {"run_id":project.run,"stage":"preflight"})
        stop_process(config, "replay", {b"p3.live_producer", b"p3.live_dashboard"})
        stop_process(config, "monitor", {b"p3.live_dashboard"})

        active = project.active_jobs()
        if any(job["jid"] != owner.get("id") for job in active):
            raise ValueError("Job Flink thay đổi trong khi dừng phiên. Chưa xóa dữ liệu.")
        job_ids = {job["jid"] for job in active}
        if any(not re.fullmatch(r"[0-9a-f]{32}", job_id) for job_id in job_ids):
            raise ValueError("Flink trả JobID không hợp lệ; chưa xóa dữ liệu.")
        for job_id in sorted(job_ids):
            project.flink(f"/jobs/{job_id}?mode=cancel", "PATCH")
        wait_for(lambda: not any(job["jid"] in job_ids for job in project.active_jobs()),
                 45, "Flink job chưa dừng; chưa xóa dữ liệu.")

        atomic_json(progress, {"run_id":project.run,"stage":"stopped"})
        groups = project("exec", "-T", "kafka", "kafka-consumer-groups", "--bootstrap-server", "kafka:9092",
                         "--list", capture=True, timeout=15).splitlines()
        consumer_groups = {project.prefix + ".ingress", project.prefix + ".monitor"}
        for group in sorted(consumer_groups.intersection(groups)):
            project("exec", "-T", "kafka", "kafka-consumer-groups", "--bootstrap-server", "kafka:9092",
                    "--delete", "--group", group, timeout=15)

        project("exec", "-T", "jobmanager", "rm", "-rf", f"/checkpoints/{project.run}", timeout=15)
        topics = {project.prefix + "." + suffix for suffix in
                  ("transactions", "decisions", "diagnostics", "history", "dlq")}

        def topic_list():
            output = project("exec", "-T", "kafka", "kafka-topics", "--bootstrap-server", "kafka:9092",
                             "--list", capture=True, timeout=15)
            return set(output.splitlines())

        for topic in sorted(topics & topic_list()):
            project("exec", "-T", "kafka", "kafka-topics", "--bootstrap-server", "kafka:9092",
                    "--delete", "--topic", "^" + re.escape(topic) + "$", timeout=15)
        wait_for(lambda: not topics.intersection(topic_list()), 30,
                 "Kafka chưa xóa xong topic phiên; chưa xóa dữ liệu hoàn toàn.")
        project("run", "--rm", "--no-deps", "kafka-init", timeout=30)

        delete_run(db, project.run)
        atomic_json(progress, {"run_id":project.run,"stage":"services-clean"})
        if directory.exists():
            shutil.rmtree(directory)
        for name in ("job.json", "monitor.json", "replay.json"):
            (RUNTIME / name).unlink(missing_ok=True)
        print("Dữ liệu phiên đã xóa; hạ tầng Compose vẫn hoạt động.", flush=True)
        progress.unlink(missing_ok=True)
    submit_job()
    monitor()


def reset():
    import shutil

    with administration():
        if (RUNTIME / "infra.json").is_file():
            config = settings()
            stop_process(config, "replay", {b"p3.live_producer", b"p3.live_dashboard"})
            stop_process(config, "monitor", {b"p3.live_dashboard"})
        else:
            config = requested_settings()
        Compose(config)("--profile", "*", "down", "--timeout", "5", "--volumes", "--remove-orphans", timeout=45)
        if MARKER.is_file():
            shutil.rmtree(RUNTIME)
        print("Đã xóa dữ liệu mô phỏng, Kafka, checkpoint Flink, Cassandra và dashboard.")


COMMANDS = {"docker": docker, "build-image": build_image, "infra-up": infra_up, "submit-job": submit_job,
            "port-forward": port_forward, "refresh-scorer": refresh_scorer, "monitor": monitor, "view-saved": view_saved, "replay": replay,
            "report": report, "clear-data": clear_data, "pause": lambda: pause_or_resume(True),
            "resume": lambda: pause_or_resume(False), "reset": reset}


def main():
    os.chdir(ROOT)
    try:
        COMMANDS[sys.argv[1]]()
    except (KeyError, ValueError, OSError, TimeoutError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"Lỗi: {exc}", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
