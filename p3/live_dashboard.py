"""Serve the observer dashboard for a terminal-launched full CSV replay."""

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from shutil import copyfileobj
from tempfile import TemporaryFile
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from p3.live_business import insights
from p3.live_explore import explore
from p3.live_stream import LiveStream

ASSETS = {
    "/live": ("monitor.html", "text/html; charset=utf-8"),
    "/monitor.css": ("monitor.css", "text/css; charset=utf-8"),
    "/archive": ("index.html", "text/html; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/samples.js": ("samples.js", "text/javascript; charset=utf-8"),
    "/live.js": ("live.js", "text/javascript; charset=utf-8"),
    "/explore.js": ("explore.js", "text/javascript; charset=utf-8"),
    "/business.js": ("business.js", "text/javascript; charset=utf-8"),
    "/workspace.js": ("workspace.js", "text/javascript; charset=utf-8"),
}


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, status, value):
        self.reply(status, json.dumps(value, ensure_ascii=False).encode(), "application/json; charset=utf-8")

    def do_GET(self):
        if self.headers.get("Host") != self.server.host:
            self.send_error(HTTPStatus.FORBIDDEN)
            return
        request = urlsplit(self.path)
        if request.path == "/":
            self.send_response(HTTPStatus.FOUND)
            self.send_header("Location", "/live")
            self.end_headers()
        elif request.path == "/api/live/health":
            stream = self.server.stream
            self.send_json(HTTPStatus.OK, {"run_id": stream.run_id, "ready": stream.ready.is_set(),
                                            "mode": "saved" if stream.read_only else "live",
                                            "session_id": stream.session_id, "model_hash": stream.bundle_hash,
                                            "worker_alive": stream.worker.is_alive(), "error": stream.error})
        elif request.path == "/api/live/transactions.csv":
            with TemporaryFile(mode="w+", encoding="utf-8-sig", newline="") as output:
                try:
                    explore(self.server.stream, parse_qs(request.query), export=output)
                except ValueError as exc:
                    self.send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                    return
                output.flush()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/csv; charset=utf-8")
                self.send_header("Content-Disposition", 'attachment; filename="transactions.csv"')
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(output.buffer.tell()))
                self.end_headers()
                output.buffer.seek(0)
                copyfileobj(output.buffer, self.wfile)
        elif request.path in {"/api/live/explore", "/api/live/insights"}:
            read = explore if request.path == "/api/live/explore" else insights
            try:
                data = read(self.server.stream, parse_qs(request.query))
            except ValueError as exc:
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            else:
                self.send_json(HTTPStatus.OK, data)
        elif request.path == "/api/live":
            params = parse_qs(request.query)
            filters = {}
            for name in ("transaction_id", "offset"):
                raw = params.get(name, [""])[-1]
                if raw and (not raw.isascii() or not raw.isdecimal() or len(raw) > 19 or int(raw) >= 2**63):
                    self.send_json(HTTPStatus.BAD_REQUEST, {"error": "Mã giao dịch hoặc offset phải là số nguyên."})
                    return
                filters[name] = int(raw) if raw else None
            status = params.get("status", [""])[-1]
            summary = params.get("summary", [""])[-1] == "1" and not (status or any(v is not None for v in filters.values()))
            data = self.server.stream.snapshot(status=status, summary=summary, **filters)
            self.send_json(HTTPStatus.OK, data)
        elif request.path in ASSETS:
            filename, mime = ASSETS[request.path]
            self.reply(HTTPStatus.OK, (self.server.assets / filename).read_bytes(), mime)
        else:
            self.send_error(HTTPStatus.NOT_FOUND)

    def do_POST(self):
        if self.path != "/api/live/threshold":
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        if (self.headers.get("Host") != self.server.host
                or self.headers.get("Origin") not in (None, "http://" + self.server.host)
                or self.headers.get("X-P3-Dashboard") != "live"
                or self.headers.get_content_type() != "application/json"):
            self.send_error(HTTPStatus.FORBIDDEN)
            return
        if self.server.stream.read_only:
            self.send_json(HTTPStatus.CONFLICT, {"error": "Phiên đã lưu chỉ hỗ trợ tra cứu."})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length < 128:
                raise ValueError("Yêu cầu vượt giới hạn.")
            data = json.loads(self.rfile.read(length))
            if not isinstance(data, dict) or set(data) != {"threshold"}:
                raise ValueError("Yêu cầu chỉ chứa ngưỡng cảnh báo.")
            threshold = self.server.stream.set_threshold(data["threshold"])
        except (ValueError, OSError) as exc:
            self.send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return
        self.send_json(HTTPStatus.OK, {"threshold": threshold})

    def log_message(self, format, *args):
        return


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--broker", default="127.0.0.1:19092")
    parser.add_argument("--cassandra-port", type=int)
    parser.add_argument("--review-budget", type=int, choices=range(1, 101), metavar="1..100", default=100)
    parser.add_argument("--saved", action="store_true", help="Mở phiên đã lưu ở chế độ tra cứu.")
    args = parser.parse_args()
    for port in (args.port, args.cassandra_port):
        if port is not None and not 1 <= port <= 65535:
            parser.error("Cổng phải nằm trong khoảng 1 đến 65535.")
    with ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.assets = Path("dashboard").resolve()
        server.host = f"127.0.0.1:{args.port}"
        server.stream = LiveStream(args.run, args.run_id, args.broker, args.cassandra_port, args.review_budget,
                                   read_only=args.saved)
        try:
            if not args.saved:
                server.stream.start()
            mode = "Đang tra cứu phiên đã lưu." if args.saved else "Đang theo dõi giao dịch."
            print(f"Dashboard http://{server.host}/live. {mode}", flush=True)
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            if not args.saved:
                server.stream.close()


if __name__ == "__main__":
    main()
