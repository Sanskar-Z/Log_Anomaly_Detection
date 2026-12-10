from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

LOG_PATH = Path("/var/log/demo/demo-app.log")
LOG_LOCK = threading.Lock()


def write_event(level: str, message: str, status_code: int) -> None:
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "level": level,
        "service": "checkout-api",
        "message": message,
        "status_code": status_code,
    }
    line = json.dumps(record)
    with LOG_LOCK:
        with LOG_PATH.open("a", encoding="utf-8") as log_file:
            log_file.write(line + "\n")
            log_file.flush()
        print(line, flush=True)


class DemoHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        path = self.path.partition("?")[0]
        if path == "/health":
            status_code = 200
            level = "INFO"
            message = "Health check succeeded"
        elif path == "/trigger-error":
            status_code = 500
            level = "ERROR"
            message = "Database connection refused while loading checkout order"
        else:
            status_code = 404
            level = "WARN"
            message = "Unknown endpoint requested"

        write_event(level, message, status_code)
        body = b"ok\n" if status_code == 200 else b"request failed\n"
        self.send_response(status_code)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format: str, *_args: object) -> None:
        return


def generate_traffic() -> None:
    request_number = 0
    while True:
        path = "/trigger-error" if request_number % 6 == 5 else "/health"
        try:
            with urlopen(f"http://127.0.0.1:8080{path}", timeout=3) as response:
                response.read()
        except HTTPError as exc:
            exc.close()
        except URLError as exc:
            print(f"[traffic] request failed: {exc.reason}", flush=True)
        request_number += 1
        time.sleep(2)


def main() -> None:
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    LOG_PATH.touch(exist_ok=True)
    server = ThreadingHTTPServer(("0.0.0.0", 8080), DemoHandler)
    traffic_thread = threading.Thread(target=generate_traffic, daemon=True)
    traffic_thread.start()
    print("[demo-app] listening on :8080; logs: /var/log/demo/demo-app.log", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
