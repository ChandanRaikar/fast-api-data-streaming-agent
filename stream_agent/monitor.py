"""Low-cardinality process metrics and separate internal health/metrics port."""
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
import time


class Monitor:
    def __init__(self):
        self._lock = Lock()
        self._values = defaultdict(float)
        self._ready = False
        self._last_progress = time.monotonic()

    def inc(self, name, count=1):
        with self._lock:
            self._values[name] += count

    def observe(self, name, seconds):
        self.inc(name + "_count")
        self.inc(name + "_sum", seconds)

    def ready(self, value):
        with self._lock:
            self._ready = value

    def tick(self):
        with self._lock:
            self._last_progress = time.monotonic()

    def live(self):
        with self._lock:
            return time.monotonic() - self._last_progress < 180

    def is_ready(self):
        with self._lock:
            return self._ready

    def render(self):
        with self._lock:
            values = dict(self._values)
            values.update({"ready": int(self._ready), "progress_age_seconds": time.monotonic() - self._last_progress})
        return "".join(f"stream_agent_{name} {value}\n" for name, value in sorted(values.items()))

    def serve(self, port):
        monitor = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                if self.path == "/metrics":
                    code, body, content = 200, monitor.render(), "text/plain; version=0.0.4"
                elif self.path == "/livez":
                    code, body, content = (200 if monitor.live() else 503), "live\n", "text/plain"
                elif self.path == "/readyz":
                    code, body, content = (200 if monitor.is_ready() and monitor.live() else 503), "ready\n", "text/plain"
                else:
                    code, body, content = 404, "not found\n", "text/plain"
                data = body.encode()
                self.send_response(code)
                self.send_header("Content-Type", content)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
        server.daemon_threads = True
        Thread(target=server.serve_forever, daemon=True).start()
        return server
