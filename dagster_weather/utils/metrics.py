import os
import time
import threading
from contextlib import contextmanager
from prometheus_client import (
    Counter, Histogram,
    CollectorRegistry, multiprocess, generate_latest, CONTENT_TYPE_LATEST
)
from wsgiref.simple_server import make_server

# Mode multiprocess obligatoire avant toute déclaration de métrique
os.environ.setdefault("PROMETHEUS_MULTIPROC_DIR", "/tmp/prometheus_multiproc")
os.makedirs("/tmp/prometheus_multiproc", exist_ok=True)

pipeline_runs_total = Counter(
    "pipeline_runs_total",
    "Total runs",
    ["asset_name"],
)
pipeline_failures_total = Counter(
    "pipeline_failures_total",
    "Total failures",
    ["asset_name"],
)
pipeline_duration_seconds = Histogram(
    "pipeline_duration_seconds",
    "Duration in seconds",
    ["asset_name"],
)

_metrics_started = False

def _metrics_app(environ, start_response):
    registry = CollectorRegistry()
    multiprocess.MultiProcessCollector(registry)
    data = generate_latest(registry)
    start_response("200 OK", [("Content-Type", CONTENT_TYPE_LATEST)])
    return [data]

def start_metrics_server(port: int = 8000) -> None:
    global _metrics_started
    if _metrics_started:
        return
    try:
        server = make_server("0.0.0.0", port, _metrics_app)
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        _metrics_started = True
        print("✅ Prometheus multiprocess metrics server started on port 8000")
    except OSError:
        print("⚠️ Metrics server already running, skipping")

@contextmanager
def track_pipeline(asset_name: str):
    start = time.time()
    try:
        yield
        pipeline_runs_total.labels(asset_name=asset_name).inc()
    except Exception:
        pipeline_failures_total.labels(asset_name=asset_name).inc()
        raise
    finally:
        pipeline_duration_seconds.labels(asset_name=asset_name).observe(
            time.time() - start
        )