"""Prometheus metrics. Cluster gauges are read from the database at scrape time."""
import hmac
import time

from fastapi import APIRouter, Header, HTTPException, Response
from prometheus_client import (CONTENT_TYPE_LATEST, REGISTRY, Counter, Gauge, Histogram, disable_created_metrics,
                               generate_latest)
from prometheus_client.core import GaugeMetricFamily

from . import config

disable_created_metrics()
EVENTS = Counter("objstore_events_total", "Cluster events", ["type"])
BYTES = Counter("objstore_object_bytes_total", "Object bytes received and sent", ["direction"])
REQUESTS = Counter("objstore_http_requests_total", "HTTP requests", ["api", "method", "status"])
LATENCY = Histogram("objstore_http_request_seconds", "Time until the last byte was sent", ["api", "method"],
                    buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 120))
RECOVERY = Histogram("objstore_recovery_seconds", "Time from losing a worker until every chunk had enough copies",
                     buckets=(5, 10, 15, 20, 30, 45, 60, 120, 300, 900, 3600))
SCRUBBED = Counter("objstore_scrubbed_chunks_total", "Chunk copies verified by scrubs and reconciliation")

TRANSFERS = Gauge("objstore_transfers", "Uploads and downloads running now")
REJECTED = Counter("objstore_transfers_rejected_total", "Transfers turned away with 503 because too many were running")

router = APIRouter(tags=["metrics"], include_in_schema=False)


class _Cluster:
    def describe(self):
        return []  # otherwise registering calls collect(), before app.db has finished loading

    def collect(self):
        from . import db
        if not db.ready():
            return
        s = db.summary()
        yield GaugeMetricFamily("objstore_objects", "Complete objects", value=s["objects"])
        yield GaugeMetricFamily("objstore_logical_bytes", "Size of all complete objects", value=s["bytes"])
        yield GaugeMetricFamily("objstore_corrupt_copies", "Copies marked corrupt", value=s["corrupt"])
        chunks = GaugeMetricFamily("objstore_chunks", "Chunks by number of available copies", labels=["copies"])
        for copies, n in s["histogram"].items():
            chunks.add_metric([str(copies)], n)
        yield chunks
        up = GaugeMetricFamily("objstore_worker_up", "1 if the worker is alive", labels=["worker", "rack"])
        free = GaugeMetricFamily("objstore_worker_free_bytes", "Free bytes reported by the worker", labels=["worker", "rack"])
        copies = GaugeMetricFamily("objstore_worker_chunk_copies", "Good chunk copies on the worker", labels=["worker", "rack"])
        for w in s["workers"]:
            up.add_metric([w["id"], w["rack"]], w["status"] == "alive")
            free.add_metric([w["id"], w["rack"]], w["disk_free"] or 0)
            copies.add_metric([w["id"], w["rack"]], s["copies"].get(w["id"], 0))
        yield from (up, free, copies)


REGISTRY.register(_Cluster())


def _check(authorization: str | None) -> None:
    if config.METRICS_TOKEN and not hmac.compare_digest(authorization or "", f"Bearer {config.METRICS_TOKEN}"):
        raise HTTPException(401, {"error": "unauthorized", "message": "metrics need 'Authorization: Bearer <METRICS_TOKEN>'"})


@router.get("/metrics")
def metrics(authorization: str | None = Header(default=None)) -> Response:
    _check(authorization)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/metrics/targets")
def targets(authorization: str | None = Header(default=None)) -> list[dict]:
    """Prometheus HTTP service discovery: every registered worker, on whichever machine it runs."""
    _check(authorization)
    from . import db
    out = []
    for w in db.list_workers():
        scheme, _, address = w["url"].partition("://")
        out.append({"targets": [address], "labels": {"__scheme__": scheme, "worker": w["id"], "rack": w["rack"]}})
    return out


class Middleware:
    """Counts requests and measures how long each one takes, including streaming."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"].startswith(("/metrics", "/health")):
            return await self.app(scope, receive, send)
        start, status = time.perf_counter(), 500

        async def wrapped(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, wrapped)
        finally:
            api = "s3" if scope.get("objstore_s3") else "internal" if scope["path"].startswith("/internal") else "native"
            REQUESTS.labels(api, scope["method"], status).inc()
            LATENCY.labels(api, scope["method"]).observe(time.perf_counter() - start)
