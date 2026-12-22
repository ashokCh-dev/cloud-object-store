"""Registration and heartbeat loop.

Runs as a background task so the worker's HTTP server is already accepting requests before the
controller hears about it. Flow:
  1. Register with the controller, retrying with backoff until it succeeds.
  2. Send a heartbeat every HEARTBEAT_INTERVAL seconds.
  3. If a heartbeat gets 404 (controller forgot us or marked us dead), go back to 1.

The first successful registration ties this worker's data to that cluster (CLUSTER_FILE). A
controller with another database refuses it, instead of treating all of its chunks as garbage.
"""
import asyncio
import logging
import os
import ssl
import time

import httpx
from starlette.concurrency import run_in_threadpool

from . import config, store

log = logging.getLogger("worker.heartbeat")

MAX_BACKOFF = 5.0


def _cluster_id() -> str | None:
    try:
        with open(config.CLUSTER_FILE) as f:
            return f.read().strip() or None
    except FileNotFoundError:
        return None


def _join(cluster_id: str) -> None:
    tmp = config.CLUSTER_FILE + ".tmp"
    with open(tmp, "w") as f:
        f.write(cluster_id)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, config.CLUSTER_FILE)


async def _register(client: httpx.AsyncClient) -> None:
    delay = 0.5
    while True:
        try:
            r = await client.post(
                f"{config.CONTROLLER_URL}/internal/workers/register",
                json={"worker_id": config.WORKER_ID, "url": config.WORKER_URL, "rack": config.RACK, "cluster_id": _cluster_id(),
                      "capacity": store.capacity(), "disk_free": store.disk_free()},
            )
            if r.status_code == 200:
                if _cluster_id() is None:
                    _join(r.json()["cluster_id"])
                log.info("registered with controller as %s", config.WORKER_ID)
                return
            log.error("register rejected: %s %s", r.status_code, r.text)
        except httpx.HTTPError as e:
            log.warning("controller unreachable during register: %r", e)
        await asyncio.sleep(delay)
        delay = min(delay * 2, MAX_BACKOFF)


async def _heartbeat(client: httpx.AsyncClient) -> bool:
    """Send one heartbeat. Returns False if the controller wants us to register again."""
    try:
        r = await client.post(
            f"{config.CONTROLLER_URL}/internal/workers/heartbeat",
            json={"worker_id": config.WORKER_ID, "chunk_count": store.count(), "disk_free": store.disk_free(),
                  "capacity": store.capacity()},
        )
    except httpx.HTTPError as e:
        log.warning("heartbeat failed: %r", e)
        return True  # keep trying; the controller may just be restarting
    if r.status_code == 404:
        log.info("controller does not know us as alive; registering again")
        return False
    if r.status_code != 200:
        log.warning("heartbeat rejected: %s %s", r.status_code, r.text)
    return True


async def run() -> None:
    headers = {"X-Internal-Token": config.INTERNAL_TOKEN} if config.INTERNAL_TOKEN else None
    verify = ssl.create_default_context(cafile=config.TLS_CA) if config.TLS_CA else True
    next_expiry = 0.0
    async with httpx.AsyncClient(timeout=5.0, headers=headers, verify=verify, trust_env=False) as client:
        while True:
            await _register(client)
            while True:
                await asyncio.sleep(config.HEARTBEAT_INTERVAL)
                if not await _heartbeat(client):
                    break
                if time.time() > next_expiry:
                    next_expiry = time.time() + 3600
                    if n := await run_in_threadpool(store.expire_quarantine):
                        log.info("deleted %d chunks that were in quarantine for too long", n)
