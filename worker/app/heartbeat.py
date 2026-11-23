"""Registration and heartbeat loop (docs/DESIGN.md, Worker).

Runs as a background task so the worker's HTTP server is already accepting
requests before the controller hears about it. Flow:
  1. Register with the controller, retrying with backoff until it succeeds.
  2. Send a heartbeat every HEARTBEAT_INTERVAL seconds.
  3. If a heartbeat gets 404 (controller forgot us or marked us dead), go back to 1.
"""
import asyncio
import logging

import httpx
from starlette.concurrency import run_in_threadpool

from . import config, store

log = logging.getLogger("worker.heartbeat")

MAX_BACKOFF = 5.0


async def _register(client: httpx.AsyncClient) -> None:
    delay = 0.5
    while True:
        try:
            r = await client.post(
                f"{config.CONTROLLER_URL}/internal/workers/register",
                json={"worker_id": config.WORKER_ID, "url": config.WORKER_URL},
            )
            if r.status_code == 200:
                log.info("registered with controller as %s", config.WORKER_ID)
                return
            log.warning("register rejected: %s %s", r.status_code, r.text)
        except httpx.HTTPError as e:
            log.warning("controller unreachable during register: %s", e)
        await asyncio.sleep(delay)
        delay = min(delay * 2, MAX_BACKOFF)


async def _heartbeat(client: httpx.AsyncClient) -> bool:
    """Send one heartbeat. Returns False if the controller wants us to register again."""
    chunk_count = await run_in_threadpool(store.count)
    disk_free = await run_in_threadpool(store.disk_free)
    try:
        r = await client.post(
            f"{config.CONTROLLER_URL}/internal/workers/heartbeat",
            json={"worker_id": config.WORKER_ID, "chunk_count": chunk_count, "disk_free": disk_free},
        )
    except httpx.HTTPError as e:
        log.warning("heartbeat failed: %s", e)
        return True  # keep trying; the controller may just be restarting
    if r.status_code == 404:
        log.info("controller does not know us as alive; registering again")
        return False
    if r.status_code != 200:
        log.warning("heartbeat rejected: %s %s", r.status_code, r.text)
    return True


async def run() -> None:
    headers = {"X-Internal-Token": config.INTERNAL_TOKEN} if config.INTERNAL_TOKEN else None
    async with httpx.AsyncClient(timeout=5.0, headers=headers) as client:
        while True:
            await _register(client)
            while True:
                await asyncio.sleep(config.HEARTBEAT_INTERVAL)
                if not await _heartbeat(client):
                    break
