"""Calls from the controller to worker APIs, over one shared httpx client."""
import asyncio
import hashlib
import logging
from dataclasses import dataclass
from typing import Literal

import httpx

from . import config, ha, tls

log = logging.getLogger("controller.workers")

_client: httpx.AsyncClient | None = None
_slots: asyncio.Semaphore
_worker_slots: dict[str, asyncio.Semaphore] = {}


async def start() -> None:
    global _client, _slots
    _slots = asyncio.Semaphore(config.MAX_WORKER_CALLS)
    _worker_slots.clear()
    _client = httpx.AsyncClient(
        headers={"X-Internal-Token": config.INTERNAL_TOKEN} if config.INTERNAL_TOKEN else None,
        timeout=httpx.Timeout(10.0, connect=2.0, pool=None),
        limits=httpx.Limits(max_connections=None, max_keepalive_connections=config.MAX_WORKER_CALLS),
        verify=tls.context(),
        trust_env=False,  # never send chunks through a proxy
    )


async def stop() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


@dataclass
class ChunkFetch:
    outcome: Literal["ok", "corrupt", "missing", "unreachable"]
    data: bytes = b""
    detail: str = ""


async def _call(method: str, url: str, **kw) -> httpx.Response | None:
    """One request. None if there was no answer; the error is logged."""
    worker = _worker_slots.setdefault(url.split("/internal/")[0], asyncio.Semaphore(config.MAX_CALLS_PER_WORKER))
    if ha.ENABLED:
        # Nothing is destroyed because of a change that another controller might not know about.
        if method in ("DELETE", "POST") and not await ha.confirmed():
            log.warning("%s %s was not sent: the other controllers have not confirmed the change behind it", method, url)
            return None
        kw["headers"] = {**kw.get("headers", {}), "X-Controller-Term": str(ha.term())}
    try:
        async with worker, _slots:
            r = await _client.request(method, url, **kw)
        if ha.ENABLED and r.status_code == 412:
            ha.outranked(int(r.headers.get("x-controller-term") or 0))
        return r
    except httpx.HTTPError as e:
        log.warning("%s %s failed: %r", method, url, e)
        return None


async def put_chunk(worker_url: str, chunk_id: str, data: bytes, checksum: str) -> bool:
    """Store a chunk on a worker. True only if the worker confirmed it (201)."""
    r = await _call("PUT", f"{worker_url}/internal/chunks/{chunk_id}", content=data, headers={"X-Chunk-Checksum": checksum})
    if r is not None and r.status_code != 201:
        log.warning("PUT %s to %s rejected: %s %s", chunk_id, worker_url, r.status_code, r.text[:200])
    return r is not None and r.status_code == 201


async def get_chunk(worker_url: str, chunk_id: str, expected_checksum: str) -> ChunkFetch:
    """Fetch a chunk and check it against the controller's checksum (the authority for integrity).

    corrupt     - the worker said 409, or the bytes do not match expected_checksum
    missing     - the worker does not have the chunk (404)
    unreachable - connection error, timeout or any other answer; treated as transient
    """
    r = await _call("GET", f"{worker_url}/internal/chunks/{chunk_id}")
    if r is None:
        return ChunkFetch("unreachable", detail="no answer")
    if r.status_code == 409:
        return ChunkFetch("corrupt", detail="worker reported checksum failure")
    if r.status_code == 404:
        return ChunkFetch("missing", detail="worker does not have the chunk")
    if r.status_code != 200:
        return ChunkFetch("unreachable", detail=f"HTTP {r.status_code}")
    actual = await asyncio.to_thread(lambda: hashlib.sha256(r.content).hexdigest())
    if actual != expected_checksum:
        return ChunkFetch("corrupt", detail=f"bytes hash to {actual[:12]}…, expected {expected_checksum[:12]}…")
    return ChunkFetch("ok", data=r.content)


async def delete_chunk(worker_url: str, chunk_id: str) -> bool:
    """Delete a chunk. True if it is gone (deleted now, or already absent)."""
    r = await _call("DELETE", f"{worker_url}/internal/chunks/{chunk_id}")
    return r is not None and r.status_code in (204, 404)


async def quarantine_chunk(worker_url: str, chunk_id: str) -> bool:
    """Move a chunk nobody knows out of the way without destroying it."""
    r = await _call("POST", f"{worker_url}/internal/chunks/{chunk_id}/quarantine")
    return r is not None and r.status_code in (204, 404)


async def restore_chunk(worker_url: str, chunk_id: str) -> bool:
    """Bring a chunk back from quarantine, if the worker still has it there."""
    r = await _call("POST", f"{worker_url}/internal/chunks/{chunk_id}/restore")
    return r is not None and r.status_code == 204


async def list_chunks(worker_url: str, worker_id: str, after: str, limit: int, verify: bool) -> tuple[list[dict], bool] | None:
    """One page of the worker's own chunk list and whether it was the last, or None if there was no answer."""
    r = await _call("GET", f"{worker_url}/internal/workers/{worker_id}/chunks", timeout=httpx.Timeout(30.0, connect=2.0),
                    params={"after": after, "limit": limit, "verify": "true" if verify else "false"})
    if r is None or r.status_code != 200:
        return None
    return r.json()["chunks"], r.json()["last"]
