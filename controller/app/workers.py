"""Calls from the controller to worker APIs (spec §6), over one shared httpx client."""
import hashlib
import logging
from dataclasses import dataclass
from typing import Literal

import httpx

from . import config

log = logging.getLogger("controller.workers")

_client: httpx.AsyncClient | None = None


async def start() -> None:
    global _client
    _client = httpx.AsyncClient(
        # Workers reject /internal requests without the shared secret.
        headers={"X-Internal-Token": config.INTERNAL_TOKEN} if config.INTERNAL_TOKEN else None,
        timeout=httpx.Timeout(10.0, connect=2.0),
        limits=httpx.Limits(max_connections=64, max_keepalive_connections=16),
    )


async def stop() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


FetchOutcome = Literal["ok", "corrupt", "missing", "unreachable"]


@dataclass
class ChunkFetch:
    outcome: FetchOutcome
    data: bytes = b""
    detail: str = ""


async def put_chunk(worker_url: str, chunk_id: str, data: bytes, checksum: str) -> bool:
    """Store a chunk on a worker. Returns True only if the worker confirmed it (201)."""
    try:
        r = await _client.put(
            f"{worker_url}/internal/chunks/{chunk_id}",
            content=data,
            headers={"X-Chunk-Checksum": checksum, "Content-Type": "application/octet-stream"},
        )
    except httpx.HTTPError as e:
        log.warning("PUT %s to %s failed: %r", chunk_id, worker_url, e)
        return False
    if r.status_code != 201:
        log.warning("PUT %s to %s rejected: %s %s", chunk_id, worker_url, r.status_code, r.text[:200])
        return False
    return True


async def get_chunk(worker_url: str, chunk_id: str, expected_checksum: str) -> ChunkFetch:
    """Fetch a chunk and check it against the controller's checksum (the authority for integrity).

    corrupt     - the worker said 409, or the bytes do not match expected_checksum
    missing     - the worker does not have the chunk (404)
    unreachable - connection error, timeout or any other answer; treated as transient
    """
    try:
        r = await _client.get(f"{worker_url}/internal/chunks/{chunk_id}")
    except httpx.HTTPError as e:
        return ChunkFetch("unreachable", detail=repr(e))
    if r.status_code == 409:
        return ChunkFetch("corrupt", detail="worker reported checksum failure")
    if r.status_code == 404:
        return ChunkFetch("missing", detail="worker does not have the chunk")
    if r.status_code != 200:
        return ChunkFetch("unreachable", detail=f"HTTP {r.status_code}")
    actual = hashlib.sha256(r.content).hexdigest()
    if actual != expected_checksum:
        return ChunkFetch("corrupt", detail=f"bytes hash to {actual[:12]}…, expected {expected_checksum[:12]}…")
    return ChunkFetch("ok", data=r.content)


async def delete_chunk(worker_url: str, chunk_id: str) -> bool:
    """Delete a chunk from a worker. True if it is gone (deleted now, or already absent)."""
    try:
        r = await _client.delete(f"{worker_url}/internal/chunks/{chunk_id}")
    except httpx.HTTPError as e:
        log.warning("DELETE %s on %s failed: %r", chunk_id, worker_url, e)
        return False
    return r.status_code in (204, 404)


async def list_chunks(worker_url: str, worker_id: str, verify: bool = False) -> list[dict] | None:
    """The worker's own list of stored chunks, or None if it cannot be reached."""
    try:
        r = await _client.get(
            f"{worker_url}/internal/workers/{worker_id}/chunks",
            params={"verify": "true" if verify else "false"},
            timeout=httpx.Timeout(120.0, connect=2.0),  # verify re-hashes every chunk
        )
    except httpx.HTTPError as e:
        log.warning("listing chunks on %s failed: %r", worker_id, e)
        return None
    if r.status_code != 200:
        log.warning("listing chunks on %s rejected: %s", worker_id, r.status_code)
        return None
    return r.json()["chunks"]
