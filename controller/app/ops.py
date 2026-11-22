"""Operations shared by the public API and the maintenance loop.

Kept separate so api_public and maintenance can both use them without
importing each other.
"""
import asyncio
import logging

from . import db, workers
from .placement import read_order

log = logging.getLogger("controller.ops")

# Objects this process is uploading or deleting right now. Maintenance leaves
# them alone; any 'pending' or 'deleting' object NOT in these sets is left over
# from a crash or restart and is cleaned up (docs/DESIGN.md, Maintenance loop, step 7).
uploads_in_progress: set[str] = set()
deletes_in_progress: set[str] = set()


def available(replicas: list[dict]) -> list[dict]:
    """Copies that count: state 'ok' on an alive worker (docs/DESIGN.md, 'available copy')."""
    return [r for r in replicas if r["state"] == "ok" and r["worker_status"] == "alive"]


def read_candidates(chunk: dict) -> list[dict]:
    """Available copies of a chunk in the order they are read."""
    avail = {r["worker_id"]: r for r in available(chunk["replicas"])}
    return [avail[w] for w in read_order(avail, chunk["idx"])]


def note_bad_copy(chunk_id: str, worker_id: str, outcome: str, detail: str) -> None:
    """Record a corrupt or missing copy found while reading. The caller wakes maintenance if needed."""
    if outcome == "corrupt":
        db.mark_replica_corrupt(chunk_id, worker_id)
        db.add_event("corruption_detected", f"chunk {chunk_id} on {worker_id} is corrupt ({detail}); marked for repair")
    else:
        db.delete_replica(chunk_id, worker_id)
        db.add_event("replica_missing", f"chunk {chunk_id} is missing on {worker_id}; replica record removed")
    log.warning("chunk %s on %s: %s (%s)", chunk_id, worker_id, outcome, detail)


async def fetch_valid(chunk: dict) -> tuple[bytes | None, str | None, bool]:
    """Read a chunk from the first available copy that is intact.

    Bad copies found on the way are recorded. Returns (data, source worker, found_bad_copy);
    data and source are None if no copy could be read.
    """
    found_bad = False
    for replica in read_candidates(chunk):
        result = await workers.get_chunk(replica["worker_url"], chunk["id"], chunk["checksum"])
        if result.outcome == "ok":
            return result.data, replica["worker_id"], found_bad
        if result.outcome in ("corrupt", "missing"):
            note_bad_copy(chunk["id"], replica["worker_id"], result.outcome, result.detail)
            found_bad = True
        else:
            log.warning("chunk %s: %s unreachable (%s); trying next copy", chunk["id"], replica["worker_id"], result.detail)
    return None, None, found_bad


async def purge_object(object_id: str) -> tuple[int, int]:
    """Delete an object's chunks on alive workers, then its rows. Returns (copies deleted, copies left behind).

    Copies on dead or unreachable workers are left behind as orphans; reconciliation
    deletes them when those workers report in.
    """
    deletes_in_progress.add(object_id)
    try:
        jobs = []
        left_behind = 0
        for chunk in db.get_chunks_with_replicas(object_id):
            for r in chunk["replicas"]:
                if r["worker_status"] == "alive":
                    jobs.append(workers.delete_chunk(r["worker_url"], chunk["id"]))
                else:
                    left_behind += 1
        results = await asyncio.gather(*jobs)
        deleted = sum(results)
        left_behind += len(results) - deleted
        db.delete_object_row(object_id)
        return deleted, left_behind
    finally:
        deletes_in_progress.discard(object_id)
