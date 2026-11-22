"""Background maintenance loop (docs/DESIGN.md, Maintenance loop and Reconciliation).

One asyncio task runs a pass every MAINTENANCE_TICK seconds, or sooner when
wake() is called. There is no job queue: the database is the queue, and each
pass recomputes what needs doing. Every pass, reconciliation and admin scrub
holds the same lock, so they never interleave.

Pass steps, in order:
  1. Liveness        - mark workers without a recent heartbeat dead
  2. Reconcile       - check workers that just registered against the database
  3. Corrupt copies  - delete corrupt copies (when a good copy exists elsewhere)
  4. Re-replication  - copy under-replicated chunks to another alive worker
  5. Trim            - remove copies beyond the replication factor
  6. Scrub           - every SCRUB_INTERVAL, reconcile every alive worker
  7. Cleanup         - finish uploads/deletes left over from a crash
"""
import asyncio
import contextlib
import logging
import time
from dataclasses import dataclass, field

from . import config, db, ops, workers
from .chunking import object_id_of
from .placement import choose_workers

log = logging.getLogger("controller.maintenance")

_wake = asyncio.Event()
_lock = asyncio.Lock()
_task: asyncio.Task | None = None
_started_at = 0.0
_last_scrub = 0.0
_pending_reconcile: set[str] = set()
# When each worker was marked dead by this process. Chunks that lost a copy to a worker
# dead for less than REPAIR_DELAY wait before re-replication. Not persisted: after a
# controller restart, dead workers count as long dead and repair starts at once.
_dead_since: dict[str, float] = {}
# Remember what was last reported, so a lasting problem is logged once, not every pass.
_last_reported: dict[str, int] = {}

COPY_CONCURRENCY = 8


def wake() -> None:
    """Ask the maintenance loop to run a pass now instead of waiting for the next tick."""
    _wake.set()


def request_reconcile(worker_id: str) -> None:
    """Schedule reconciliation of a worker in the next pass (used by registration)."""
    _pending_reconcile.add(worker_id)
    _dead_since.pop(worker_id, None)
    wake()


def repair_wait_remaining() -> float:
    """Seconds until the most recently dead worker's chunks become eligible for re-replication."""
    now = time.time()
    return max((t + config.REPAIR_DELAY - now for t in _dead_since.values()), default=0.0)


async def start() -> None:
    global _task, _started_at, _last_scrub
    _started_at = time.time()
    _last_scrub = _started_at
    # After a controller restart workers keep heartbeating without registering
    # again, so check the ones we believe are alive once.
    for w in db.alive_workers():
        _pending_reconcile.add(w["id"])
    _task = asyncio.create_task(_loop(), name="maintenance")


async def stop() -> None:
    if _task is not None:
        _task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await _task


async def _loop() -> None:
    while True:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(_wake.wait(), timeout=config.MAINTENANCE_TICK)
        _wake.clear()
        try:
            async with _lock:
                await _run_pass()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("maintenance pass failed")


def _report_once(key: str, value: int, type_: str, message: str) -> None:
    """Log an event when a condition first appears or its size changes, not on every pass."""
    if _last_reported.get(key) != value:
        _last_reported[key] = value
        if value:
            db.add_event(type_, message)


def _short(chunk_id: str) -> str:
    """'1b4e28ba-...-00003' -> '1b4e28ba#3' for compact event messages."""
    return f"{chunk_id[:8]}#{int(chunk_id.rsplit('-', 1)[1])}"


# ---------------------------------------------------------------- the pass

async def _run_pass() -> None:
    _check_liveness()
    for worker_id in sorted(_pending_reconcile):
        _pending_reconcile.discard(worker_id)
        await reconcile_worker(worker_id, reason="registered")
    await _repair()
    global _last_scrub
    if time.time() - _last_scrub >= config.SCRUB_INTERVAL:
        _last_scrub = time.time()
        await _scrub_all(reason="periodic scrub")
    await _cleanup()


async def _repair() -> dict:
    removed = await _remove_corrupt_copies()
    copied = await _re_replicate()
    trimmed = await _trim()
    return {"corrupt_copies_removed": removed, "copies_created": copied, "extra_copies_removed": trimmed}


async def _scrub_all(reason: str) -> list[dict]:
    results = []
    for w in db.alive_workers():
        r = await reconcile_worker(w["id"], reason=reason)
        if r is not None:
            results.append(r)
    return results


async def scrub_now() -> dict:
    """Admin scrub: verify every alive worker's chunks, then run one repair pass. Returns a summary."""
    async with _lock:
        started = time.time()
        reports = await _scrub_all(reason="manual scrub")
        repair = await _repair()
        db.add_event(
            "scrub_completed",
            f"manual scrub of {len(reports)} workers: "
            f"{sum(r['corrupt'] for r in reports)} corrupt, {sum(r['orphans_removed'] for r in reports)} orphans removed, "
            f"{repair['copies_created']} copies created",
        )
        return {"workers": reports, "repair": repair, "seconds": round(time.time() - started, 3)}


# ---------------------------------------------------------------- step 1: liveness

def _check_liveness() -> None:
    now = time.time()
    if now - _started_at < config.WORKER_TIMEOUT:
        return  # grace period after a controller restart: let workers heartbeat first
    cutoff = now - config.WORKER_TIMEOUT
    for w in db.alive_workers():
        if w["last_heartbeat"] < cutoff and db.mark_worker_dead(w["id"], cutoff):
            _dead_since[w["id"]] = now
            affected = db.available_copies_on(w["id"])
            wait = f"; re-replication starts in {config.REPAIR_DELAY:.0f}s unless it returns" if config.REPAIR_DELAY > 0 else ""
            db.add_event(
                "worker_dead",
                f"{w['id']} missed heartbeats for {now - w['last_heartbeat']:.0f}s and is marked dead; "
                f"{affected} chunk copies on it are unavailable, replication factor NOT maintained{wait}",
            )
            log.warning("worker %s marked dead (%d copies affected)", w["id"], affected)


# ---------------------------------------------------------------- reconciliation

async def reconcile_worker(worker_id: str, reason: str) -> dict | None:
    """Compare what a worker really stores with the database (docs/DESIGN.md, Reconciliation table).

    The worker re-hashes every chunk; the controller's checksum decides whether a copy is good.
    Returns a summary, or None if the worker is not alive or cannot be reached.
    """
    w = db.get_worker(worker_id)
    if w is None or w["status"] != "alive":
        return None
    listing = await workers.list_chunks(w["url"], worker_id, verify=True)
    if listing is None:
        return None

    report = {"worker_id": worker_id, "chunks_on_worker": len(listing), "verified": 0, "restored": 0,
              "corrupt": 0, "orphans_removed": 0, "missing": 0, "skipped": 0}
    on_worker = {e["chunk_id"]: e for e in listing}
    known = db.replicas_on_worker(worker_id)  # complete objects only

    for cid, entry in on_worker.items():
        obj = db.get_object(object_id_of(cid))
        chunk = db.get_chunk(cid) if obj is not None else None
        if obj is not None and obj["status"] != "complete":
            report["skipped"] += 1  # an upload or delete is in progress
            continue
        if chunk is None:
            if await workers.delete_chunk(w["url"], cid):
                report["orphans_removed"] += 1
            continue
        intact = entry.get("actual_checksum") == chunk["checksum"] and entry.get("stored_checksum") == chunk["checksum"]
        if intact:
            if known.get(cid) == "ok":
                report["verified"] += 1
            elif cid in known:
                report["verified"] += 1  # marked corrupt earlier but intact now (e.g. a transient read error)
                db.upsert_replica(cid, worker_id, "ok")
            elif db.upsert_replica(cid, worker_id, "ok"):
                report["restored"] += 1  # a copy the database had forgotten; trim removes it if it is extra
        else:
            if known.get(cid) != "corrupt":
                db.upsert_replica(cid, worker_id, "corrupt")
                db.add_event(
                    "corruption_detected",
                    f"chunk {cid} on {worker_id} failed verification during {reason}; marked for repair",
                )
            report["corrupt"] += 1

    for cid in known.keys() - on_worker.keys():
        db.delete_replica(cid, worker_id)
        report["missing"] += 1
        db.add_event("replica_missing", f"chunk {cid} is no longer on {worker_id}; replica record removed")

    notable = report["restored"] or report["corrupt"] or report["orphans_removed"] or report["missing"]
    if reason == "registered" or notable:
        db.add_event(
            "worker_reconciled",
            f"{worker_id} ({reason}): {len(listing)} chunks checked, {report['verified']} verified, "
            f"{report['restored']} re-added, {report['corrupt']} corrupt, {report['missing']} missing, "
            f"{report['orphans_removed']} orphans removed",
        )
    log.info("reconciled %s (%s): %s", worker_id, reason, report)
    return report


# ---------------------------------------------------------------- step 3: corrupt copies

async def _remove_corrupt_copies() -> int:
    """Delete corrupt copies so re-replication can replace them.

    Only when the chunk still has a good available copy: otherwise the corrupt
    copy is the last trace of the data and is kept for inspection.
    """
    removed = 0
    stuck: set[str] = set()
    for r in db.corrupt_replicas():
        if r["avail"] == 0:
            stuck.add(r["chunk_id"])
            continue
        if await workers.delete_chunk(r["worker_url"], r["chunk_id"]):
            db.delete_replica(r["chunk_id"], r["worker_id"])
            db.add_event("corrupt_copy_removed", f"deleted corrupt copy of chunk {r['chunk_id']} on {r['worker_id']}")
            removed += 1
    _report_once("corrupt_no_good_copy", len(stuck), "data_lost",
                 f"{len(stuck)} chunk(s) have only corrupt copies left and cannot be repaired: "
                 + ", ".join(_short(c) for c in sorted(stuck)[:12]))
    return removed


# ---------------------------------------------------------------- step 4: re-replication

async def _re_replicate() -> int:
    rf = config.REPLICATION_FACTOR
    needy = db.chunks_with_availability("<", rf)
    if not needy:
        for key in ("waiting", "unavailable", "no_target"):
            _report_once(key, 0, "", "")
        return 0

    alive = {w["id"]: w["url"] for w in db.alive_workers()}
    counts = db.replica_counts()
    now = time.time()
    recently_dead = {w for w, t in _dead_since.items() if now - t < config.REPAIR_DELAY}
    plans: list[tuple[dict, list[str]]] = []
    unavailable = 0
    no_target = 0
    waiting = 0
    for row in needy:
        if row["avail"] == 0:
            unavailable += 1
            continue
        chunk = db.get_chunk(row["id"])
        if chunk is None or chunk["object_status"] != "complete":
            continue
        holders = {r["worker_id"] for r in chunk["replicas"]}  # any state, any worker status
        if holders & recently_dead:
            waiting += 1  # give the worker REPAIR_DELAY to come back first
            continue
        targets = choose_workers(alive, counts, chunk["idx"], rf - row["avail"], exclude=holders)
        if not targets:
            no_target += 1
            continue
        for t in targets:
            counts[t] = counts.get(t, 0) + 1
        plans.append((chunk, targets))

    _report_once("waiting", waiting, "repair_scheduled",
                 f"{waiting} chunk(s) are under-replicated; re-replication starts in "
                 f"{repair_wait_remaining():.0f}s unless the dead worker returns")
    _report_once("unavailable", unavailable, "replication_lost",
                 f"{unavailable} chunk(s) have no available copy (their workers are down or every copy "
                 f"is corrupt); objects containing them cannot be downloaded")
    _report_once("no_target", no_target, "replication_degraded",
                 f"{no_target} chunk(s) are under-replicated and no other alive worker can take a copy "
                 f"({len(alive)} alive); replication factor {rf} is NOT maintained")

    sem = asyncio.Semaphore(COPY_CONCURRENCY)

    async def copy(chunk: dict, targets: list[str]) -> list[str]:
        async with sem:
            data, source, _ = await ops.fetch_valid(chunk)
            if data is None:
                return []
            done = []
            for t in targets:
                if not await workers.put_chunk(alive[t], chunk["id"], data, chunk["checksum"]):
                    continue
                if db.upsert_replica(chunk["id"], t, "ok"):
                    done.append(f"{_short(chunk['id'])} {source}->{t}")
                else:  # the object was deleted while we copied
                    await workers.delete_chunk(alive[t], chunk["id"])
            return done

    results = await asyncio.gather(*(copy(c, t) for c, t in plans))
    copies = [d for r in results for d in r]
    if copies:
        shown = ", ".join(copies[:12]) + (f", ... (+{len(copies) - 12})" if len(copies) > 12 else "")
        db.add_event("re_replicated", f"created {len(copies)} chunk copies to restore replication: {shown}")
        log.info("re-replicated %d copies", len(copies))
    return len(copies)


# ---------------------------------------------------------------- step 5: trim

async def _trim() -> int:
    rf = config.REPLICATION_FACTOR
    extra_rows = db.chunks_with_availability(">", rf)
    if not extra_rows:
        return 0
    counts = db.replica_counts()
    removed = []
    for row in extra_rows:
        chunk = db.get_chunk(row["id"])
        if chunk is None or chunk["object_status"] != "complete":
            continue
        avail = ops.available(chunk["replicas"])
        # Remove from the fullest workers first; ties go to the highest worker id.
        victims = sorted(avail, key=lambda r: (counts.get(r["worker_id"], 0), r["worker_id"]), reverse=True)
        for r in victims[: len(avail) - rf]:
            if await workers.delete_chunk(r["worker_url"], chunk["id"]):
                db.delete_replica(chunk["id"], r["worker_id"])
                counts[r["worker_id"]] = counts.get(r["worker_id"], 1) - 1
                removed.append(f"{_short(chunk['id'])}@{r['worker_id']}")
    if removed:
        shown = ", ".join(removed[:12]) + (f", ... (+{len(removed) - 12})" if len(removed) > 12 else "")
        db.add_event("trimmed", f"removed {len(removed)} extra chunk copies (more than {rf}): {shown}")
        log.info("trimmed %d extra copies", len(removed))
    return len(removed)


# ---------------------------------------------------------------- step 7: cleanup

async def _cleanup() -> None:
    for obj in db.objects_with_status("deleting"):
        if obj["id"] not in ops.deletes_in_progress:
            deleted, left = await ops.purge_object(obj["id"])
            db.add_event("cleanup", f"finished interrupted delete of {obj['name']} ({obj['id']}): {deleted} copies removed")
    for obj in db.objects_with_status("pending"):
        if obj["id"] not in ops.uploads_in_progress:
            deleted, left = await ops.purge_object(obj["id"])
            db.add_event("cleanup", f"removed unfinished upload of {obj['name']} ({obj['id']}): {deleted} copies removed")
