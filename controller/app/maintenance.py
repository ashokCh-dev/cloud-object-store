"""Background work that keeps the cluster healthy.

Four independent tasks, so slow work never delays noticing a failure:
  liveness - every MAINTENANCE_TICK: mark workers without a recent heartbeat dead
  repair   - every tick, or at once after wake(): check workers that just registered, remove
             corrupt copies, re-replicate, trim extra copies, clean up after crashes
  scrub    - every SCRUB_INTERVAL: re-hash every chunk on every alive worker
  tiering  - every TIER_INTERVAL: erasure-code cold objects, replicate hot ones again

There is no job queue: each pass works out from the database what needs doing. Repair and
reconciliation change copies under the same lock, so they never act on a chunk at the same time.
"""
import asyncio
import contextlib
import logging
import time

from . import config, db, metrics, storage, workers
from .chunking import object_id_of
from .placement import Node, choose_victims, choose_workers

log = logging.getLogger("controller.maintenance")

_wake = asyncio.Event()
_lock = asyncio.Lock()        # repair pass, or applying one page of reconciliation
_scrub_lock = asyncio.Lock()  # one full scrub at a time
_tasks: list[asyncio.Task] = []
_started_at = 0.0
# Workers whose chunks have not been checked since they registered. Their copies serve reads
# (every read is verified) but are not trusted when deciding to destroy other copies.
_unverified: set[str] = set()
# When each worker was marked dead by this process. Not persisted: after a controller restart,
# dead workers count as long dead and repair starts at once.
_dead_since: dict[str, float] = {}
_degraded_since: float | None = None
_last_reported: dict[str, int] = {}

COPY_CONCURRENCY = 8


def wake() -> None:
    """Ask for a repair pass now instead of at the next tick."""
    _wake.set()


def request_reconcile(worker_id: str) -> None:
    _unverified.add(worker_id)
    _dead_since.pop(worker_id, None)
    wake()


def repair_wait_remaining() -> float:
    """Seconds until the most recently dead worker's chunks may be copied elsewhere."""
    now = time.time()
    return max([0.0, *(t + config.REPAIR_DELAY - now for t in _dead_since.values())])


async def start() -> None:
    global _started_at
    _started_at = time.time()
    _unverified.update(w["id"] for w in db.alive_workers())  # they will not register again by themselves
    await storage.refresh_counts()
    _tasks[:] = [asyncio.create_task(_every(fn, wait), name=fn.__name__) for fn, wait in (
        (check_liveness, lambda: asyncio.sleep(config.MAINTENANCE_TICK)),
        (_repair_pass, _tick_or_wake),
        (_periodic_scrub, lambda: asyncio.sleep(config.SCRUB_INTERVAL)),
        (_tier_pass, lambda: asyncio.sleep(config.TIER_INTERVAL)),
    )]


async def stop() -> None:
    for t in _tasks:
        t.cancel()
    await asyncio.gather(*_tasks, return_exceptions=True)
    _tasks.clear()


async def _every(fn, wait) -> None:
    while True:
        await wait()
        try:
            await fn()
        except Exception:
            log.exception("%s failed", fn.__name__)


async def _tick_or_wake() -> None:
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(_wake.wait(), timeout=config.MAINTENANCE_TICK)
    _wake.clear()


def _report_once(key: str, value: int, type_: str, message: str) -> None:
    """Log an event when a condition appears or its size changes, not on every pass."""
    if _last_reported.get(key, 0) != value:
        _last_reported[key] = value
        if value:
            db.add_event(type_, message)


def _short(cid: str) -> str:
    return f"{cid[:8]}#{int(cid.rsplit('-', 1)[1])}"


def _some(items: list[str]) -> str:
    return ", ".join(items[:12]) + (f", ... (+{len(items) - 12})" if len(items) > 12 else "")


# ---------------------------------------------------------------- liveness

async def check_liveness() -> None:
    global _degraded_since
    now = time.time()
    if now - _started_at < config.WORKER_TIMEOUT:
        return  # after a controller restart, give workers time to send a heartbeat
    cutoff = now - config.WORKER_TIMEOUT
    for w in db.alive_workers():
        if w["last_heartbeat"] < cutoff and db.mark_worker_dead(w["id"], cutoff):
            _dead_since[w["id"]] = now
            affected = db.available_copies_on(w["id"])
            if affected and _degraded_since is None:
                _degraded_since = w["last_heartbeat"]
            wait = f"; re-replication starts in {config.REPAIR_DELAY:.0f}s unless it returns" if config.REPAIR_DELAY else ""
            db.add_event("worker_dead", f"{w['id']} missed heartbeats for {now - w['last_heartbeat']:.0f}s and is marked dead; "
                                        f"{affected} chunk copies on it are unavailable{wait}")
            wake()


# ---------------------------------------------------------------- reconciliation and scrub

REPORT_KEYS = ("chunks_on_worker", "verified", "restored", "corrupt", "orphans_removed", "quarantined", "missing", "skipped")


async def reconcile_worker(worker_id: str, reason: str) -> dict | None:
    """Compare what a worker really stores with the database, one page at a time.

    The worker re-hashes every chunk; the controller's checksum decides whether a copy is good.
    Returns a summary, or None if the worker is not alive or stopped answering.
    """
    report = {"worker_id": worker_id} | dict.fromkeys(REPORT_KEYS, 0)
    after, last = "", False
    while not last:
        w = db.get_worker(worker_id)
        if w is None or w["status"] != "alive":
            return None
        # The worker's answer is a snapshot. Copies recorded after this moment are not judged by it.
        asked_at = time.time()
        page = await workers.list_chunks(w["url"], worker_id, after, config.SCRUB_PAGE, verify=True)
        if page is None:
            return None
        entries, last = page
        upto = None if last else entries[-1]["chunk_id"]
        async with _lock:  # not held while the worker hashes, so scrubs run in parallel and never block repair
            await _reconcile_page(w, entries, db.replicas_in_range(worker_id, after, upto, asked_at), asked_at, reason, report)
        after = upto or after
    metrics.SCRUBBED.inc(report["chunks_on_worker"])
    if reason == "registered" or any(report[k] for k in ("restored", "corrupt", "orphans_removed", "quarantined", "missing")):
        db.add_event("worker_reconciled", f"{worker_id} ({reason}): {report['chunks_on_worker']} chunks checked, "
                     + ", ".join(f"{report[k]} {k.replace('_', ' ')}" for k in REPORT_KEYS[1:-1]))
    return report


async def _reconcile_page(w, entries: list[dict], known: dict[str, str], asked_at: float,
                          reason: str, report: dict) -> None:
    ids = [e["chunk_id"] for e in entries]
    chunks = db.get_chunks(ids)
    states = db.object_states(list({object_id_of(c) for c in ids}))
    report["chunks_on_worker"] += len(entries)
    for e in entries:
        cid, chunk = e["chunk_id"], chunks.get(e["chunk_id"])
        if chunk is None:
            state = states.get(object_id_of(cid))
            if state in ("pending", "uploading", "deleting"):
                report["skipped"] += 1  # being written or deleted right now
            elif state is None:
                # Nobody knows this object. That is also what a restored, older database looks
                # like, so the chunk is set aside instead of destroyed.
                report["quarantined"] += await workers.quarantine_chunk(w["url"], cid)
            else:
                report["orphans_removed"] += await workers.delete_chunk(w["url"], cid)
            continue
        if chunk["object_status"] not in ("complete", "uploading"):
            report["skipped"] += 1
            continue
        replica = next((r for r in chunk["replicas"] if r["worker_id"] == w["id"]), None)
        if replica is not None and replica["added_at"] >= asked_at:
            report["skipped"] += 1
            continue
        recorded = replica["state"] if replica else None
        if e.get("actual_checksum") == e.get("stored_checksum") == chunk["checksum"]:
            if recorded is None:  # a copy we had forgotten, or one trimmed since the snapshot: ask again
                if (await workers.get_chunk(w["url"], cid, chunk["checksum"])).outcome == "ok":
                    report["restored"] += db.upsert_replica(cid, w["id"], "ok")  # trimmed later if it is one too many
            else:
                report["verified"] += 1
                if recorded == "corrupt":  # it was a transient read error
                    db.upsert_replica(cid, w["id"], "ok")
        else:
            report["corrupt"] += 1
            if recorded != "corrupt" and db.upsert_replica(cid, w["id"], "corrupt"):
                db.add_event("corruption_detected", f"chunk {cid} on {w['id']} failed verification during {reason}; marked for repair")
    for cid in known.keys() - set(ids):
        if await workers.restore_chunk(w["url"], cid):  # verified by the next scrub, and by every read
            report["restored"] += 1
            continue
        db.delete_replica(cid, w["id"])
        report["missing"] += 1
        db.add_event("replica_missing", f"chunk {cid} is no longer on {w['id']}; replica record removed")


async def _scrub_all(reason: str) -> list[dict]:
    async with _scrub_lock:
        results = await asyncio.gather(*(reconcile_worker(w["id"], reason) for w in db.alive_workers()))
    return [r for r in results if r is not None]


async def _periodic_scrub() -> None:
    if any(r["corrupt"] or r["missing"] or r["restored"] for r in await _scrub_all("periodic scrub")):
        wake()


async def scrub_now() -> dict:
    """Admin scrub: verify every alive worker's chunks, then run one repair pass."""
    started = time.time()
    reports = await _scrub_all("manual scrub")
    async with _lock:
        repair = await _repair()
    db.add_event("scrub_completed", f"manual scrub of {len(reports)} workers: {sum(r['corrupt'] for r in reports)} corrupt, "
                 f"{sum(r['orphans_removed'] for r in reports)} orphans removed, {repair['copies_created']} copies created")
    return {"workers": reports, "repair": repair, "seconds": round(time.time() - started, 3)}


# ---------------------------------------------------------------- repair

async def _repair_pass() -> None:
    async def verify(worker_id: str) -> None:
        w = db.get_worker(worker_id)
        if w is None or w["status"] != "alive" or await reconcile_worker(worker_id, "registered") is not None:
            _unverified.discard(worker_id)

    checks = [asyncio.create_task(verify(w)) for w in sorted(_unverified)]
    try:
        while True:  # keep repairing while returning workers are being checked
            async with _lock:
                await storage.refresh_counts()
                await _repair()
            if not checks:
                break
            _, pending = await asyncio.wait(checks, timeout=config.MAINTENANCE_TICK)
            checks = list(pending)
    finally:
        for c in checks:
            c.cancel()
    await _cleanup()
    db.expire()


async def _repair() -> dict:
    removed = await _remove_corrupt_copies()
    rows = await db.scan(db.OFF_TARGET_SQL, (config.REPLICATION_FACTOR,))
    under = [r for r in rows if r["avail"] < (config.REPLICATION_FACTOR if r["stripe"] is None else 1)]
    over = [r["id"] for r in rows if r not in under]
    return {"corrupt_copies_removed": removed, "copies_created": await _re_replicate(under),
            "extra_copies_removed": await _trim(over)}


async def _remove_corrupt_copies() -> int:
    """Delete corrupt copies so they can be replaced, but only when a good copy exists: otherwise
    the corrupt one is the last trace of the data and is kept."""
    if _unverified:
        return 0
    removed, stuck = 0, set()
    for r in await db.scan(db.CORRUPT_SQL):
        if r["avail"] == 0:
            # A chunk of a stripe is computed again from the others, which replaces the corrupt copy.
            if r["stripe"] is None or _good_blocks(db.stripe_chunks(r["object_id"], r["stripe"])) < r["k"]:
                stuck.add(r["chunk_id"])
            continue
        # Recorded as good is not enough to destroy something: read a good copy first.
        chunk = db.get_chunks([r["chunk_id"]]).get(r["chunk_id"])
        if chunk is None or (await storage.fetch_valid(chunk))[0] is None:
            continue
        if await workers.delete_chunk(r["worker_url"], r["chunk_id"]):
            db.delete_replica(r["chunk_id"], r["worker_id"])
            db.add_event("corrupt_copy_removed", f"deleted corrupt copy of chunk {r['chunk_id']} on {r['worker_id']}")
            removed += 1
    _report_once("corrupt_no_good_copy", len(stuck), "data_lost",
                 f"{len(stuck)} chunk(s) have only corrupt copies left on alive workers: {_some([_short(c) for c in sorted(stuck)])}")
    return removed


def _good_blocks(stripe: list[dict]) -> int:
    return sum(bool(storage.available(c["replicas"])) for c in stripe)


async def _re_replicate(rows: list) -> int:
    """Copy under-replicated chunks and compute the missing chunks of stripes. Returns how many were stored."""
    global _degraded_since
    rf = config.REPLICATION_FACTOR
    needy = [r["id"] for r in rows if r["avail"] > 0]
    broken = sorted({(r["object_id"], r["stripe"]) for r in rows if r["stripe"] is not None})
    unavailable = sum(r["avail"] == 0 and r["stripe"] is None for r in rows)
    now = time.time()
    recently_dead = {w for w, t in _dead_since.items() if now - t < config.REPAIR_DELAY}
    nodes = storage.nodes()
    plans: list[tuple[dict, list[str]]] = []
    waiting = no_target = seen = 0
    for i in range(0, len(needy), config.REPAIR_BATCH):
        if len(plans) >= config.REPAIR_BATCH:
            break
        for chunk in db.get_chunks(needy[i:i + config.REPAIR_BATCH]).values():
            seen += 1
            good = storage.available(chunk["replicas"])
            if not good or len(good) >= rf or chunk["object_status"] not in ("complete", "uploading"):
                continue  # changed since the scan
            holders = {r["worker_id"] for r in chunk["replicas"]}
            if holders & recently_dead:
                waiting += 1
                continue
            targets = choose_workers(nodes.values(), storage.counts, chunk["seq"], rf - len(good), exclude=holders,
                                     used_racks=[r["rack"] for r in good], min_free=config.MIN_FREE_BYTES)
            if not targets:
                no_target += 1
                continue
            for t in targets:
                storage.counts[t] = storage.counts.get(t, 0) + 1
            plans.append((chunk, targets))

    rebuilds: list[tuple[str, int, dict[str, tuple[str, str]]]] = []  # object, stripe, {chunk: (checksum, target)}
    for object_id, stripe in broken:
        if len(plans) + len(rebuilds) >= config.REPAIR_BATCH:
            break
        blocks = db.stripe_chunks(object_id, stripe)
        lost = [c for c in blocks if not storage.available(c["replicas"])]
        if not lost or blocks[0]["object_status"] not in ("complete", "uploading"):
            continue
        if len(blocks) - len(lost) < blocks[0]["k"]:
            unavailable += sum(not db.is_parity(c) for c in lost)
            continue
        if any(r["worker_id"] in recently_dead for c in lost for r in c["replicas"]):
            waiting += len(lost)
            continue
        good = [r for c in blocks for r in storage.available(c["replicas"])]
        jobs = {}
        for c in lost:  # a corrupt copy is overwritten in place
            bad = next((r["worker_id"] for r in c["replicas"] if r["state"] == "corrupt" and r["worker_id"] in nodes), None)
            if bad:
                jobs[c["id"]] = (c["checksum"], bad)
        rest = [c for c in lost if c["id"] not in jobs]
        targets = choose_workers(nodes.values(), storage.counts, blocks[0]["seq"], len(rest),
                                 exclude={r["worker_id"] for r in good} | {t for _, t in jobs.values()},
                                 used_racks=[r["rack"] for r in good], min_free=config.MIN_FREE_BYTES)
        no_target += len(rest) - len(targets)
        for c, t in zip(rest, targets):
            storage.counts[t] = storage.counts.get(t, 0) + 1
            jobs[c["id"]] = (c["checksum"], t)
        if jobs:
            rebuilds.append((object_id, stripe, jobs))

    if not waiting or "waiting" not in _last_reported or not _last_reported["waiting"]:
        _report_once("waiting", waiting, "repair_scheduled", f"{waiting} chunk(s) lost a copy; repair starts in "
                     f"{repair_wait_remaining():.0f}s unless the dead worker returns")
    _report_once("unavailable", unavailable, "replication_lost",
                 f"{unavailable} chunk(s) cannot be read (their workers are down or the copies are corrupt); "
                 f"objects containing them cannot be downloaded")
    _report_once("no_target", no_target, "replication_degraded",
                 f"{no_target} chunk(s) are missing a copy and no other alive worker can take one "
                 f"({len(nodes)} alive); redundancy is reduced until a worker returns")

    sem = asyncio.Semaphore(COPY_CONCURRENCY)

    async def copy(chunk: dict, targets: list[str]) -> list[str]:
        async with sem:
            data, source = await storage.fetch_valid(chunk)
            done = []
            for t in targets if data is not None else ():
                if await workers.put_chunk(nodes[t].url, chunk["id"], data, chunk["checksum"]):
                    if db.upsert_replica(chunk["id"], t, "ok"):
                        done.append(f"{_short(chunk['id'])} {source}->{t}")
                    else:  # deleted while we copied
                        await workers.delete_chunk(nodes[t].url, chunk["id"])
            return done

    async def rebuild(object_id: str, stripe: int, jobs: dict[str, tuple[str, str]]) -> list[str]:
        async with sem:
            blobs, _ = await storage.rebuild(object_id, stripe, set(jobs))
            done = []
            for cid, blob in blobs.items():
                checksum, t = jobs[cid]
                if await workers.put_chunk(nodes[t].url, cid, blob, checksum):
                    if db.upsert_replica(cid, t, "ok"):
                        done.append(f"{_short(cid)}->{t}")
                    else:
                        await workers.delete_chunk(nodes[t].url, cid)
            return done

    copies = [d for r in await asyncio.gather(*(copy(c, t) for c, t in plans)) for d in r]
    computed = [d for r in await asyncio.gather(*(rebuild(*job) for job in rebuilds)) for d in r]
    if copies:
        db.add_event("re_replicated", f"created {len(copies)} chunk copies to restore replication: {_some(copies)}")
    if computed:
        db.add_event("re_replicated", f"computed {len(computed)} lost chunks from the rest of their stripes: {_some(computed)}")
    copies += computed
    if copies:
        wake()  # look again at once: there may be more, or this may have been the last
    if not rows and _degraded_since is not None:
        metrics.RECOVERY.observe(time.time() - _degraded_since)
        _degraded_since = None
    return len(copies)


async def _trim(ids: list[str]) -> int:
    rf = config.REPLICATION_FACTOR
    removed = []
    for i in range(0, len(ids), config.REPAIR_BATCH):
        for chunk in db.get_chunks(ids[i:i + config.REPAIR_BATCH]).values():
            good = storage.available(chunk["replicas"])
            if chunk["object_status"] not in ("complete", "uploading") or any(r["worker_id"] in _unverified for r in good):
                continue
            urls = {r["worker_id"]: r["worker_url"] for r in good}
            holders = [Node(r["worker_id"], rack=r["rack"]) for r in good]
            siblings = [] if chunk["stripe"] is None else [
                Node(r["worker_id"], rack=r["rack"]) for c in db.stripe_chunks(chunk["object_id"], chunk["stripe"])
                if c["id"] != chunk["id"] for r in storage.available(c["replicas"])]
            for w in choose_victims(holders, storage.counts, rf if chunk["stripe"] is None else 1, siblings):
                if await workers.delete_chunk(urls[w], chunk["id"]):
                    db.delete_replica(chunk["id"], w)
                    storage.counts[w] = max(0, storage.counts.get(w, 0) - 1)
                    removed.append(f"{_short(chunk['id'])}@{w}")
    if removed:
        db.add_event("trimmed", f"removed {len(removed)} extra chunk copies: {_some(removed)}")
    return len(removed)


# ---------------------------------------------------------------- storage class

async def change_class(obj, storage_class: str, why: str) -> bool:
    change = storage.to_erasure if storage_class == storage.ERASURE else storage.to_replicated
    if obj["storage_class"] == storage_class:
        return True
    if not await change(obj["id"], _lock):
        return False
    db.add_event("storage_class_changed", f"{obj['name']} ({obj['id']}, {obj['size']} bytes) is now "
                 f"{'erasure coded' if storage_class == storage.ERASURE else 'replicated'}: {why}")
    wake()
    return True


async def _tier_pass() -> None:
    reads = dict(storage.reads)
    storage.reads.clear()
    if reads:
        db.add_reads(reads)
    if not config.TIERING or _unverified:
        return
    for obj in db.hot_objects(limit=20):
        await change_class(obj, storage.REPLICATED, "it is read often")
    for obj in db.cold_objects(limit=20):
        if db.query_one("SELECT COUNT(*) AS n FROM workers WHERE status = 'alive'")["n"] < config.EC_DATA + config.EC_PARITY:
            return
        await change_class(obj, storage.ERASURE, "nobody read it for a while")


async def _cleanup() -> None:
    for obj in db.objects_with_status("pending"):
        if obj["id"] not in storage.uploads_in_progress and db.mark_deleting(obj["id"], "pending"):
            db.add_event("cleanup", f"removing unfinished upload of {obj['name']} ({obj['id']})")
    for obj in db.objects_with_status("uploading"):
        if obj["touched"] < time.time() - config.UPLOAD_TTL and db.mark_deleting(obj["id"], "uploading"):
            db.add_event("cleanup", f"removing abandoned resumable upload of {obj['name']} ({obj['id']})")
    for obj in db.objects_with_status("deleting"):
        await storage.purge(obj["id"])
