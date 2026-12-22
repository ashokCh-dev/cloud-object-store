"""Moving object data: splitting, encrypting, storing redundantly, reading back and deleting.

Two storage classes: 'replicated' keeps REPLICATION_FACTOR copies of every chunk; 'erasure' groups
EC_DATA chunks into a stripe with EC_PARITY parity chunks, one copy each (see erasure.py).

Used by the native API, the S3 API and the maintenance loop. Nothing here knows about HTTP
requests; errors are raised as StorageError and translated by each API.
"""
import asyncio
import hashlib
import logging
import time
import uuid
from collections import Counter, deque
from dataclasses import dataclass, field
from typing import AsyncIterable, AsyncIterator

from . import config, crypto, db, erasure, metrics, workers
from .chunking import chunk_id, rechunk
from .placement import Node, assign_stripe, choose_workers, read_order

log = logging.getLogger("controller.storage")

# Single-request uploads running in this process. A 'pending' object that is not in here was
# left over by a crash and is cleaned up by the maintenance loop.
uploads_in_progress: set[str] = set()
# Downloads running per object: a deleted or overwritten object keeps its chunks until they finish.
readers: Counter = Counter()
# Chunk copies per worker, for placement. Refreshed from the database by the maintenance loop.
counts: dict[str, int] = {}


# Reads per object since the maintenance loop last saved them; decides which objects are hot.
reads: Counter = Counter()

REPLICATED, ERASURE = "replicated", "erasure"


class StorageError(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


@dataclass
class StoredChunk:
    id: str
    size: int
    stored: int
    checksum: str
    workers: list[str]
    stripe: int | None = None
    shard: int | None = None
    k: int | None = None

    @property
    def is_parity(self) -> bool:
        return self.stripe is not None and self.shard >= self.k


@dataclass
class Stored:
    chunks: list[StoredChunk] = field(default_factory=list)
    size: int = 0
    sha256: str = ""
    md5: str = ""


# ---------------------------------------------------------------- admission control

_slots: asyncio.Semaphore | None = None


async def _admit() -> asyncio.Semaphore:
    """Take one of MAX_TRANSFERS slots; the caller releases it. Without a limit, a burst of clients would
    exhaust the controller's memory and take everybody down with it."""
    global _slots
    if _slots is None:
        _slots = asyncio.Semaphore(config.MAX_TRANSFERS)
    try:
        await asyncio.wait_for(_slots.acquire(), config.TRANSFER_WAIT)
    except asyncio.TimeoutError:
        metrics.REJECTED.inc()
        raise StorageError(503, "slow_down", "too many transfers are running; try again shortly")
    metrics.TRANSFERS.inc()
    return _slots


def _leave(slots: asyncio.Semaphore) -> None:
    metrics.TRANSFERS.dec()
    slots.release()


# ---------------------------------------------------------------- cluster view

def nodes() -> dict[str, Node]:
    return {w["id"]: Node(w["id"], w["url"], w["rack"], w["disk_free"], w["capacity"]) for w in db.alive_workers()}


async def refresh_counts() -> None:
    rows = await db.scan(db.COUNTS_SQL)
    counts.clear()
    counts.update({r["worker_id"]: r["n"] for r in rows})


def pick_class(wanted: str | None) -> tuple[str, bool]:
    """(storage class, chosen by the user) for a new object. 'auto' starts replicated and may change later."""
    if wanted in (None, "", "auto"):
        return REPLICATED, False
    if wanted not in (REPLICATED, ERASURE):
        raise StorageError(400, "invalid_storage_class", "storage_class must be auto, replicated or erasure")
    if wanted == ERASURE and not config.EC_DATA:
        raise StorageError(400, "invalid_storage_class", "erasure coding is not enabled on this cluster (ERASURE_CODE)")
    return wanted, True


def require_workers(storage_class: str = REPLICATED) -> None:
    n, need = len(db.alive_workers()), config.REPLICATION_FACTOR if storage_class == REPLICATED else config.EC_DATA + 1
    if n < need:
        raise StorageError(503, "insufficient_workers", f"{need} alive workers are required to store this object, {n} available")


# ---------------------------------------------------------------- writing

def _seal(key: bytes | None, data: bytes, cid: str) -> tuple[bytes, str]:
    blob = crypto.seal(key, data, cid) if key else data
    return blob, hashlib.sha256(blob).hexdigest()


async def _place(object_id: str, seqs: list[int], blobs: list[bytes], sums: list[str], copies: int,
                 suspects: set[str], written: list) -> list[list[str]]:
    """Write every blob to `copies` workers, all of them different, trying other workers when one fails.
    Returns the workers that confirmed each blob; fewer than asked if there were not enough."""
    stored: list[list[str]] = [[] for _ in blobs]
    tried: set[str] = set()
    view = nodes()
    todo = [i for i in range(len(blobs)) for _ in range(copies)]
    while todo:
        targets = choose_workers(view.values(), counts, seqs[0], len(todo), exclude=tried | suspects,
                                 used_racks=[view[w].rack for ws in stored for w in ws], min_free=config.MIN_FREE_BYTES)
        if not targets:
            break
        tried.update(targets)
        jobs = list(zip(todo, targets))
        for i, w in jobs:
            counts[w] = counts.get(w, 0) + 1
            written.append((w, view[w].url, chunk_id(object_id, seqs[i])))  # before the PUT: a timed-out write may still have landed
        done = await asyncio.gather(*(workers.put_chunk(view[w].url, chunk_id(object_id, seqs[i]), blobs[i], sums[i]) for i, w in jobs))
        todo = todo[len(jobs):]
        for (i, w), ok in zip(jobs, done):
            if ok:
                stored[i].append(w)
            else:
                counts[w] -= 1
                suspects.add(w)  # do not wait for its timeout again on every following chunk
                todo.append(i)
    return stored


async def _store_chunk(object_id: str, data: list[bytes], key: bytes | None, suspects: set[str], written: list) -> list[StoredChunk]:
    """Store one chunk with REPLICATION_FACTOR copies."""
    rf, seq = config.REPLICATION_FACTOR, db.next_seq(object_id)
    cid = chunk_id(object_id, seq)
    blob, checksum = await asyncio.to_thread(_seal, key, data[0], cid)
    stored = (await _place(object_id, [seq], [blob], [checksum], rf, suspects, written))[0]
    if len(stored) < rf:
        raise StorageError(503, "storage_unavailable",
                           f"could not store {rf} copies of a chunk (stored {len(stored)}); upload rolled back")
    return [StoredChunk(cid, len(data[0]), len(blob), checksum, stored)]


async def _store_stripe(object_id: str, data: list[bytes], key: bytes | None, suspects: set[str], written: list) -> list[StoredChunk]:
    """Store up to EC_DATA chunks and EC_PARITY parity chunks, one copy each, all on different workers.

    A stripe may miss blocks as long as one more can still be lost; the maintenance loop adds them later.
    """
    k, m = len(data), config.EC_PARITY
    seqs = [db.next_seq(object_id) for _ in range(k + m)]
    ids = [chunk_id(object_id, n) for n in seqs]

    def prepare() -> tuple[list[bytes], list[str]]:
        blobs = [_seal(key, d, cid)[0] for d, cid in zip(data, ids)]
        blobs += erasure.encode(blobs, m)
        return blobs, [hashlib.sha256(b).hexdigest() for b in blobs]

    blobs, sums = await asyncio.to_thread(prepare)
    stored = await _place(object_id, seqs, blobs, sums, 1, suspects, written)
    n = sum(map(bool, stored))
    if n < k + 1:
        raise StorageError(503, "storage_unavailable",
                           f"could store only {n} of the {k + m} blocks of a stripe ({k + 1} are required); upload rolled back")
    return [StoredChunk(ids[i], len(data[i]) if i < k else 0, len(blobs[i]), sums[i], stored[i], seqs[0], i, k) for i in range(k + m)]


async def _grouped(source: AsyncIterable[bytes], n: int) -> AsyncIterator[list[bytes]]:
    group = []
    async for item in source:
        group.append(item)
        if len(group) == n:
            yield group
            group = []
    if group:
        yield group


async def store_stream(object_id: str, source: AsyncIterable[bytes], key: bytes | None, storage_class: str = REPLICATED) -> Stored:
    """Split a stream into chunks and store them, a few at a time. On any failure every copy is removed again.

    Nothing is recorded in the database: the caller commits the returned chunks.
    """
    sha, md5 = hashlib.sha256(), hashlib.md5(usedforsecurity=False)

    def update(blocks: list[bytes]) -> None:
        for data in blocks:
            sha.update(data)
            md5.update(data)

    store, n = (_store_stripe, config.EC_DATA) if storage_class == ERASURE else (_store_chunk, 1)
    parallel = max(2, config.CHUNK_PARALLELISM // n)
    out, written, suspects = Stored(), [], set()
    running: deque[asyncio.Task] = deque()
    slot = await _admit()
    try:
        async for blocks in _grouped(rechunk(source, config.CHUNK_SIZE), n):
            if len(running) >= parallel:
                out.chunks += await running[0]
                running.popleft()
            await asyncio.to_thread(update, blocks)
            size = sum(map(len, blocks))
            out.size += size
            metrics.BYTES.labels("in").inc(size)
            running.append(asyncio.create_task(store(object_id, blocks, key, suspects, written)))
        while running:
            out.chunks += await running[0]
            running.popleft()
    except BaseException:
        await asyncio.shield(_undo(running, written))
        raise
    finally:
        _leave(slot)
    out.sha256, out.md5 = sha.hexdigest(), md5.hexdigest()
    return out


async def _undo(running, written: list) -> None:
    await asyncio.gather(*running, return_exceptions=True)  # let PUTs finish, so no copy lands after its delete
    await asyncio.gather(*(workers.delete_chunk(url, cid) for _, url, cid in written))
    for w, _, _ in written:
        counts[w] = max(0, counts.get(w, 0) - 1)


async def _discard(copies: list[dict]) -> None:
    await asyncio.gather(*(workers.delete_chunk(c["url"], c["chunk_id"]) for c in copies))


def _new_key(object_id: str) -> tuple[bytes | None, bytes | None]:
    if not config.ENCRYPTION:
        return None, None
    key = crypto.new_data_key()
    return key, crypto.wrap(key, object_id)


def data_key(obj) -> bytes | None:
    return crypto.unwrap(obj["data_key"], obj["id"]) if obj["data_key"] is not None else None


async def _replaced(old_id: str | None) -> None:
    if old_id:
        await purge(old_id)


async def put_object(name: str, content_type: str, custom: dict[str, str], owner: str | None,
                     source: AsyncIterable[bytes], bucket: str | None = None, s3_key: str | None = None, storage_class: str | None = None):
    """Store an object sent in one request. Returns its row."""
    kind, pinned = pick_class(storage_class)
    require_workers(kind)
    object_id = str(uuid.uuid4())
    uploads_in_progress.add(object_id)  # before the row exists, so maintenance never sees it as stale
    try:
        key, wrapped = _new_key(object_id)
        db.create_object(object_id, name, content_type, custom, owner, "pending", wrapped, bucket, s3_key, kind, pinned)
        try:
            stored = await store_stream(object_id, source, key, kind)
            try:
                old = db.finish_object(object_id, stored, stored.md5 if bucket else stored.sha256)
            except BaseException:
                await _undo((), [(w, v.url, c.id) for v in nodes().values() for c in stored.chunks for w in c.workers if w == v.id])
                raise
        except BaseException:
            db.delete_object_row(object_id)
            raise
    finally:
        uploads_in_progress.discard(object_id)
    _log_upload(name, stored.size, sum(not c.is_parity for c in stored.chunks), object_id, owner)
    await _replaced(old)
    return db.get_object(object_id)


def _log_upload(name: str, size: int, n: int, object_id: str, owner: str | None) -> None:
    db.add_event("object_uploaded", f"{name} ({size} bytes, {n} chunks) stored as {object_id}{f' by {owner}' if owner else ''}")


# ---------------------------------------------------------------- resumable (multipart) uploads

MAX_PARTS = 10_000


def begin_upload(name: str, content_type: str, custom: dict[str, str], owner: str | None,
                 bucket: str | None = None, s3_key: str | None = None, storage_class: str | None = None) -> str:
    kind, pinned = pick_class(storage_class)
    require_workers(kind)
    object_id = str(uuid.uuid4())
    db.create_object(object_id, name, content_type, custom, owner, "uploading", _new_key(object_id)[1], bucket, s3_key,
                     kind, pinned)
    return object_id


async def put_part(obj, part: int, source: AsyncIterable[bytes]) -> Stored:
    """Store one part. Sending a part again replaces it."""
    if not 1 <= part <= MAX_PARTS:
        raise StorageError(400, "invalid_part", f"part numbers go from 1 to {MAX_PARTS}")
    try:
        stored = await store_stream(obj["id"], source, data_key(obj), obj["storage_class"])
        try:
            old = db.save_part(obj["id"], part, stored)
        except BaseException:
            view = nodes()
            await _discard([{"url": view[w].url, "chunk_id": c.id} for c in stored.chunks for w in c.workers if w in view])
            raise
    except db.Conflict as e:
        raise StorageError(404, "upload_not_found", str(e))
    await _discard(old)
    return stored


async def complete_upload(obj, keep: list[int], checksum: str | None = None):
    """Assemble the object from the given parts, in order. checksum is the uploader's sha256 of the whole object."""
    parts = {p["part"]: p for p in db.list_parts(obj["id"])}
    if not keep or keep != sorted(set(keep)):
        raise StorageError(400, "invalid_part_order", "parts must be listed once each, in ascending order")
    missing = [p for p in keep if p not in parts]
    if missing:
        raise StorageError(400, "invalid_part", f"part(s) {missing[:10]} were not uploaded")
    chosen = [parts[p] for p in keep]
    if len(chosen) == 1:  # one part is the whole object, so its hash is ours, not a claim
        if checksum and checksum != chosen[0]["sha256"]:
            raise StorageError(400, "checksum_mismatch", "the object does not match the declared sha256")
        checksum, kind = chosen[0]["sha256"], "full"
    elif checksum:
        kind = "client"
    else:
        checksum, kind = hashlib.sha256(b"".join(bytes.fromhex(p["sha256"]) for p in chosen)).hexdigest(), "composite"
    md5s = hashlib.md5(b"".join(bytes.fromhex(p["md5"]) for p in chosen), usedforsecurity=False).hexdigest()
    try:
        old, dropped = db.finish_parts(obj["id"], keep, checksum, kind, f"{md5s}-{len(keep)}")
    except db.Conflict as e:
        raise StorageError(404, "upload_not_found", str(e))
    done = db.get_object(obj["id"])
    _log_upload(done["name"], done["size"], done["num_chunks"], done["id"], done["owner"])
    await _discard(dropped)
    await _replaced(old)
    return done


# ---------------------------------------------------------------- reading

def available(replicas: list[dict]) -> list[dict]:
    """Copies that count: state 'ok' on an alive worker."""
    return [r for r in replicas if r["state"] == "ok" and r["worker_status"] == "alive"]


def read_candidates(chunk: dict) -> list[dict]:
    avail = {r["worker_id"]: r for r in available(chunk["replicas"])}
    return [avail[w] for w in read_order(avail, chunk["seq"])]


def _note_bad_copy(cid: str, worker_id: str, outcome: str, detail: str) -> None:
    if outcome == "corrupt":
        db.mark_replica_corrupt(cid, worker_id)
        db.add_event("corruption_detected", f"chunk {cid} on {worker_id} is corrupt ({detail}); marked for repair")
    else:
        if db.delete_replica(cid, worker_id):  # else it was moved or removed on purpose while we were reading
            db.add_event("replica_missing", f"chunk {cid} is missing on {worker_id}; replica record removed")


async def fetch_valid(chunk: dict) -> tuple[bytes | None, str | None]:
    """The stored bytes of a chunk from the first intact copy, and the worker it came from.

    Bad copies found on the way are recorded and repair is requested.
    """
    for r in read_candidates(chunk):
        got = await workers.get_chunk(r["worker_url"], chunk["id"], chunk["checksum"])
        if got.outcome == "ok":
            return got.data, r["worker_id"]
        if got.outcome in ("corrupt", "missing"):
            from . import maintenance
            _note_bad_copy(chunk["id"], r["worker_id"], got.outcome, got.detail)
            maintenance.wake()
        else:
            log.warning("chunk %s: %s unreachable (%s); trying next copy", chunk["id"], r["worker_id"], got.detail)
    return None, None


async def rebuild(object_id: str, stripe: int, want: set[str]) -> tuple[dict[str, bytes], list[str]]:
    """Compute chunks of a stripe from the others. Returns ({chunk id: stored bytes}, workers read from).

    Empty if fewer than k blocks are readable. Every result is checked against its recorded checksum.
    """
    rows = db.stripe_chunks(object_id, stripe)
    if not rows:
        return {}, []
    k = rows[0]["k"]
    have: dict[int, bytes] = {}
    sources: list[str] = []
    todo = [c for c in rows if c["id"] not in want and available(c["replicas"])]  # data first: less to compute
    while len(have) < k and todo:
        batch, todo = todo[:k - len(have)], todo[k - len(have):]
        for c, (blob, worker) in zip(batch, await asyncio.gather(*(fetch_valid(c) for c in batch))):
            if blob is not None:
                have[c["shard"]] = blob
                sources.append(worker)
    if len(have) < k:
        return {}, sources
    lost = {c["shard"]: c for c in rows if c["id"] in want}

    def compute() -> dict[str, bytes]:
        out = {}
        for shard, blob in erasure.reconstruct(have, k, list(lost), max(c["stored"] for c in rows)).items():
            blob = blob[:lost[shard]["stored"]]
            if hashlib.sha256(blob).hexdigest() == lost[shard]["checksum"]:
                out[lost[shard]["id"]] = blob
        return out

    return await asyncio.to_thread(compute), sources


class ChunkUnavailable(Exception):
    """Every way to read a chunk failed while a download was already streaming."""


async def _read_blob(chunk: dict) -> bytes | None:
    blob, _ = await fetch_valid(chunk)
    if blob is None and chunk["stripe"] is not None:
        metrics.DEGRADED_READS.inc()
        blob = (await rebuild(chunk["object_id"], chunk["stripe"], {chunk["id"]}))[0].get(chunk["id"])
    return blob


async def _read_plain(chunk: dict, key: bytes | None) -> bytes:
    blob = await _read_blob(chunk)
    if blob is None:  # the copies may have moved since the download started: look once more
        fresh = db.get_chunks([chunk["id"]]).get(chunk["id"])
        blob = await _read_blob(fresh) if fresh else None
    if blob is None:
        raise ChunkUnavailable(chunk["id"])
    return await asyncio.to_thread(crypto.unseal, key, blob, chunk["id"]) if key else blob


async def open_object(obj, start: int = 0, end: int | None = None) -> "Download":
    """Bytes start..end (inclusive) of an object, as a stream. Every check that can fail is made before returning."""
    end = obj["size"] - 1 if end is None else end
    wanted, offset = [], 0
    alive_blocks: Counter = Counter()
    chunks = db.object_chunks(obj["id"])
    for c in chunks:
        if c["stripe"] is not None and available(c["replicas"]):
            alive_blocks[c["stripe"]] += 1
    for i, c in enumerate(c for c in chunks if not db.is_parity(c)):
        if offset <= end and offset + c["size"] > start:
            wanted.append((i, offset, c))
        offset += c["size"]
    lost = [i for i, _, c in wanted if not available(c["replicas"]) and (c["stripe"] is None or alive_blocks[c["stripe"]] < c["k"])]
    if lost:
        raise StorageError(503, "data_unavailable",
                           f"chunk(s) {lost[:20]} of object {obj['id']} cannot be read: "
                           f"too many of the workers holding them are down, or the copies are corrupt")
    reads[obj["id"]] += (end - start + 1) / max(obj["size"], 1)
    return Download(obj["id"], data_key(obj), wanted, start, end, await _admit())


class Download:
    """An async iterator over part of an object, reading a few chunks ahead.

    Holds a transfer slot and keeps the object's chunks from being purged until close(), which
    must be called even if iteration never starts.
    """

    def __init__(self, object_id: str, key: bytes | None, wanted: list, start: int, end: int, slot: asyncio.Semaphore):
        self.object_id, self.key, self.todo, self.start, self.end = object_id, key, iter(wanted), start, end
        self.slot: asyncio.Semaphore | None = slot
        self.ahead: deque[tuple[int, asyncio.Task]] = deque()
        readers[object_id] += 1

    def __aiter__(self) -> "Download":
        return self

    async def __anext__(self) -> bytes:
        while len(self.ahead) < config.CHUNK_PARALLELISM and (nxt := next(self.todo, None)):
            self.ahead.append((nxt[1], asyncio.create_task(_read_plain(nxt[2], self.key))))
        if not self.ahead:
            await self.close()
            raise StopAsyncIteration
        offset, task = self.ahead[0]
        try:
            data = await task
        except (ChunkUnavailable, crypto.DecryptionError) as e:
            # Headers are already sent. Ending early tells the client the download failed.
            db.add_event("download_failed", f"object {self.object_id}: the chunk at byte {offset} could not be read ({e})")
            await self.close()
            raise
        self.ahead.popleft()
        data = data[max(0, self.start - offset): self.end - offset + 1]
        metrics.BYTES.labels("out").inc(len(data))
        return data

    async def close(self) -> None:
        if self.slot is None:
            return
        slot, self.slot = self.slot, None
        for _, t in self.ahead:
            t.cancel()
        _leave(slot)
        readers[self.object_id] -= 1
        if readers[self.object_id] <= 0:
            del readers[self.object_id]
        await asyncio.gather(*(t for _, t in self.ahead), return_exceptions=True)


# ---------------------------------------------------------------- deleting

async def purge(object_id: str) -> tuple[int, int] | None:
    """Delete the chunks of an object in state 'deleting', then its rows. Returns (copies deleted, left behind).

    Returns None while downloads of it are running; the maintenance loop tries again. Copies on
    dead workers are left behind and destroyed when those workers return.
    """
    if readers.get(object_id):
        return None
    jobs, left = [], 0
    for chunk in db.object_chunks(object_id):
        for r in chunk["replicas"]:
            if r["worker_status"] == "alive":
                jobs.append(workers.delete_chunk(r["worker_url"], chunk["id"]))
                counts[r["worker_id"]] = max(0, counts.get(r["worker_id"], 0) - 1)
            else:
                left += 1
    results = await asyncio.gather(*jobs)
    db.delete_object_row(object_id)
    return sum(results), left + len(results) - sum(results)


# ---------------------------------------------------------------- changing the storage class

async def to_erasure(object_id: str, lock: asyncio.Lock) -> bool:
    """Erasure-code a replicated object. The data chunks stay where they are: each stripe gets parity
    chunks, then the second copies are deleted. The object can be read all the time.

    The lock is the maintenance lock, taken per stripe so that repair can run in between.
    Returns False if it has to be tried again later (a worker is down, or the object changed).
    """
    todo = [c["id"] for c in db.object_chunks(object_id) if c["stripe"] is None]
    if not todo:
        db.execute("UPDATE objects SET storage_class = 'erasure' WHERE id = ?", (object_id,))
    for i in range(0, len(todo), config.EC_DATA):
        async with lock:
            if not await _make_stripe(object_id, todo[i:i + config.EC_DATA], last=i + config.EC_DATA >= len(todo)):
                return False
    return True


async def _make_stripe(object_id: str, ids: list[str], last: bool) -> bool:
    m, view = config.EC_PARITY, nodes()
    chunks = [c for c in (db.get_chunks(ids).get(i) for i in ids) if c]
    if len(chunks) < len(ids) or len(view) < len(ids) + m:
        return False
    keep = assign_stripe([[view[r["worker_id"]] for r in available(c["replicas"]) if r["worker_id"] in view] for c in chunks])
    blobs = [b for b, _ in await asyncio.gather(*(fetch_valid(c) for c in chunks))]
    if None in blobs:
        return False
    parity = await asyncio.to_thread(erasure.encode, blobs, m)
    used = {n.id for n in keep if n}
    # What is still missing: parity, and chunks whose copies are all on workers that are already used.
    move = [i for i, n in enumerate(keep) if n is None]
    targets = choose_workers(view.values(), counts, chunks[0]["seq"], m + len(move), exclude=used,
                             used_racks=[n.rack for n in keep if n], min_free=config.MIN_FREE_BYTES)
    if len(targets) < m + len(move):
        return False
    seqs = [db.next_seq(object_id) for _ in range(m)]
    k = len(chunks)
    rows = [StoredChunk(chunk_id(object_id, seq), 0, len(b), hashlib.sha256(b).hexdigest(), [t], seqs[0], k + i, k)
            for i, (seq, b, t) in enumerate(zip(seqs, parity, targets))]
    writes = [(view[c.workers[0]], c.id, b, c.checksum) for c, b in zip(rows, parity)]
    writes += [(view[t], chunks[i]["id"], blobs[i], chunks[i]["checksum"]) for i, t in zip(move, targets[m:])]
    done = await asyncio.gather(*(workers.put_chunk(n.url, cid, b, sha) for n, cid, b, sha in writes))
    if all(done):
        for i, t in zip(move, targets[m:]):
            keep[i] = view[t]
            db.upsert_replica(chunks[i]["id"], t, "ok")
        drop = [(c["id"], r["worker_id"]) for c, n in zip(chunks, keep) for r in c["replicas"]
                if r["worker_id"] != n.id and r["worker_id"] in view]
        if db.make_stripe(object_id, [(c["id"], n.id) for c, n in zip(chunks, keep)], rows, drop, last):
            await asyncio.gather(*(workers.delete_chunk(view[w].url, cid) for cid, w in drop))
            return True
    await asyncio.gather(*(workers.delete_chunk(n.url, cid) for n, cid, _, _ in writes[:m]))
    return False


async def to_replicated(object_id: str, lock: asyncio.Lock) -> bool:
    """Undo erasure coding: drop the parity; the repair loop then adds the second copies."""
    async with lock:
        if any(not available(c["replicas"]) for c in db.object_chunks(object_id) if not db.is_parity(c)):
            return False  # parity is still needed
        await _discard(db.dissolve_stripes(object_id))
    return True


# ---------------------------------------------------------------- deleting objects

async def delete_object(obj, by: str | None) -> bool:
    """False if someone else deleted it first."""
    if not db.mark_deleting(obj["id"], "complete", "uploading"):
        return False
    done = await purge(obj["id"])
    who = f" by {by}" if by else ""
    if done is None:
        note = "its chunks are removed when running downloads finish"
    else:
        note = f"{done[0]} chunk copies removed" + (f"; {done[1]} copies on offline workers will be removed when they return" if done[1] else "")
    db.add_event("object_deleted", f"{obj['name']} ({obj['id']}) deleted{who}, {note}")
    return True
