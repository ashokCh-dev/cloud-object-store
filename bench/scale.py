#!/usr/bin/env python3
"""How does the controller cope with many chunks? Runs its real repair code on a big made-up database.

    python bench/scale.py [chunks] [seconds]     default: 200000 chunks, 30 s of repair

One of 6 workers is dead. Talking to workers is replaced by functions that succeed within a few
milliseconds, so this measures the controller alone. "Blocked" is the longest time in which it could not have answered a
request. Needs the packages of controller/requirements.txt, and no running cluster.
"""
import asyncio
import os
import sys
import tempfile
import time
import uuid
from pathlib import Path

os.environ.update(ERASURE_CODE="3+2", REPAIR_DELAY="5", DATA_DIR=tempfile.mkdtemp(), AUTH_ENABLED="false")
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "controller"))
from app import config, db, maintenance, storage, workers  # noqa: E402

CHUNKS = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
SECONDS = float(sys.argv[2]) if len(sys.argv) > 2 else 30.0
PER_OBJECT = 30


def fill() -> None:
    now, iso = time.time(), db.now_iso()
    objects, chunks, copies = [], [], []
    for n in range(CHUNKS // PER_OBJECT):
        oid, coded = str(uuid.uuid4()), n % 2
        objects.append((oid, f"o{n}", PER_OBJECT << 20, "x", "complete", iso, iso, now, "erasure" if coded else "replicated"))
        seq = 0

        def add(idx, size, holders, stripe=None, shard=None):
            nonlocal seq
            cid = f"{oid}-{seq:08d}"
            seq += 1
            chunks.append((cid, oid, 0, idx, size, 1 << 20, "0" * 64, stripe, shard, 3 if stripe is not None else None))
            copies.extend((cid, f"worker{1 + h % 6}", "ok", now) for h in holders)
        for i in range(PER_OBJECT):
            if coded:
                add(i, 1 << 20, [n + i // 3 + i % 3], i // 3, i % 3)
                if i % 3 == 2:
                    for p in (3, 4):
                        add(-1 - (i // 3) * 2 - (p - 3), 0, [n + i // 3 + p], i // 3, p)
            else:
                add(i, 1 << 20, [n + i, n + i + 1 + i % 5])
    with db.tx() as c:
        for w in range(1, 7):
            c.execute("INSERT INTO workers (id, url, rack, status, last_heartbeat, registered_at, disk_free, capacity) VALUES (?,?,?,?,?,?,?,?)",
                      (f"worker{w}", f"http://worker{w}", f"rack{(w + 1) // 2}", "dead" if w == 2 else "alive", now, iso, 10**12, 10**12))
        c.executemany("INSERT INTO objects (id, name, size, content_type, status, created_at, modified_at, touched, storage_class)"
                      " VALUES (?,?,?,?,?,?,?,?,?)", objects)
        c.executemany("INSERT INTO chunks (id, object_id, part, idx, size, stored, checksum, stripe, shard, k) VALUES (?,?,?,?,?,?,?,?,?,?)", chunks)
        c.executemany("INSERT INTO replicas (chunk_id, worker_id, state, added_at) VALUES (?,?,?,?)", copies)


async def longest_block(work) -> tuple[float, float, object]:
    """(seconds taken, longest time the event loop was blocked, result)"""
    worst, last = 0.0, time.perf_counter()

    async def watch():
        nonlocal worst, last
        while True:
            await asyncio.sleep(0.002)
            now = time.perf_counter()
            worst, last = max(worst, now - last - 0.002), now
    task = asyncio.create_task(watch())
    await asyncio.sleep(0.01)
    start = time.perf_counter()
    result = await work
    took = time.perf_counter() - start
    await asyncio.sleep(0.01)
    task.cancel()
    return took, worst, result


async def main() -> None:
    db.init()
    start = time.time()
    fill()
    size = os.path.getsize(config.DB_PATH) + os.path.getsize(config.DB_PATH + "-wal")
    lost = db.available_copies_on("worker2")
    print(f"{CHUNKS} data chunks, {lost} blocks on the dead worker, database {size / 1e6:.0f} MB (made in {time.time() - start:.0f} s)")

    async def fetch(chunk):
        await asyncio.sleep(0.001)
        return b"", "worker1"

    async def rebuild(object_id, stripe, wanted):
        await asyncio.sleep(0.003)
        return dict.fromkeys(wanted, b""), ["worker1"]

    async def put(*_):
        await asyncio.sleep(0.001)
        return True
    storage.fetch_valid, storage.rebuild, workers.put_chunk = fetch, rebuild, put
    await storage.refresh_counts()

    def line(what, took, block, extra=""):
        print(f"{what:34} {took:7.2f} s   blocked {block * 1000:6.0f} ms   {extra}", flush=True)
    line("status and metrics", *(await longest_block(asyncio.to_thread(db.summary)))[:2])
    maintenance._dead_since["worker2"] = time.monotonic()
    line("repair pass while waiting", *(await longest_block(maintenance._repair()))[:2])
    maintenance._dead_since["worker2"] = -1e9

    async def repairing():
        n, end = 0, time.monotonic() + SECONDS
        while time.monotonic() < end:
            made = (await maintenance._repair())["copies_created"]
            n += made
            if not made:
                break
        return n
    took, block, n = await longest_block(repairing())
    line("repair", took, block, f"{n} blocks restored, {n / took:.0f} per second")
    db.close()


if __name__ == "__main__":
    asyncio.run(main())
