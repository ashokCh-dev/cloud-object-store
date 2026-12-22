"""Storage and maintenance against simulated workers: no Docker, no network."""
import asyncio
import hashlib
import os
import time

import pytest

from app import config, db as _db, maintenance, storage, workers
from app.chunking import chunk_id


class Fleet:
    """Workers in memory, standing in for the HTTP calls in app.workers."""

    def __init__(self, monkeypatch, n=4):
        self.disks = {f"worker{i + 1}": {} for i in range(n)}
        self.quarantined = {w: {} for w in self.disks}
        self.down: set[str] = set()
        for w in self.disks:
            _db.upsert_worker(w, f"http://{w}")
        for fn in ("put_chunk", "get_chunk", "delete_chunk", "list_chunks", "quarantine_chunk", "restore_chunk"):
            monkeypatch.setattr(workers, fn, getattr(self, fn))

    def _disk(self, url):
        w = url.removeprefix("http://")
        return None if w in self.down else self.disks[w]

    async def put_chunk(self, url, cid, data, checksum):
        await asyncio.sleep(0)
        d = self._disk(url)
        if d is None:
            return False
        d[cid] = data
        return True

    async def get_chunk(self, url, cid, expected):
        d = self._disk(url)
        if d is None:
            return workers.ChunkFetch("unreachable")
        if cid not in d:
            return workers.ChunkFetch("missing")
        ok = hashlib.sha256(d[cid]).hexdigest() == expected
        return workers.ChunkFetch("ok", d[cid]) if ok else workers.ChunkFetch("corrupt")

    async def delete_chunk(self, url, cid):
        d = self._disk(url)
        if d is not None:
            d.pop(cid, None)
        return d is not None

    async def list_chunks(self, url, wid, after, limit, verify):
        d = self._disk(url)
        if d is None:
            return None
        ids = sorted(c for c in d if c > after)
        sums = {c: hashlib.sha256(d[c]).hexdigest() for c in ids[:limit]}
        return [{"chunk_id": c, "stored_checksum": s, "actual_checksum": s} for c, s in sums.items()], len(ids) <= limit

    async def quarantine_chunk(self, url, cid):
        w = url.removeprefix("http://")
        self.quarantined[w][cid] = self.disks[w].pop(cid)
        return True

    async def restore_chunk(self, url, cid):
        w = url.removeprefix("http://")
        if cid not in self.quarantined[w]:
            return False
        self.disks[w][cid] = self.quarantined[w].pop(cid)
        return True

    def files(self):
        return sum(len(d) for d in self.disks.values())


@pytest.fixture
def fleet(database, monkeypatch):
    monkeypatch.setattr(config, "CHUNK_SIZE", 1000)
    monkeypatch.setattr(config, "REPAIR_DELAY", 0)
    monkeypatch.setattr(storage, "_slots", None)
    monkeypatch.setattr(maintenance, "_lock", asyncio.Lock())
    monkeypatch.setattr(maintenance, "_scrub_lock", asyncio.Lock())
    return Fleet(monkeypatch)


async def blocks(data, size=333):
    for i in range(0, len(data), size):
        yield data[i:i + size]


async def put(data, **kw):
    return await storage.put_object("f.bin", "text/plain", {}, "ashok", blocks(data), **kw)


async def get(obj, *rng):
    return b"".join([b async for b in await storage.open_object(obj, *rng)])


def kill(fleet, worker):
    fleet.down.add(worker)
    _db.execute("UPDATE workers SET status = 'dead' WHERE id = ?", (worker,))


def copies(obj):
    return [len(storage.available(c["replicas"])) for c in _db.object_chunks(obj["id"])]


@pytest.mark.parametrize("size", [0, 1, 999, 1000, 1001, 25_500])
def test_round_trip_is_encrypted_and_replicated(fleet, size):
    data = os.urandom(size)

    async def run():
        obj = await put(data)
        assert obj["checksum"] == hashlib.sha256(data).hexdigest() and obj["size"] == size
        assert await get(obj) == data
        assert copies(obj) == [2] * obj["num_chunks"]
        if size > 100:
            stored = b"".join(b for d in fleet.disks.values() for b in d.values())
            assert data[:50] not in stored
        assert not storage.readers
    asyncio.run(run())


def test_ranges(fleet):
    data = os.urandom(5500)

    async def run():
        obj = await put(data)
        for a, b in [(0, 0), (0, 5499), (999, 1000), (1000, 1999), (2500, 4200), (5499, 5499)]:
            assert await get(obj, a, b) == data[a:b + 1]
    asyncio.run(run())


def test_upload_survives_one_failing_worker_and_rolls_back_when_it_cannot(fleet):
    async def run():
        fleet.down = {"worker2"}  # not noticed as dead yet
        assert await get(await put(b"x" * 9000)) == b"x" * 9000
        before = fleet.files()
        fleet.down = {"worker1", "worker2", "worker3"}
        with pytest.raises(storage.StorageError) as e:
            await put(b"y" * 9000)
        assert e.value.status == 503
        assert fleet.files() == before
        assert _db.query_one("SELECT COUNT(*) AS n FROM objects")["n"] == 1
    asyncio.run(run())


def test_failing_source_stores_nothing(fleet):
    async def broken():
        yield b"a" * 5000
        raise RuntimeError("client went away")

    async def run():
        with pytest.raises(RuntimeError):
            await storage.put_object("f", "t", {}, None, broken())
        assert fleet.files() == 0 and storage._slots._value == config.MAX_TRANSFERS
    asyncio.run(run())


def test_scrub_does_not_forget_an_upload_that_finishes_meanwhile(fleet):
    """Regression: chunks stored after the worker made its list were treated as missing."""
    async def run():
        real, made = fleet.list_chunks, []

        async def slow_list(*a, **kw):
            page = await real(*a, **kw)
            if not made:
                made.append(await put(b"z" * 5000))
            return page
        workers.list_chunks = slow_list
        for w in fleet.disks:
            await maintenance.reconcile_worker(w, "scrub")
        assert copies(made[0]) == [2] * 5
    asyncio.run(run())


def test_unknown_chunks_are_quarantined_and_come_back(fleet):
    """Regression: with a lost or outdated database, every chunk was deleted."""
    async def run():
        obj = await put(b"q" * 5000)
        rows = [_db.query(f"SELECT * FROM {t}") for t in ("objects", "chunks", "replicas")]
        _db.execute("DELETE FROM objects")  # what an older database looks like
        for w in fleet.disks:
            await maintenance.reconcile_worker(w, "scrub")
        assert fleet.files() == 0 and sum(map(len, fleet.quarantined.values())) == 10
        for table, content in zip(("objects", "chunks", "replicas"), rows):  # the right database returns
            for r in content:
                _db.execute(f"INSERT INTO {table} VALUES ({','.join('?' * len(r))})", tuple(r))
        for w in fleet.disks:
            await maintenance.reconcile_worker(w, "scrub")
        assert await get(obj) == b"q" * 5000 and copies(obj) == [2] * 5
    asyncio.run(run())


def test_deleted_object_on_a_returning_worker_is_destroyed(fleet):
    async def run():
        obj = await put(b"d" * 6000)
        kill(fleet, "worker1")
        await storage.delete_object(_db.get_object(obj["id"]), None)
        left = len(fleet.disks["worker1"])
        assert left and fleet.files() == left
        fleet.down.clear()
        _db.upsert_worker("worker1", "http://worker1")
        report = await maintenance.reconcile_worker("worker1", "registered")
        assert report["orphans_removed"] == left and fleet.files() == 0
    asyncio.run(run())


def test_failure_repair_return_and_trim(fleet):
    async def run():
        obj = await put(b"r" * 20_000)
        kill(fleet, "worker2")
        assert min(copies(obj)) == 1 and await get(obj) == b"r" * 20_000
        await maintenance._repair()
        assert set(copies(obj)) == {2}
        fleet.down.clear()
        _db.upsert_worker("worker2", "http://worker2")
        maintenance._unverified.add("worker2")
        assert max(copies(obj)) == 3
        await maintenance._repair()
        assert max(copies(obj)) == 3, "nothing is trimmed on the word of an unchecked worker"
        await maintenance._repair_pass()
        assert set(copies(obj)) == {2} and fleet.files() == 40 and not maintenance._unverified
    asyncio.run(run())


def test_corruption_is_never_returned_and_is_repaired(fleet):
    async def run():
        data = os.urandom(3000)
        obj = await put(data)
        chunk = _db.object_chunks(obj["id"])[1]
        first, second = (r["worker_id"] for r in storage.read_candidates(chunk))
        fleet.disks[first][chunk["id"]] = b"garbage"
        assert await get(obj) == data
        await maintenance._repair()
        assert copies(obj) == [2, 2, 2]
        for r in _db.object_chunks(obj["id"])[1]["replicas"]:
            fleet.disks[r["worker_id"]][chunk["id"]] = b"garbage"
        with pytest.raises(storage.ChunkUnavailable):
            await get(obj)
        await maintenance._repair()
        assert sum(chunk["id"] in d for d in fleet.disks.values()) == 2, "the last copies are kept"
        with pytest.raises(storage.StorageError):
            await get(obj)
        assert not storage.readers
    asyncio.run(run())


def test_a_corrupt_copy_is_only_destroyed_after_checking_the_other_one(fleet):
    """Regression: with both copies damaged but only one noticed, the first was deleted."""
    async def run():
        obj = await put(b"v" * 500)
        chunk = _db.object_chunks(obj["id"])[0]
        for r in chunk["replicas"]:
            fleet.disks[r["worker_id"]][chunk["id"]] = b"garbage"
        _db.mark_replica_corrupt(chunk["id"], chunk["replicas"][0]["worker_id"])
        await maintenance._repair()
        assert fleet.files() == 2 and _db.summary()["corrupt"] == 2
    asyncio.run(run())


def test_parts_can_be_replaced_reordered_and_left_out(fleet):
    async def run():
        up = _db.get_object(storage.begin_upload("big", "t", {}, "ashok"))
        await storage.put_part(up, 2, blocks(b"B" * 2500))
        await storage.put_part(up, 1, blocks(b"old" * 900))
        await storage.put_part(up, 1, blocks(b"A" * 1500))
        await storage.put_part(up, 3, blocks(b"C" * 10))
        for w in fleet.disks:  # chunks of an unfinished upload are left alone
            assert not (await maintenance.reconcile_worker(w, "scrub"))["orphans_removed"]
        with pytest.raises(storage.StorageError):
            await storage.complete_upload(up, [1, 4])
        done = await storage.complete_upload(up, [1, 2])
        assert await get(done) == b"A" * 1500 + b"B" * 2500
        assert await get(done, 1400, 1600) == b"A" * 100 + b"B" * 101
        assert done["checksum_type"] == "composite" and fleet.files() == 2 * done["num_chunks"]
        with pytest.raises(storage.StorageError):
            await storage.put_part(up, 1, blocks(b"late"))
        assert fleet.files() == 2 * done["num_chunks"]
    asyncio.run(run())


def test_overwriting_a_key_waits_for_running_downloads(fleet):
    async def run():
        _db.create_bucket("b", "ashok")
        old = await put(b"1" * 9000, bucket="b", s3_key="k")
        reading = await storage.open_object(old)
        first = await anext(reading)
        new = await put(b"2" * 100, bucket="b", s3_key="k")
        assert _db.get_by_key("b", "k")["id"] == new["id"]
        assert first + b"".join([b async for b in reading]) == b"1" * 9000
        await maintenance._cleanup()
        assert _db.get_object(old["id"]) is None and fleet.files() == 2
    asyncio.run(run())


def test_crash_leftovers_and_abandoned_uploads_are_removed(fleet):
    async def run():
        _db.create_object("00000000-0000-4000-8000-000000000000", "x", "t", {}, None, "pending", None)
        up = storage.begin_upload("old", "t", {}, None)
        await storage.put_part(_db.get_object(up), 1, blocks(b"x" * 100))
        _db.execute("UPDATE objects SET touched = 0")
        await maintenance._cleanup()
        assert _db.query_one("SELECT COUNT(*) AS n FROM objects")["n"] == 0 and fleet.files() == 0
    asyncio.run(run())


def test_too_many_transfers_are_turned_away(fleet, monkeypatch):
    monkeypatch.setattr(config, "MAX_TRANSFERS", 1)
    monkeypatch.setattr(config, "TRANSFER_WAIT", 0.05)

    async def run():
        obj = await put(b"x" * 100)
        holding = await storage.open_object(obj)
        with pytest.raises(storage.StorageError) as e:
            await put(b"y")
        assert e.value.code == "slow_down"
        await holding.close()
        await put(b"y")
    asyncio.run(run())


@pytest.fixture
def ec(fleet, monkeypatch):
    """Erasure coding 3+2 on 6 workers in 3 racks."""
    monkeypatch.setattr(config, "EC_DATA", 3)
    monkeypatch.setattr(config, "EC_PARITY", 2)
    monkeypatch.setattr(config, "TIERING", True)
    for i in range(1, 7):
        w = f"worker{i}"
        fleet.disks.setdefault(w, {})
        fleet.quarantined.setdefault(w, {})
        _db.upsert_worker(w, f"http://{w}", f"rack{(i + 1) // 2}")
    return fleet


def stripes(obj):
    out = {}
    for c in _db.object_chunks(obj["id"]):
        out.setdefault(c["stripe"], []).append(c)
    return out


def check_layout(obj):
    """Every stripe has all its blocks, on different workers, at most 2 in a rack."""
    for s, blocks in stripes(obj).items():
        assert s is not None
        held = [storage.available(c["replicas"]) for c in blocks]
        assert [len(h) for h in held] == [1] * (blocks[0]["k"] + 2)
        assert len({h[0]["worker_id"] for h in held}) == len(held)
        racks = [h[0]["rack"] for h in held]
        assert max(map(racks.count, racks)) <= 2


@pytest.mark.parametrize("size", [0, 1, 1000, 3000, 3001, 25_500])
def test_erasure_round_trip(ec, size):
    data = os.urandom(size)

    async def run():
        obj = await put(data, storage_class="erasure")
        assert await get(obj) == data and obj["num_chunks"] == -(-size // 1000) and obj["checksum"] == hashlib.sha256(data).hexdigest()
        if size > 1500:
            assert await get(obj, 900, 1500) == data[900:1501]
        check_layout(obj)
        await storage.delete_object(obj, None)
        assert ec.files() == 0
    asyncio.run(run())


def test_erasure_survives_any_two_workers_and_repairs(ec):
    async def run():
        data = os.urandom(20_000)
        obj = await put(data, storage_class="erasure")
        for a in range(1, 7):
            for b in range(a + 1, 7):
                kill(ec, f"worker{a}"), kill(ec, f"worker{b}")
                assert await get(obj) == data, (a, b)
                assert await get(obj, 1234, 5678) == data[1234:5679]
                ec.down.clear()
                _db.execute("UPDATE workers SET status = 'alive'")
        kill(ec, "worker3")
        await maintenance._repair()
        check_layout(obj)
        ec.down.clear()
        _db.execute("UPDATE workers SET status = 'alive'")
        await maintenance._repair()
        check_layout(obj)
        assert ec.files() == len(_db.object_chunks(obj["id"])) and await get(obj) == data
        for w in ("worker1", "worker2", "worker3"):
            kill(ec, w)
        with pytest.raises(storage.StorageError):
            await get(obj)
        assert _db.summary()["chunks"]["unavailable"] > 0
        ec.down.clear()
        _db.execute("UPDATE workers SET status = 'alive'")
        assert _db.summary()["chunks"] == {"healthy": 20, "under_replicated": 0, "unavailable": 0, "over_replicated": 0}
        assert _db.summary()["can_lose"] == {2: 20}
    asyncio.run(run())


def test_erasure_repairs_corrupt_blocks_in_place(ec):
    async def run():
        data = os.urandom(3000)
        obj = await put(data, storage_class="erasure")
        blocks = _db.object_chunks(obj["id"])
        for c in (blocks[0], blocks[4]):  # a data block and a parity block
            ec.disks[c["replicas"][0]["worker_id"]][c["id"]] = b"garbage"
        assert await get(obj) == data
        for w in ec.disks:
            await maintenance.reconcile_worker(w, "scrub")
        assert _db.summary()["corrupt"] == 2
        await maintenance._repair()
        await maintenance._repair()
        check_layout(obj)
        assert _db.summary()["corrupt"] == 0 and ec.files() == 5 and await get(obj) == data
    asyncio.run(run())


def test_erasure_upload_with_a_failing_worker_is_completed_later(ec):
    async def run():
        ec.down = {"worker5", "worker6"}
        data = os.urandom(7000)
        obj = await put(data, storage_class="erasure")  # 4 of 5 blocks are enough to accept it
        assert await get(obj) == data and _db.summary()["chunks"]["under_replicated"] > 0
        ec.down.clear()
        await maintenance._repair()
        check_layout(obj)
        ec.down = {"worker4", "worker5", "worker6"}
        before = ec.files()
        with pytest.raises(storage.StorageError):
            await put(data, storage_class="erasure")
        ec.down.clear()
        assert ec.files() == before
    asyncio.run(run())


def test_changing_the_class_keeps_the_data_readable(ec):
    async def run():
        data = os.urandom(8500)
        obj = await put(data)
        reading = await storage.open_object(obj)
        first = await anext(reading)
        before = {c["id"] for c in _db.object_chunks(obj["id"])}
        assert await storage.to_erasure(obj["id"], asyncio.Lock())
        obj = _db.get_object(obj["id"])
        assert obj["storage_class"] == "erasure" and before < {c["id"] for c in _db.object_chunks(obj["id"])}
        check_layout(obj)
        assert ec.files() == 9 + 3 * 2 and await get(obj) == data
        assert first + b"".join([b async for b in reading]) == data, "a download running during the change is not disturbed"
        assert not [e for e in _db.list_events() if e["type"] == "replica_missing"]
        kill(ec, "worker1")
        assert not await storage.to_replicated(obj["id"], asyncio.Lock()) or copies(obj) == [2] * 9
        ec.down.clear()
        _db.execute("UPDATE workers SET status = 'alive'")
        assert await storage.to_replicated(obj["id"], asyncio.Lock())
        await maintenance._repair()
        assert copies(obj) == [2] * 9 and ec.files() == 18 and await get(obj) == data
    asyncio.run(run())


def test_cold_objects_are_erasure_coded_and_hot_ones_replicated(ec, monkeypatch):
    monkeypatch.setattr(config, "TIER_MIN_SIZE", 1000)

    async def run():
        cold, read, pinned = await put(b"c" * 5000), await put(b"r" * 5000), await put(b"p" * 5000, storage_class="replicated")
        small = await put(b"s")
        _db.execute("UPDATE objects SET touched = 0")
        await get(read)
        kind = lambda o: _db.get_object(o["id"])["storage_class"]  # noqa: E731
        await maintenance._tier_pass()
        assert [kind(o) for o in (cold, read, pinned, small)] == ["erasure", "replicated", "replicated", "replicated"]
        for _ in range(3):
            assert await get(cold) == b"c" * 5000
        await maintenance._tier_pass()
        await maintenance._repair()
        assert kind(cold) == "replicated" and copies(cold) == [2] * 5 and await get(cold) == b"c" * 5000
    asyncio.run(run())


def test_checking_a_big_object_is_fast(fleet):
    """Regression: the time grew with the square of the object's size (26 s for 2000 chunks)."""
    async def run():
        oid = "11111111-1111-4111-8111-111111111111"
        _db.create_object(oid, "big", "t", {}, None, "pending", None)
        sha = hashlib.sha256(b"c").hexdigest()
        ids = [chunk_id(oid, i) for i in range(4000)]
        fleet.disks["worker1"] = dict.fromkeys(ids, b"c")
        _db.finish_object(oid, storage.Stored([storage.StoredChunk(c, 1, 1, sha, ["worker1", "worker2"]) for c in ids], 4000), "e")
        start = time.perf_counter()
        report = await maintenance.reconcile_worker("worker1", "scrub")
        assert report["verified"] == 4000 and time.perf_counter() - start < 5
    asyncio.run(run())


def test_a_clock_that_jumps_does_not_kill_workers(fleet, monkeypatch):
    async def run():
        real = time.time
        monkeypatch.setattr(time, "time", lambda: real() + 3600)
        await maintenance.check_liveness()
        assert len(_db.alive_workers()) == 4
        steady = time.monotonic
        monkeypatch.setattr(time, "monotonic", lambda: steady() + config.WORKER_TIMEOUT + 1)
        _db.record_heartbeat("worker1", 0, None, None)
        await maintenance.check_liveness()
        assert [w["id"] for w in _db.alive_workers()] == ["worker1"], "real silence still counts"
    asyncio.run(run())


def test_status_is_one_consistent_snapshot(fleet, monkeypatch):
    async def run():
        await put(b"s" * 12_000)
    asyncio.run(run())
    count = _db._count

    def interrupted(scan):
        def slow(sql):
            rows = scan(sql)
            if "stripe IS NULL" in sql:
                kill(fleet, "worker2")  # after the chunks were counted, before the workers are listed
            return rows
        return count(slow)
    monkeypatch.setattr(_db, "_count", interrupted)
    s = _db.summary()
    alive = sum(w["status"] == "alive" for w in s["workers"])
    assert (alive, s["chunks"]["under_replicated"] > 0) in [(4, False), (3, True)]
    monkeypatch.setattr(_db, "_count", count)
    _db._bad_news()
    assert _db.summary(max_age=60)["chunks"]["under_replicated"] > 0, "bad news must not be hidden by the cache"


def test_repair_waits_for_a_worker_that_may_return(fleet, monkeypatch):
    monkeypatch.setattr(config, "REPAIR_DELAY", 60)

    async def run():
        obj = await put(b"w" * 12_000)
        kill(fleet, "worker2")
        maintenance._dead_since["worker2"] = time.monotonic()
        lost = copies(obj).count(1)
        assert lost and (await maintenance._repair())["copies_created"] == 0
        assert maintenance._last_reported["waiting"] == lost
        maintenance._dead_since["worker2"] -= 61
        assert (await maintenance._repair())["copies_created"] == lost
        assert copies(obj) == [2] * 12
    asyncio.run(run())


def test_repair_in_many_batches_gets_past_chunks_it_cannot_fix(ec, monkeypatch):
    monkeypatch.setattr(config, "REPAIR_BATCH", 2)

    async def run():
        objects = [await put(os.urandom(7000), storage_class=c) for c in ("replicated", "erasure") for _ in range(4)]
        kill(ec, "worker2")
        first = _db.object_chunks(objects[0]["id"])[0]  # listed first, and both copies are lost
        for r in first["replicas"]:
            _db.mark_replica_corrupt(first["id"], r["worker_id"])
        while (await maintenance._repair())["copies_created"]:
            maintenance._wake.set()  # keeps asking for a fresh start: every pass must still get something done
        bad = [c["id"] for o in objects for c in _db.object_chunks(o["id"]) if len(storage.available(c["replicas"])) < (2 if c["stripe"] is None else 1)]
        assert bad == [first["id"]]
    asyncio.run(run())


def test_same_worker_id_on_two_machines_is_refused(database):
    database.upsert_worker("w", "http://10.0.0.1:9000")
    with pytest.raises(database.Conflict):
        database.upsert_worker("w", "http://10.0.0.2:9000")
    database.execute("UPDATE workers SET status = 'dead'")
    assert database.upsert_worker("w", "http://10.0.0.2:9000") == "dead"


def test_bucket_listing_with_prefix_delimiter_and_pages(database):
    database.create_bucket("b", "u")
    keys = ["a.txt", "img/1.png", "img/2.png", "img/sub/3.png", "note", "z/1"]
    for i, k in enumerate(keys):
        oid = f"id{i}"
        database.create_object(oid, k, "t", {}, "u", "pending", None, "b", k)
        database.finish_object(oid, storage.Stored(), "e")

    def every(prefix="", delimiter="", limit=2):
        objs, prefixes, after = [], [], ""
        while after is not None:
            o, p, after = database.list_keys("b", prefix, after, delimiter, limit)
            assert len(o) + len(p) <= limit
            objs += [x["key"] for x in o]
            prefixes += p
        return objs, prefixes
    assert every() == (keys, [])
    assert every(delimiter="/") == (["a.txt", "note"], ["img/", "z/"])
    assert every("img/", "/") == (["img/1.png", "img/2.png"], ["img/sub/"])
    assert every("nothing") == ([], [])
