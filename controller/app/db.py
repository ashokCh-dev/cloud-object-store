"""SQLite metadata store for the controller.

One shared connection in WAL mode, guarded by a lock, for short queries. Whole-table scans
(maintenance, status) go through scan(), which uses its own read-only connection so they
never hold up requests.
"""
import asyncio
import json
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

from . import config, metrics
from .journal import Journal
from .chunking import seq_of

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS objects (
    id             TEXT PRIMARY KEY,              -- uuid4
    name           TEXT NOT NULL,
    size           INTEGER NOT NULL DEFAULT 0,
    content_type   TEXT NOT NULL,
    checksum       TEXT,                          -- sha256 hex, see checksum_type
    checksum_type  TEXT NOT NULL DEFAULT 'full',  -- full: computed here over the whole object
                                                  -- client: whole object, declared by the uploader
                                                  -- composite: sha256 over the parts' sha256 digests
    etag           TEXT,
    num_chunks     INTEGER NOT NULL DEFAULT 0,
    status         TEXT NOT NULL CHECK (status IN ('pending', 'uploading', 'complete', 'deleting')),
    created_at     TEXT NOT NULL,                 -- ISO 8601 UTC
    modified_at    TEXT NOT NULL,
    touched        REAL NOT NULL,                 -- unix time of the last upload activity
    owner          TEXT,
    bucket         TEXT REFERENCES buckets(name), -- NULL for objects made with the native API
    key            TEXT,
    data_key       BLOB,                          -- wrapped with the master key; NULL = not encrypted
    next_seq       INTEGER NOT NULL DEFAULT 0,
    storage_class  TEXT NOT NULL DEFAULT 'replicated' CHECK (storage_class IN ('replicated', 'erasure')),
    pinned         INTEGER NOT NULL DEFAULT 0,    -- 1: the class was chosen by the user, never change it
    heat           REAL NOT NULL DEFAULT 0,       -- recent reads, halved every HOT_WINDOW
    heat_at        REAL NOT NULL DEFAULT 0        -- unix time of the last read
);
CREATE INDEX IF NOT EXISTS idx_objects_created ON objects(created_at);
CREATE INDEX IF NOT EXISTS idx_objects_owner ON objects(owner);
CREATE INDEX IF NOT EXISTS idx_objects_status ON objects(status) WHERE status <> 'complete';
CREATE INDEX IF NOT EXISTS idx_objects_tier ON objects(storage_class, touched) WHERE status = 'complete' AND pinned = 0;
CREATE UNIQUE INDEX IF NOT EXISTS idx_objects_key ON objects(bucket, key) WHERE status = 'complete' AND bucket IS NOT NULL;

CREATE TABLE IF NOT EXISTS custom_metadata (
    object_id  TEXT NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    key        TEXT NOT NULL,
    value      TEXT,
    PRIMARY KEY (object_id, key)
);

CREATE TABLE IF NOT EXISTS parts (                -- parts of resumable (multipart) uploads
    object_id  TEXT NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    part       INTEGER NOT NULL,
    size       INTEGER NOT NULL,
    sha256     TEXT NOT NULL,
    md5        TEXT NOT NULL,
    stored_at  TEXT NOT NULL,
    PRIMARY KEY (object_id, part)
);

CREATE TABLE IF NOT EXISTS chunks (
    id         TEXT PRIMARY KEY,                  -- "<object_id>-<seq:08d>"
    object_id  TEXT NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    part       INTEGER NOT NULL,                  -- 0 unless uploaded in parts
    idx        INTEGER NOT NULL,                  -- position inside the part; negative for parity chunks
    size       INTEGER NOT NULL,                  -- bytes of object data (before encryption); 0 for parity
    stored     INTEGER NOT NULL,                  -- bytes on disk
    checksum   TEXT NOT NULL,                     -- sha256 of the bytes as stored; the authority for integrity
    -- Erasure coding: k data chunks (shard 0..k-1) and their parity chunks (shard k..) form a stripe.
    -- Each has one copy; any k of them restore the others. NULL for replicated chunks.
    stripe     INTEGER,                           -- unique inside the object
    shard      INTEGER,
    k          INTEGER,
    UNIQUE (object_id, part, idx)
);

CREATE TABLE IF NOT EXISTS replicas (
    chunk_id   TEXT NOT NULL REFERENCES chunks(id) ON DELETE CASCADE,
    worker_id  TEXT NOT NULL,
    state      TEXT NOT NULL CHECK (state IN ('ok', 'corrupt')),
    added_at   REAL NOT NULL,                     -- unix time; protects new copies from older listings
    PRIMARY KEY (chunk_id, worker_id)
);
CREATE INDEX IF NOT EXISTS idx_replicas_worker ON replicas(worker_id, chunk_id, state);

CREATE TABLE IF NOT EXISTS tombstones (           -- deleted objects: leftover copies may be destroyed
    object_id  TEXT PRIMARY KEY,
    ts         REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS workers (
    id               TEXT PRIMARY KEY,
    url              TEXT NOT NULL,
    rack             TEXT NOT NULL DEFAULT '',
    status           TEXT NOT NULL CHECK (status IN ('alive', 'dead')),
    last_heartbeat   REAL NOT NULL,
    registered_at    TEXT NOT NULL,
    reported_chunks  INTEGER,
    disk_free        INTEGER,
    capacity         INTEGER
);

CREATE TABLE IF NOT EXISTS users (
    username       TEXT PRIMARY KEY,
    password_hash  TEXT NOT NULL,                 -- bcrypt
    role           TEXT NOT NULL CHECK (role IN ('admin', 'user')),
    updated_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS s3_keys (
    access_key  TEXT PRIMARY KEY,
    secret      BLOB NOT NULL,                    -- wrapped with the master key (signatures need the plain secret)
    username    TEXT NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS buckets (
    name        TEXT PRIMARY KEY,
    owner       TEXT,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    ts       TEXT NOT NULL,
    type     TEXT NOT NULL,
    message  TEXT NOT NULL
);
"""

_conn: sqlite3.Connection | None = None
journal: Journal | None = None  # set when there are several controllers: every change goes through it
_path = ""
_lock = threading.RLock()


class Conflict(Exception):
    """The row was not in the expected state any more."""


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def iso_from_unix(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="milliseconds")


class OtherCluster(Exception):
    """Another controller's database belongs to a different cluster than this one's."""


def init(path: str | None = None) -> None:
    open_(path)
    bootstrap()


def bootstrap() -> None:
    """What a database needs before its first use. With several controllers, only the leader does this."""
    global _opened
    _opened = time.monotonic()  # the workers get a full timeout to report to this controller
    execute("INSERT OR IGNORE INTO settings VALUES ('cluster_id', ?)", (str(uuid.uuid4()),))


def open_(path: str | None = None, shared: bool = False) -> None:
    global _conn, _path, journal
    _heard.clear()
    _reported.clear()
    _saved.clear()
    _path = path or config.DB_PATH
    os.makedirs(os.path.dirname(_path) or ".", exist_ok=True)
    _conn = sqlite3.connect(_path, check_same_thread=False, isolation_level=None)
    _conn.row_factory = sqlite3.Row
    _conn.execute("PRAGMA journal_mode=WAL")
    _conn.execute("PRAGMA foreign_keys=ON")
    _conn.execute("PRAGMA synchronous=FULL")  # an upload that was confirmed must survive a power cut
    _conn.executescript(SCHEMA)
    journal = Journal(_conn, _lock) if shared else None
    if journal and journal.last[0] == 0 and query_one("SELECT 1 FROM settings"):
        journal.adopt()


def copy_to(path: str) -> None:
    """A consistent copy of the database while it is in use."""
    src, dst = sqlite3.connect(_path), sqlite3.connect(path)
    try:
        src.backup(dst)
    finally:
        src.close()
        dst.close()


def replace_with(path: str) -> None:
    """Take over another controller's database."""
    global _conn
    other = sqlite3.connect(path)
    try:
        theirs = other.execute("SELECT value FROM settings WHERE key = 'cluster_id'").fetchone()
    finally:
        other.close()
    ours = query_one("SELECT value FROM settings WHERE key = 'cluster_id'")
    if ours and theirs and ours["value"] != theirs[0]:
        raise OtherCluster(f"this controller's database belongs to cluster {ours['value']}, the leader's to {theirs[0]}. "
                           "Nothing was replaced. Erase this controller's data if it is really meant to join")
    with _lock:
        _conn.close()
        for end in ("-wal", "-shm"):
            if os.path.exists(_path + end):
                os.remove(_path + end)
        os.replace(path, _path)
        keep = journal
        open_(_path)
        keep.reopen(_conn)
        globals()["journal"] = keep


def ready() -> bool:
    return _conn is not None


def close() -> None:
    global _conn, journal
    journal = None
    if _conn is not None:
        _conn.close()
        _conn = None


@contextmanager
def tx():
    """Run several statements as one transaction."""
    if journal is not None:
        with journal.write() as c:
            yield c
        return
    with _lock:
        _conn.execute("BEGIN IMMEDIATE")
        try:
            yield _conn
        except BaseException:
            _conn.execute("ROLLBACK")
            raise
        _conn.execute("COMMIT")


def _changes(sql: str) -> bool:
    return journal is not None and sql.lstrip()[:6].upper() not in ("SELECT", "PRAGMA")


def query(sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    if _changes(sql):
        with tx() as c:
            return c.execute(sql, params).fetchall()
    with _lock:
        return _conn.execute(sql, params).fetchall()


def query_one(sql: str, params: tuple = ()) -> sqlite3.Row | None:
    if _changes(sql):
        return next(iter(query(sql, params)), None)
    with _lock:
        return _conn.execute(sql, params).fetchone()


def execute(sql: str, params: tuple = ()) -> int:
    if _changes(sql):
        with tx() as c:
            return c.execute(sql, params).rowcount
    with _lock:
        return _conn.execute(sql, params).rowcount


def scan_sync(sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    c = sqlite3.connect(_path, isolation_level=None)
    try:
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA query_only=ON")
        return c.execute(sql, params).fetchall()
    finally:
        c.close()


async def scan(sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    """A slow read, on its own connection and thread."""
    return await asyncio.to_thread(scan_sync, sql, params)


def cluster_id() -> str:
    return query_one("SELECT value FROM settings WHERE key = 'cluster_id'")["value"]


# ---- Events ----

def add_event(type_: str, message: str) -> None:
    metrics.EVENTS.labels(type_).inc()
    execute("INSERT INTO events (ts, type, message) VALUES (?, ?, ?)", (now_iso(), type_, message))


def list_events(limit: int = 50) -> list[dict]:
    return [dict(r) for r in query("SELECT ts, type, message FROM events ORDER BY id DESC LIMIT ?", (limit,))]


def expire() -> None:
    """Drop old events and tombstones."""
    execute("DELETE FROM events WHERE id <= (SELECT MAX(id) FROM events) - ?", (config.MAX_EVENTS,))
    execute("DELETE FROM tombstones WHERE ts < ?", (time.time() - config.TOMBSTONE_TTL,))


# ---- Workers ----

# When each worker was last heard from, on the monotonic clock. The wall clock can jump (time
# synchronisation, a computer that slept), and a jump must not look like silence.
_heard: dict[str, float] = {}
_opened = time.monotonic()
# What the last heartbeat of each worker said. Written to the database only once a minute, because
# every change costs a disk write, or a round trip to the other controllers.
_reported: dict[str, dict] = {}
_saved: dict[str, float] = {}
SAVE_REPORTS = 60.0


def _fresh(rows) -> list[dict]:
    return [dict(w) | _reported.get(w["id"], {}) for w in rows]


def silence(worker_id: str) -> float:
    """Seconds since a worker was last heard from, or since this process started if it was not yet."""
    return time.monotonic() - _heard.get(worker_id, _opened)


def upsert_worker(worker_id: str, url: str, rack: str = "", capacity: int | None = None,
                  disk_free: int | None = None) -> str | None:
    """Mark a worker alive. Returns its previous status, or None if new.

    Raises Conflict if another machine with the same id is alive: two workers sharing an id
    would each be sent only half of the chunks recorded for it.
    """
    now = time.time()
    with tx() as c:
        row = c.execute("SELECT status, url FROM workers WHERE id = ?", (worker_id,)).fetchone()
        if row is not None and row["status"] == "alive" and row["url"] != url:
            raise Conflict(f"{worker_id} is already registered and alive at {row['url']}")
        c.execute(
            "INSERT INTO workers (id, url, rack, status, last_heartbeat, registered_at, capacity, disk_free)"
            " VALUES (?, ?, ?, 'alive', ?, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET url = excluded.url,"
            " rack = excluded.rack, status = 'alive', last_heartbeat = excluded.last_heartbeat,"
            " registered_at = excluded.registered_at, capacity = excluded.capacity, disk_free = excluded.disk_free",
            (worker_id, url, rack, now, now_iso(), capacity, disk_free),
        )
        _heard[worker_id] = _saved[worker_id] = time.monotonic()
        _reported.pop(worker_id, None)
        return row["status"] if row else None


def record_heartbeat(worker_id: str, chunk_count: int | None, disk_free: int | None, capacity: int | None) -> bool:
    """Returns False if the worker is unknown or dead."""
    w = query_one("SELECT status FROM workers WHERE id = ?", (worker_id,))
    if w is None or w["status"] != "alive":
        return False
    now = _heard[worker_id] = time.monotonic()
    report = {"last_heartbeat": time.time(), "reported_chunks": chunk_count, "disk_free": disk_free, "capacity": capacity}
    first = worker_id not in _reported
    _reported[worker_id] = report
    if first or now - _saved.get(worker_id, -1e9) > SAVE_REPORTS:
        _saved[worker_id] = now
        execute("UPDATE workers SET last_heartbeat = ?, reported_chunks = ?, disk_free = ?, capacity = ? WHERE id = ?",
                (*report.values(), worker_id))
    return True


def get_worker(worker_id: str) -> sqlite3.Row | None:
    return query_one("SELECT * FROM workers WHERE id = ?", (worker_id,))


def list_workers() -> list[dict]:
    return _fresh(query("SELECT * FROM workers ORDER BY id"))


def alive_workers() -> list[dict]:
    return _fresh(query("SELECT * FROM workers WHERE status = 'alive' ORDER BY id"))


def mark_worker_dead(worker_id: str) -> bool:
    """Mark an alive worker dead. True if it changed."""
    changed = execute("UPDATE workers SET status = 'dead' WHERE id = ? AND status = 'alive'", (worker_id,)) == 1
    _bad_news()
    return changed


def forget_worker(worker_id: str) -> int | None:
    """Remove a dead worker for good, with its copy records. Returns how many, or None if not dead."""
    with tx() as c:
        if c.execute("DELETE FROM workers WHERE id = ? AND status = 'dead'", (worker_id,)).rowcount == 0:
            return None
        return c.execute("DELETE FROM replicas WHERE worker_id = ?", (worker_id,)).rowcount


# ---- Objects ----

def create_object(object_id: str, name: str, content_type: str, custom: dict[str, str], owner: str | None,
                  status: str, data_key: bytes | None, bucket: str | None = None, key: str | None = None,
                  storage_class: str = "replicated", pinned: bool = False) -> None:
    """Insert the row before any chunk is written, so reconciliation never mistakes the chunks for orphans."""
    now = now_iso()
    with tx() as c:
        c.execute(
            "INSERT INTO objects (id, name, content_type, status, created_at, modified_at, touched, owner, bucket, key, data_key,"
            " storage_class, pinned) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (object_id, name, content_type, status, now, now, time.time(), owner, bucket, key, data_key, storage_class, pinned),
        )
        c.executemany("INSERT INTO custom_metadata (object_id, key, value) VALUES (?, ?, ?)",
                      [(object_id, k, v) for k, v in custom.items()])


def next_seq(object_id: str) -> int:
    """Reserve the next chunk number of an object."""
    row = query_one("UPDATE objects SET next_seq = next_seq + 1, touched = CASE status WHEN 'complete' THEN touched ELSE ? END"
                    " WHERE id = ? AND status <> 'deleting' RETURNING next_seq - 1 AS seq", (time.time(), object_id))
    if row is None:
        raise Conflict("the upload was aborted")
    return row["seq"]


def _insert_chunks(c: sqlite3.Connection, object_id: str, part: int, chunks: list) -> None:
    now = time.time()
    rows, position = [], 0
    for ch in chunks:
        if ch.is_parity:
            idx = -1 - seq_of(ch.id)
        else:
            idx, position = position, position + 1
        rows.append((ch.id, object_id, part, idx, ch.size, ch.stored, ch.checksum, ch.stripe, ch.shard, ch.k))
    c.executemany("INSERT INTO chunks (id, object_id, part, idx, size, stored, checksum, stripe, shard, k)"
                  " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    c.executemany("INSERT INTO replicas (chunk_id, worker_id, state, added_at) VALUES (?, ?, 'ok', ?)",
                  [(ch.id, w, now) for ch in chunks for w in ch.workers])


def _complete(c: sqlite3.Connection, object_id: str, from_status: str, **cols) -> str | None:
    """Make an object visible. If it replaces another object under the same key, that one moves to
    'deleting' in the same transaction; its id is returned."""
    obj = c.execute("SELECT bucket, key FROM objects WHERE id = ? AND status = ?", (object_id, from_status)).fetchone()
    if obj is None:
        raise Conflict("the upload was aborted")
    old = None
    if obj["bucket"] is not None:
        row = c.execute("UPDATE objects SET status = 'deleting' WHERE bucket = ? AND key = ? AND status = 'complete'"
                        " RETURNING id", (obj["bucket"], obj["key"])).fetchone()
        old = row["id"] if row else None
    now = now_iso()
    cols |= {"status": "complete", "created_at": now, "modified_at": now}
    c.execute(f"UPDATE objects SET {', '.join(f'{k} = ?' for k in cols)} WHERE id = ?", (*cols.values(), object_id))
    return old


def finish_object(object_id: str, stored, etag: str) -> str | None:
    """Record the chunks of a single-request upload and make the object visible, in one transaction."""
    with tx() as c:
        _insert_chunks(c, object_id, 0, stored.chunks)
        return _complete(c, object_id, "pending", size=stored.size, checksum=stored.sha256, checksum_type="full",
                         etag=etag, num_chunks=sum(not ch.is_parity for ch in stored.chunks))


def save_part(object_id: str, part: int, stored) -> list[dict]:
    """Record an uploaded part, replacing an earlier upload of it. Returns the replaced copies."""
    with tx() as c:
        if c.execute("UPDATE objects SET touched = ? WHERE id = ? AND status = 'uploading'",
                     (time.time(), object_id)).rowcount == 0:
            raise Conflict("the upload was completed or aborted")
        old = _drop_part(c, object_id, part)
        c.execute("INSERT INTO parts (object_id, part, size, sha256, md5, stored_at) VALUES (?, ?, ?, ?, ?, ?)",
                  (object_id, part, stored.size, stored.sha256, stored.md5, now_iso()))
        _insert_chunks(c, object_id, part, stored.chunks)
        return old


def _drop_part(c: sqlite3.Connection, object_id: str, part: int) -> list[dict]:
    copies = [dict(r) for r in c.execute(
        "SELECT r.chunk_id, w.url FROM chunks c JOIN replicas r ON r.chunk_id = c.id JOIN workers w ON w.id = r.worker_id"
        " WHERE c.object_id = ? AND c.part = ?", (object_id, part))]
    c.execute("DELETE FROM chunks WHERE object_id = ? AND part = ?", (object_id, part))
    c.execute("DELETE FROM parts WHERE object_id = ? AND part = ?", (object_id, part))
    return copies


def list_parts(object_id: str) -> list[sqlite3.Row]:
    return query("SELECT * FROM parts WHERE object_id = ? ORDER BY part", (object_id,))


def finish_parts(object_id: str, keep: list[int], checksum: str, checksum_type: str, etag: str) -> tuple[str | None, list[dict]]:
    """Assemble an object from its parts. Returns (id of the object it replaced, copies of parts left out)."""
    with tx() as c:
        parts = {r["part"]: r["size"] for r in c.execute("SELECT part, size FROM parts WHERE object_id = ?", (object_id,))}
        if set(keep) - parts.keys():
            raise Conflict("a part disappeared while the upload was being completed")
        dropped = [copy for p in parts.keys() - set(keep) for copy in _drop_part(c, object_id, p)]
        n = c.execute("SELECT COUNT(*) FROM chunks WHERE object_id = ? AND idx >= 0", (object_id,)).fetchone()[0]
        old = _complete(c, object_id, "uploading", size=sum(parts[p] for p in keep), checksum=checksum,
                        checksum_type=checksum_type, etag=etag, num_chunks=n)
        c.execute("DELETE FROM parts WHERE object_id = ?", (object_id,))
        return old, dropped


def mark_deleting(object_id: str, *from_status: str) -> bool:
    """Move an object to 'deleting'. False if it was not in one of the given states."""
    marks = ",".join("?" * len(from_status))
    return execute(f"UPDATE objects SET status = 'deleting' WHERE id = ? AND status IN ({marks})",
                   (object_id, *from_status)) == 1


def delete_object_row(object_id: str) -> None:
    """Delete an object with everything that belongs to it, and remember that it was deleted on purpose."""
    with tx() as c:
        c.execute("INSERT OR REPLACE INTO tombstones VALUES (?, ?)", (object_id, time.time()))
        c.execute("DELETE FROM objects WHERE id = ?", (object_id,))


def get_object(object_id: str) -> sqlite3.Row | None:
    return query_one("SELECT * FROM objects WHERE id = ?", (object_id,))


def get_by_key(bucket: str, key: str) -> sqlite3.Row | None:
    return query_one("SELECT * FROM objects WHERE bucket = ? AND key = ? AND status = 'complete'", (bucket, key))


def objects_with_status(status: str) -> list[sqlite3.Row]:
    return query("SELECT * FROM objects WHERE status = ?", (status,))


def list_uploads(owner: str | None, bucket: str | None = None) -> list[sqlite3.Row]:
    return query("SELECT * FROM objects WHERE status = 'uploading' AND (?1 IS NULL OR owner = ?1)"
                 " AND (?2 IS NULL OR bucket = ?2) ORDER BY created_at", (owner, bucket))


def list_complete_objects(limit: int, offset: int, owner: str | None = None) -> tuple[list[sqlite3.Row], int]:
    """Complete objects, newest first. With owner, only that user's objects."""
    where, params = "status = 'complete'", ()
    if owner is not None:
        where, params = "status = 'complete' AND owner = ?", (owner,)
    rows = query(f"SELECT id, name, size, content_type, created_at, owner, bucket, storage_class FROM objects WHERE {where}"
                 " ORDER BY created_at DESC, id LIMIT ? OFFSET ?", (*params, limit, offset))
    return rows, query_one(f"SELECT COUNT(*) AS n FROM objects WHERE {where}", params)["n"]


# ---- Chunks ----

_CHUNK_COLS = """
    SELECT c.id, c.object_id, c.size, c.stored, c.checksum, c.stripe, c.shard, c.k, o.status AS object_status,
           r.worker_id, r.state, r.added_at, w.status AS worker_status, w.url AS worker_url, w.rack
    FROM chunks c JOIN objects o ON o.id = c.object_id
    LEFT JOIN replicas r ON r.chunk_id = c.id
    LEFT JOIN workers w ON w.id = r.worker_id
"""


def _group(rows: list[sqlite3.Row]) -> list[dict]:
    chunks: dict[str, dict] = {}
    for r in rows:
        ch = chunks.setdefault(r["id"], {k: r[k] for k in ("id", "object_id", "size", "stored", "checksum", "stripe", "shard", "k", "object_status")}
                               | {"seq": seq_of(r["id"]), "replicas": []})
        if r["worker_id"] is not None:
            ch["replicas"].append({"worker_id": r["worker_id"], "state": r["state"], "rack": r["rack"] or "", "added_at": r["added_at"],
                                   "worker_status": r["worker_status"] or "unknown", "worker_url": r["worker_url"]})
    return list(chunks.values())


def object_chunks(object_id: str) -> list[dict]:
    """Data chunks of an object in order, then its parity chunks, each with its replicas."""
    return _group(query(_CHUNK_COLS + " WHERE c.object_id = ? ORDER BY c.idx < 0, c.part, c.idx, r.worker_id", (object_id,)))


def is_parity(chunk: dict) -> bool:
    return chunk["stripe"] is not None and chunk["shard"] >= chunk["k"]


def stripe_chunks(object_id: str, stripe: int) -> list[dict]:
    return _group(query(_CHUNK_COLS + " WHERE c.object_id = ? AND c.stripe = ? ORDER BY c.shard, r.worker_id", (object_id, stripe)))


def make_stripe(object_id: str, data: list[tuple[str, str]], parity: list, drop: list[tuple[str, str]], last: bool) -> bool:
    """Turn replicated chunks into an erasure-coded stripe, in one transaction. data is [(chunk id, worker
    that keeps it)], drop the copies that are no longer needed. False if something changed meanwhile."""
    with tx() as c:
        for cid, w in data:
            if c.execute("SELECT 1 FROM replicas r JOIN chunks c ON c.id = r.chunk_id JOIN objects o ON o.id = c.object_id"
                         " WHERE r.chunk_id = ? AND r.worker_id = ? AND r.state = 'ok' AND c.stripe IS NULL"
                         " AND o.status = 'complete'", (cid, w)).fetchone() is None:
                return False
        c.executemany("UPDATE chunks SET stripe = ?, shard = ?, k = ? WHERE id = ?",
                      [(parity[0].stripe, i, len(data), cid) for i, (cid, _) in enumerate(data)])
        part = c.execute("SELECT part FROM chunks WHERE id = ?", (data[0][0],)).fetchone()["part"]
        _insert_chunks(c, object_id, part, parity)
        c.executemany("DELETE FROM replicas WHERE chunk_id = ? AND worker_id = ?", drop)
        if last:
            c.execute("UPDATE objects SET storage_class = 'erasure' WHERE id = ?", (object_id,))
        return True


def dissolve_stripes(object_id: str) -> list[dict]:
    """Make an object replicated again: repair will add the second copies. Returns the parity copies to delete."""
    with tx() as c:
        copies = [dict(r) for r in c.execute(
            "SELECT r.chunk_id, w.url FROM chunks c JOIN replicas r ON r.chunk_id = c.id JOIN workers w ON w.id = r.worker_id"
            " WHERE c.object_id = ? AND c.idx < 0", (object_id,))]
        c.execute("DELETE FROM chunks WHERE object_id = ? AND idx < 0", (object_id,))
        c.execute("UPDATE chunks SET stripe = NULL, shard = NULL, k = NULL WHERE object_id = ?", (object_id,))
        c.execute("UPDATE objects SET storage_class = 'replicated' WHERE id = ?", (object_id,))
        return copies


# ---- Storage class ----

def add_reads(reads: dict[str, float]) -> None:
    """Add to the heat of objects, after cooling it for the time since their last read."""
    now = time.time()
    with tx() as c:
        for object_id, n in reads.items():
            r = c.execute("SELECT heat, heat_at FROM objects WHERE id = ?", (object_id,)).fetchone()
            if r is not None:
                c.execute("UPDATE objects SET heat = ?, heat_at = ? WHERE id = ?",
                          (r["heat"] * 0.5 ** ((now - r["heat_at"]) / config.HOT_WINDOW) + n, now, object_id))


def cold_objects(limit: int) -> list[sqlite3.Row]:
    cutoff = time.time() - config.COLD_AFTER
    return query("SELECT * FROM objects WHERE status = 'complete' AND pinned = 0 AND storage_class = 'replicated'"
                 " AND touched < ?1 AND heat_at < ?1 AND size >= ?2 ORDER BY touched LIMIT ?3", (cutoff, config.TIER_MIN_SIZE, limit))


def hot_objects(limit: int) -> list[sqlite3.Row]:
    now, enough = time.time(), config.HOT_READS - 0.5  # reads cool down a little before they are counted
    return [o for o in query("SELECT * FROM objects WHERE status = 'complete' AND pinned = 0 AND storage_class = 'erasure'"
                             " AND heat >= ? ORDER BY heat DESC LIMIT ?", (enough, limit))
            if o["heat"] * 0.5 ** ((now - o["heat_at"]) / config.HOT_WINDOW) >= enough]


def pin(object_id: str, pinned: bool) -> None:
    execute("UPDATE objects SET pinned = ? WHERE id = ?", (pinned, object_id))


def get_chunks(ids: list[str]) -> dict[str, dict]:
    """The given chunks with their replicas, in one query."""
    return {c["id"]: c for c in _group(query(
        _CHUNK_COLS + " WHERE c.id IN (SELECT value FROM json_each(?)) ORDER BY c.id, r.worker_id", (json.dumps(ids),)))}


def object_states(ids: list[str]) -> dict[str, str]:
    """{object id: status} for known objects, with 'deleted' for tombstones. Unknown ids are absent."""
    j = json.dumps(ids)
    out = {r["object_id"]: "deleted" for r in query(
        "SELECT object_id FROM tombstones WHERE object_id IN (SELECT value FROM json_each(?))", (j,))}
    out.update({r["id"]: r["status"] for r in query(
        "SELECT id, status FROM objects WHERE id IN (SELECT value FROM json_each(?))", (j,))})
    return out


# ---- Replicas ----

def replicas_in_range(worker_id: str, after: str, upto: str | None, before: float) -> dict[str, str]:
    """{chunk id: state} of this worker's copies with after < id <= upto that were recorded before a time."""
    rows = query(
        "SELECT r.chunk_id, r.state FROM replicas r JOIN chunks c ON c.id = r.chunk_id JOIN objects o ON o.id = c.object_id"
        " WHERE r.worker_id = ?1 AND r.chunk_id > ?2 AND (?3 IS NULL OR r.chunk_id <= ?3) AND r.added_at < ?4"
        " AND o.status IN ('complete', 'uploading')", (worker_id, after, upto, before))
    return {r["chunk_id"]: r["state"] for r in rows}


def upsert_replica(chunk_id: str, worker_id: str, state: str) -> bool:
    """False if the chunk no longer exists (its object was deleted meanwhile)."""
    try:
        execute("INSERT INTO replicas (chunk_id, worker_id, state, added_at) VALUES (?, ?, ?, ?)"
                " ON CONFLICT (chunk_id, worker_id) DO UPDATE SET state = excluded.state",
                (chunk_id, worker_id, state, time.time()))
        return True
    except sqlite3.IntegrityError:
        return False


def _bad_news() -> None:
    """Something broke, and it is recorded: the next status request must not get an answer from before that."""
    global _news
    _news += 1


def mark_replica_corrupt(chunk_id: str, worker_id: str) -> None:
    execute("UPDATE replicas SET state = 'corrupt' WHERE chunk_id = ? AND worker_id = ?", (chunk_id, worker_id))
    _bad_news()


def delete_replica(chunk_id: str, worker_id: str) -> bool:
    return 1 == execute("DELETE FROM replicas WHERE chunk_id = ? AND worker_id = ?", (chunk_id, worker_id))


COUNTS_SQL = "SELECT worker_id, COUNT(*) AS n FROM replicas GROUP BY worker_id"

# Per chunk: how many copies are available (state 'ok' on an alive worker).
_AVAIL = """
    SELECT c.id, c.object_id, c.stripe, c.k, (SELECT COUNT(*) FROM replicas r JOIN workers w ON w.id = r.worker_id
                  WHERE r.chunk_id = c.id AND r.state = 'ok' AND w.status = 'alive') AS avail
    FROM chunks c JOIN objects o ON o.id = c.object_id AND o.status IN ('complete', 'uploading')
"""
# Parameters: the replication factor, and a JSON list of workers that may still come back soon.
OFF_TARGET_SQL = f"""
    SELECT *, EXISTS (SELECT 1 FROM replicas r WHERE r.chunk_id = id AND r.worker_id IN (SELECT value FROM json_each(?2))) AS resting
    FROM ({_AVAIL}) WHERE avail <> CASE WHEN stripe IS NULL THEN ?1 ELSE 1 END ORDER BY avail, id
"""
CORRUPT_SQL = """
    SELECT r.chunk_id, r.worker_id, w.url AS worker_url, c.object_id, c.stripe, c.k,
           (SELECT COUNT(*) FROM replicas g JOIN workers gw ON gw.id = g.worker_id
            WHERE g.chunk_id = r.chunk_id AND g.state = 'ok' AND gw.status = 'alive') AS avail
    FROM replicas r JOIN workers w ON w.id = r.worker_id AND w.status = 'alive' JOIN chunks c ON c.id = r.chunk_id
    WHERE r.state = 'corrupt'
"""


def available_copies_on(worker_id: str) -> int:
    return query_one("SELECT COUNT(*) AS n FROM replicas WHERE worker_id = ? AND state = 'ok'", (worker_id,))["n"]


_news = 0  # grows whenever _bad_news() is called
_summary: tuple[float, int, dict] = (float("-inf"), 0, {})  # monotonic time, _news then, the answer


def summary(max_age: float = 0.0) -> dict:
    """Cluster-wide counts for status and metrics. Slow on big clusters: call it from a thread."""
    global _summary
    if time.monotonic() - _summary[0] <= max_age and _summary[1] == _news:
        return _summary[2]
    started, news = time.monotonic(), _news
    c = sqlite3.connect(_path, isolation_level=None)
    try:
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA query_only=ON")
        c.execute("BEGIN")  # one snapshot: otherwise a worker could die between two of the counts
        s = _count(lambda sql: c.execute(sql).fetchall())
    finally:
        c.close()
    _summary = (started, news, s)
    return s


def _count(scan) -> dict:
    totals = scan("SELECT COUNT(*) AS n, COALESCE(SUM(size), 0) AS b FROM objects WHERE status = 'complete'")[0]
    # can_lose: how many more workers a chunk survives. -1 = it cannot be read now.
    chunks = {"healthy": 0, "under_replicated": 0, "unavailable": 0, "over_replicated": 0}
    can_lose: dict[int, int] = {}

    def tally(n: int, spare: int, target: int, extra: bool) -> None:
        can_lose[max(spare, -1)] = can_lose.get(max(spare, -1), 0) + n
        chunks["unavailable" if spare < 0 else "under_replicated" if spare < target else "over_replicated" if extra else "healthy"] += n

    rf = config.REPLICATION_FACTOR
    for r in scan(f"SELECT avail, COUNT(*) AS n FROM ({_AVAIL}) WHERE stripe IS NULL GROUP BY avail"):
        tally(r["n"], r["avail"] - 1, rf - 1, r["avail"] > rf)
    for r in scan(f"SELECT k, blocks, good, extra, COUNT(*) AS n FROM (SELECT k, COUNT(*) AS blocks, SUM(avail > 0) AS good,"
                       f" MAX(avail) > 1 AS extra FROM ({_AVAIL}) WHERE stripe IS NOT NULL GROUP BY object_id, stripe)"
                       " GROUP BY k, blocks, good, extra"):
        tally(r["n"] * r["k"], r["good"] - r["k"], r["blocks"] - r["k"], bool(r["extra"]))
    classes = {r["storage_class"]: {"objects": r["n"], "bytes": r["b"]} for r in scan(
        "SELECT storage_class, COUNT(*) AS n, SUM(size) AS b FROM objects WHERE status = 'complete' GROUP BY storage_class")}
    return {
        "objects": totals["n"], "bytes": totals["b"], "chunks": chunks, "can_lose": can_lose, "classes": classes,
        "stored_bytes": scan("SELECT COALESCE(SUM(c.stored), 0) AS b FROM replicas r JOIN chunks c ON c.id = r.chunk_id")[0]["b"],
        "corrupt": scan("SELECT COUNT(*) AS n FROM replicas WHERE state = 'corrupt'")[0]["n"],
        "copies": {r["worker_id"]: r["n"] for r in scan(
            "SELECT worker_id, COUNT(*) AS n FROM replicas WHERE state = 'ok' GROUP BY worker_id")},
        "workers": _fresh(scan("SELECT * FROM workers ORDER BY id")),
    }


# ---- Custom metadata ----

def get_custom_metadata(object_id: str) -> dict[str, str]:
    return {r["key"]: r["value"] for r in query(
        "SELECT key, value FROM custom_metadata WHERE object_id = ? ORDER BY key", (object_id,))}


class _TooManyKeys(Exception):
    pass


def update_custom_metadata(object_id: str, changes: dict[str, str | None], max_keys: int) -> bool:
    """Set each key, remove keys whose value is None. Returns False (and changes nothing) if there would be too many."""
    try:
        with tx() as c:
            for key, value in changes.items():
                if value is None:
                    c.execute("DELETE FROM custom_metadata WHERE object_id = ? AND key = ?", (object_id, key))
                else:
                    c.execute("INSERT INTO custom_metadata (object_id, key, value) VALUES (?, ?, ?)"
                              " ON CONFLICT (object_id, key) DO UPDATE SET value = excluded.value", (object_id, key, value))
            if c.execute("SELECT COUNT(*) FROM custom_metadata WHERE object_id = ?", (object_id,)).fetchone()[0] > max_keys:
                raise _TooManyKeys
            c.execute("UPDATE objects SET modified_at = ? WHERE id = ?", (now_iso(), object_id))
    except _TooManyKeys:
        return False
    return True


# ---- Users and S3 access keys ----

def upsert_user(username: str, password_hash: str, role: str) -> None:
    execute("INSERT INTO users (username, password_hash, role, updated_at) VALUES (?, ?, ?, ?)"
            " ON CONFLICT(username) DO UPDATE SET password_hash = excluded.password_hash,"
            " role = excluded.role, updated_at = excluded.updated_at", (username, password_hash, role, now_iso()))


def get_user(username: str) -> sqlite3.Row | None:
    return query_one("SELECT username, password_hash, role FROM users WHERE username = ?", (username,))


def add_s3_key(access_key: str, secret: bytes, username: str) -> None:
    execute("INSERT INTO s3_keys VALUES (?, ?, ?, ?)", (access_key, secret, username, now_iso()))


def get_s3_key(access_key: str) -> sqlite3.Row | None:
    return query_one("SELECT k.access_key, k.secret, u.username, u.role FROM s3_keys k"
                     " JOIN users u ON u.username = k.username WHERE k.access_key = ?", (access_key,))


def list_s3_keys(username: str) -> list[sqlite3.Row]:
    return query("SELECT access_key, created_at FROM s3_keys WHERE username = ? ORDER BY created_at", (username,))


def delete_s3_key(access_key: str, username: str) -> bool:
    return execute("DELETE FROM s3_keys WHERE access_key = ? AND username = ?", (access_key, username)) == 1


# ---- Buckets ----

def create_bucket(name: str, owner: str | None) -> bool:
    return execute("INSERT OR IGNORE INTO buckets VALUES (?, ?, ?)", (name, owner, now_iso())) == 1


def get_bucket(name: str) -> sqlite3.Row | None:
    return query_one("SELECT * FROM buckets WHERE name = ?", (name,))


def list_buckets(owner: str | None) -> list[sqlite3.Row]:
    return query("SELECT * FROM buckets WHERE ?1 IS NULL OR owner = ?1 ORDER BY name", (owner,))


def delete_bucket(name: str) -> bool:
    """False if the bucket still has objects or unfinished uploads."""
    try:
        execute("DELETE FROM buckets WHERE name = ?", (name,))
        return True
    except sqlite3.IntegrityError:
        return False


def list_keys(bucket: str, prefix: str, after: str, delimiter: str, limit: int) -> tuple[list, list[str], str | None]:
    """One page of a bucket listing: (objects, common prefixes, marker for the next page or None).

    Keys that share a common prefix are skipped with one index seek, not read one by one.
    """
    objects, prefixes = [], []
    top = "\U0010ffff"
    cursor = max(after, prefix)
    inclusive = cursor == prefix and after != prefix
    last = None
    while True:
        rows = query(f"SELECT * FROM objects WHERE bucket = ? AND key {'>=' if inclusive else '>'} ? AND key <= ?"
                     " AND status = 'complete' ORDER BY key LIMIT ?", (bucket, cursor, prefix + top, limit + 1))
        if not rows:
            return objects, prefixes, None
        for r in rows:
            inclusive = False
            if len(objects) + len(prefixes) >= limit:
                return objects, prefixes, last
            cut = r["key"].find(delimiter, len(prefix)) if delimiter else -1
            if cut >= 0:
                prefixes.append(r["key"][: cut + len(delimiter)])
                cursor = last = prefixes[-1] + top
                break
            objects.append(r)
            cursor = last = r["key"]
