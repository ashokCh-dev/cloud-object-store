"""SQLite metadata store for the controller (docs/DESIGN.md, Database).

One shared connection in WAL mode, guarded by a lock. Queries are short, so
calling these functions straight from async handlers is acceptable.
"""
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from . import config

SCHEMA = """
CREATE TABLE IF NOT EXISTS objects (
    id            TEXT PRIMARY KEY,               -- uuid4
    name          TEXT NOT NULL,
    size          INTEGER NOT NULL DEFAULT 0,
    content_type  TEXT NOT NULL,
    checksum      TEXT,                           -- sha256 hex of the whole object
    num_chunks    INTEGER NOT NULL DEFAULT 0,
    status        TEXT NOT NULL CHECK (status IN ('pending', 'complete', 'deleting')),
    created_at    TEXT NOT NULL,                  -- ISO 8601 UTC
    modified_at   TEXT NOT NULL,
    owner         TEXT                            -- username of the uploader; NULL when auth is off
);
CREATE INDEX IF NOT EXISTS idx_objects_created ON objects(created_at);

CREATE TABLE IF NOT EXISTS custom_metadata (
    object_id  TEXT NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    key        TEXT NOT NULL,
    value      TEXT,
    PRIMARY KEY (object_id, key)
);

CREATE TABLE IF NOT EXISTS chunks (
    id         TEXT PRIMARY KEY,                  -- "<object_id>-<idx:05d>"
    object_id  TEXT NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    idx        INTEGER NOT NULL,
    size       INTEGER NOT NULL,
    checksum   TEXT NOT NULL,                     -- sha256 hex; the authority for integrity
    UNIQUE (object_id, idx)
);

CREATE TABLE IF NOT EXISTS replicas (
    chunk_id   TEXT NOT NULL REFERENCES chunks(id) ON DELETE CASCADE,
    worker_id  TEXT NOT NULL,
    state      TEXT NOT NULL CHECK (state IN ('ok', 'corrupt')),
    PRIMARY KEY (chunk_id, worker_id)
);
CREATE INDEX IF NOT EXISTS idx_replicas_worker ON replicas(worker_id);

CREATE TABLE IF NOT EXISTS workers (
    id               TEXT PRIMARY KEY,
    url              TEXT NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('alive', 'dead')),
    last_heartbeat   REAL NOT NULL,               -- unix time
    registered_at    TEXT NOT NULL,
    reported_chunks  INTEGER,                     -- chunk count from the last heartbeat
    disk_free        INTEGER                      -- bytes, from the last heartbeat
);

CREATE TABLE IF NOT EXISTS users (
    username       TEXT PRIMARY KEY,
    password_hash  TEXT NOT NULL,                 -- bcrypt
    role           TEXT NOT NULL CHECK (role IN ('admin', 'user')),
    updated_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    ts       TEXT NOT NULL,
    type     TEXT NOT NULL,
    message  TEXT NOT NULL
);
"""

_conn: sqlite3.Connection | None = None
_lock = threading.RLock()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def iso_from_unix(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="milliseconds")


def init(path: str | None = None) -> None:
    global _conn
    path = path or config.DB_PATH
    if path != ":memory:":
        os.makedirs(os.path.dirname(path), exist_ok=True)
    _conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
    _conn.row_factory = sqlite3.Row
    _conn.execute("PRAGMA journal_mode=WAL")
    _conn.execute("PRAGMA foreign_keys=ON")
    _conn.execute("PRAGMA synchronous=NORMAL")
    _conn.executescript(SCHEMA)
    # Databases created before ownership existed: add the column (existing objects get no owner,
    # so only an admin can see them).
    if "owner" not in {r["name"] for r in _conn.execute("PRAGMA table_info(objects)")}:
        _conn.execute("ALTER TABLE objects ADD COLUMN owner TEXT")
    _conn.execute("CREATE INDEX IF NOT EXISTS idx_objects_owner ON objects(owner)")


def close() -> None:
    global _conn
    if _conn is not None:
        _conn.close()
        _conn = None


@contextmanager
def tx():
    """Run several statements as one transaction."""
    with _lock:
        _conn.execute("BEGIN IMMEDIATE")
        try:
            yield _conn
        except BaseException:
            _conn.execute("ROLLBACK")
            raise
        _conn.execute("COMMIT")


def query(sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    with _lock:
        return _conn.execute(sql, params).fetchall()


def query_one(sql: str, params: tuple = ()) -> sqlite3.Row | None:
    with _lock:
        return _conn.execute(sql, params).fetchone()


def execute(sql: str, params: tuple = ()) -> int:
    """Run one statement on its own; returns the number of rows changed."""
    with _lock:
        return _conn.execute(sql, params).rowcount


# ---- Events ----

def add_event(type_: str, message: str) -> None:
    execute("INSERT INTO events (ts, type, message) VALUES (?, ?, ?)", (now_iso(), type_, message))


def list_events(limit: int = 50) -> list[dict]:
    rows = query("SELECT ts, type, message FROM events ORDER BY id DESC LIMIT ?", (limit,))
    return [dict(r) for r in rows]


# ---- Workers ----

def upsert_worker(worker_id: str, url: str) -> str | None:
    """Mark a worker alive (insert or update). Returns its previous status, or None if new."""
    now = time.time()
    with tx() as c:
        row = c.execute("SELECT status FROM workers WHERE id = ?", (worker_id,)).fetchone()
        if row is None:
            c.execute(
                "INSERT INTO workers (id, url, status, last_heartbeat, registered_at) VALUES (?, ?, 'alive', ?, ?)",
                (worker_id, url, now, now_iso()),
            )
            return None
        c.execute(
            "UPDATE workers SET url = ?, status = 'alive', last_heartbeat = ?, registered_at = ? WHERE id = ?",
            (url, now, now_iso(), worker_id),
        )
        return row["status"]


def record_heartbeat(worker_id: str, chunk_count: int | None, disk_free: int | None) -> bool:
    """Update an alive worker's heartbeat. Returns False if the worker is unknown or dead."""
    changed = execute(
        "UPDATE workers SET last_heartbeat = ?, reported_chunks = ?, disk_free = ? WHERE id = ? AND status = 'alive'",
        (time.time(), chunk_count, disk_free, worker_id),
    )
    return changed == 1


def get_worker(worker_id: str) -> sqlite3.Row | None:
    return query_one("SELECT * FROM workers WHERE id = ?", (worker_id,))


def list_workers() -> list[sqlite3.Row]:
    return query("SELECT * FROM workers ORDER BY id")


def alive_workers() -> list[sqlite3.Row]:
    return query("SELECT * FROM workers WHERE status = 'alive' ORDER BY id")


# ---- Objects ----

def create_pending_object(
    object_id: str, name: str, content_type: str, custom: dict[str, str], owner: str | None = None
) -> None:
    """Insert the object row first (status 'pending') so reconciliation never treats its chunks as orphans."""
    now = now_iso()
    with tx() as c:
        c.execute(
            "INSERT INTO objects (id, name, size, content_type, num_chunks, status, created_at, modified_at, owner)"
            " VALUES (?, ?, 0, ?, 0, 'pending', ?, ?, ?)",
            (object_id, name, content_type, now, now, owner),
        )
        c.executemany(
            "INSERT INTO custom_metadata (object_id, key, value) VALUES (?, ?, ?)",
            [(object_id, k, v) for k, v in custom.items()],
        )


def add_chunk(object_id: str, chunk_id: str, idx: int, size: int, checksum: str, worker_ids: list[str]) -> None:
    with tx() as c:
        c.execute(
            "INSERT INTO chunks (id, object_id, idx, size, checksum) VALUES (?, ?, ?, ?, ?)",
            (chunk_id, object_id, idx, size, checksum),
        )
        c.executemany(
            "INSERT INTO replicas (chunk_id, worker_id, state) VALUES (?, ?, 'ok')",
            [(chunk_id, w) for w in worker_ids],
        )


def complete_object(object_id: str, size: int, checksum: str, num_chunks: int) -> None:
    execute(
        "UPDATE objects SET size = ?, checksum = ?, num_chunks = ?, status = 'complete' WHERE id = ?",
        (size, checksum, num_chunks, object_id),
    )


def delete_object_row(object_id: str) -> None:
    """Delete an object; chunks, replicas and custom metadata go with it (ON DELETE CASCADE)."""
    execute("DELETE FROM objects WHERE id = ?", (object_id,))


def get_object(object_id: str) -> sqlite3.Row | None:
    return query_one("SELECT * FROM objects WHERE id = ?", (object_id,))


def get_custom_metadata(object_id: str) -> dict[str, str]:
    rows = query("SELECT key, value FROM custom_metadata WHERE object_id = ? ORDER BY key", (object_id,))
    return {r["key"]: r["value"] for r in rows}


def get_chunks_with_replicas(object_id: str) -> list[dict]:
    """Chunks of an object in order, each with its replicas and the replica worker's status and url."""
    rows = query(
        """
        SELECT c.id, c.idx, c.size, c.checksum,
               r.worker_id, r.state, w.status AS worker_status, w.url AS worker_url
        FROM chunks c
        LEFT JOIN replicas r ON r.chunk_id = c.id
        LEFT JOIN workers w ON w.id = r.worker_id
        WHERE c.object_id = ?
        ORDER BY c.idx, r.worker_id
        """,
        (object_id,),
    )
    chunks: dict[str, dict] = {}
    for r in rows:
        ch = chunks.setdefault(
            r["id"], {"id": r["id"], "idx": r["idx"], "size": r["size"], "checksum": r["checksum"], "replicas": []}
        )
        if r["worker_id"] is not None:
            ch["replicas"].append(
                {
                    "worker_id": r["worker_id"],
                    "state": r["state"],
                    "worker_status": r["worker_status"] or "unknown",
                    "worker_url": r["worker_url"],
                }
            )
    return list(chunks.values())


def list_complete_objects(limit: int, offset: int, owner: str | None = None) -> tuple[list[sqlite3.Row], int]:
    """Complete objects, newest first. With owner, only that user's objects (None means all)."""
    where, params = "status = 'complete'", ()
    if owner is not None:
        where, params = "status = 'complete' AND owner = ?", (owner,)
    rows = query(
        f"SELECT id, name, size, content_type, created_at, owner FROM objects WHERE {where}"
        " ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
        (*params, limit, offset),
    )
    total = query_one(f"SELECT COUNT(*) AS n FROM objects WHERE {where}", params)["n"]
    return rows, total


# ---- Users ----

def upsert_user(username: str, password_hash: str, role: str) -> None:
    execute(
        "INSERT INTO users (username, password_hash, role, updated_at) VALUES (?, ?, ?, ?)"
        " ON CONFLICT(username) DO UPDATE SET password_hash = excluded.password_hash,"
        " role = excluded.role, updated_at = excluded.updated_at",
        (username, password_hash, role, now_iso()),
    )


def get_user(username: str) -> sqlite3.Row | None:
    return query_one("SELECT username, password_hash, role FROM users WHERE username = ?", (username,))


# ---- Replicas ----

def replica_counts() -> dict[str, int]:
    """Number of replica rows per worker (any state); used to balance placement."""
    return {r["worker_id"]: r["n"] for r in query("SELECT worker_id, COUNT(*) AS n FROM replicas GROUP BY worker_id")}


def mark_replica_corrupt(chunk_id: str, worker_id: str) -> None:
    execute("UPDATE replicas SET state = 'corrupt' WHERE chunk_id = ? AND worker_id = ?", (chunk_id, worker_id))


def delete_replica(chunk_id: str, worker_id: str) -> None:
    execute("DELETE FROM replicas WHERE chunk_id = ? AND worker_id = ?", (chunk_id, worker_id))


# ---- Metadata updates and deletion ----

class _TooManyKeys(Exception):
    pass


def update_custom_metadata(object_id: str, changes: dict[str, str | None], max_keys: int) -> bool:
    """Apply a PATCH: set each key, remove keys whose value is None, bump modified_at.

    Returns False (and changes nothing) if the result would have more than max_keys keys.
    """
    try:
        with tx() as c:
            for key, value in changes.items():
                if value is None:
                    c.execute("DELETE FROM custom_metadata WHERE object_id = ? AND key = ?", (object_id, key))
                else:
                    c.execute(
                        "INSERT INTO custom_metadata (object_id, key, value) VALUES (?, ?, ?)"
                        " ON CONFLICT (object_id, key) DO UPDATE SET value = excluded.value",
                        (object_id, key, value),
                    )
            n = c.execute("SELECT COUNT(*) FROM custom_metadata WHERE object_id = ?", (object_id,)).fetchone()[0]
            if n > max_keys:
                raise _TooManyKeys  # rolls the transaction back
            c.execute("UPDATE objects SET modified_at = ? WHERE id = ?", (now_iso(), object_id))
    except _TooManyKeys:
        return False
    return True


def mark_deleting(object_id: str) -> bool:
    """Move a complete object to 'deleting'. False if it was not 'complete' (unknown, pending or already deleting)."""
    return execute("UPDATE objects SET status = 'deleting' WHERE id = ? AND status = 'complete'", (object_id,)) == 1


# ---- Maintenance and status queries ----

# Per chunk of a complete object: how many copies are available (state 'ok' on an alive worker).
_AVAILABILITY_SQL = """
    SELECT c.id, c.idx, c.checksum, c.object_id,
           COALESCE(SUM(CASE WHEN r.state = 'ok' AND w.status = 'alive' THEN 1 ELSE 0 END), 0) AS avail
    FROM chunks c
    JOIN objects o ON o.id = c.object_id AND o.status = 'complete'
    LEFT JOIN replicas r ON r.chunk_id = c.id
    LEFT JOIN workers w ON w.id = r.worker_id
    GROUP BY c.id
"""


def chunks_with_availability(op: str, n: int) -> list[sqlite3.Row]:
    """Chunks of complete objects whose available-copy count compares to n with op ('<', '>', '=')."""
    assert op in ("<", ">", "=")
    return query(f"SELECT * FROM ({_AVAILABILITY_SQL}) WHERE avail {op} ? ORDER BY object_id, idx", (n,))


def availability_histogram() -> dict[int, int]:
    """{number of available copies: number of chunks} over chunks of complete objects."""
    return {r["avail"]: r["n"] for r in query(f"SELECT avail, COUNT(*) AS n FROM ({_AVAILABILITY_SQL}) GROUP BY avail")}


def get_chunk(chunk_id: str) -> dict | None:
    """One chunk with its replicas (same shape as get_chunks_with_replicas) and its object's status."""
    row = query_one("SELECT c.object_id, o.status FROM chunks c JOIN objects o ON o.id = c.object_id WHERE c.id = ?", (chunk_id,))
    if row is None:
        return None
    for chunk in get_chunks_with_replicas(row["object_id"]):
        if chunk["id"] == chunk_id:
            chunk["object_status"] = row["status"]
            return chunk
    return None


def replicas_on_worker(worker_id: str) -> dict[str, str]:
    """{chunk_id: state} for this worker's replicas of complete objects."""
    rows = query(
        "SELECT r.chunk_id, r.state FROM replicas r JOIN chunks c ON c.id = r.chunk_id"
        " JOIN objects o ON o.id = c.object_id AND o.status = 'complete' WHERE r.worker_id = ?",
        (worker_id,),
    )
    return {r["chunk_id"]: r["state"] for r in rows}


def upsert_replica(chunk_id: str, worker_id: str, state: str) -> bool:
    """Insert or update a replica row. False if the chunk no longer exists (object deleted meanwhile)."""
    try:
        execute(
            "INSERT INTO replicas (chunk_id, worker_id, state) VALUES (?, ?, ?)"
            " ON CONFLICT (chunk_id, worker_id) DO UPDATE SET state = excluded.state",
            (chunk_id, worker_id, state),
        )
        return True
    except sqlite3.IntegrityError:
        return False


def corrupt_replicas() -> list[sqlite3.Row]:
    """Corrupt replicas on alive workers, with how many available copies their chunk still has."""
    return query(
        f"""
        SELECT r.chunk_id, r.worker_id, w.url AS worker_url, a.avail
        FROM replicas r
        JOIN workers w ON w.id = r.worker_id AND w.status = 'alive'
        JOIN ({_AVAILABILITY_SQL}) a ON a.id = r.chunk_id
        WHERE r.state = 'corrupt'
        """
    )


def count_corrupt_replicas() -> int:
    return query_one("SELECT COUNT(*) AS n FROM replicas WHERE state = 'corrupt'")["n"]


def ok_copies_per_worker() -> dict[str, int]:
    rows = query("SELECT worker_id, COUNT(*) AS n FROM replicas WHERE state = 'ok' GROUP BY worker_id")
    return {r["worker_id"]: r["n"] for r in rows}


def available_copies_on(worker_id: str) -> int:
    """Copies on this worker that currently count toward replication."""
    return query_one(
        "SELECT COUNT(*) AS n FROM replicas r JOIN chunks c ON c.id = r.chunk_id"
        " JOIN objects o ON o.id = c.object_id AND o.status = 'complete'"
        " WHERE r.worker_id = ? AND r.state = 'ok'",
        (worker_id,),
    )["n"]


def mark_worker_dead(worker_id: str, cutoff: float) -> bool:
    """Mark an alive worker dead if its last heartbeat is older than cutoff. True if it changed."""
    return execute(
        "UPDATE workers SET status = 'dead' WHERE id = ? AND status = 'alive' AND last_heartbeat < ?",
        (worker_id, cutoff),
    ) == 1


def objects_with_status(status: str) -> list[sqlite3.Row]:
    return query("SELECT id, name FROM objects WHERE status = ?", (status,))


def count_complete_objects() -> int:
    return query_one("SELECT COUNT(*) AS n FROM objects WHERE status = 'complete'")["n"]
