"""The log of database changes that several controllers share, kept inside the database itself.

Each entry holds the statements of one transaction. The leader's transaction and its entry are
committed together, so the database always matches the log up to `applied`. Statements must give the
same result on every controller: times and random values are parameters, never SQL functions.
"""
import base64
import json
import sqlite3
import threading
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE IF NOT EXISTS raft_log (idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS raft_state (
    one INTEGER PRIMARY KEY CHECK (one = 1),
    applied INTEGER NOT NULL,       -- entries up to here are in the tables
    base INTEGER NOT NULL,          -- entries up to here were dropped from the log
    base_term INTEGER NOT NULL
);
INSERT OR IGNORE INTO raft_state VALUES (1, 0, 0, 0);
"""
KEEP = 5000  # entries kept for controllers that were away; one that missed more copies the database


def _pack(v):
    if isinstance(v, (bytes, bytearray, memoryview)):
        return {"b64": base64.b64encode(bytes(v)).decode()}
    raise TypeError(f"cannot replicate a {type(v).__name__}")


def _unpack(d: dict):
    return base64.b64decode(d["b64"])


class NotLeader(Exception):
    """Only the leading controller may change the database."""


class Recorder:
    """Stands in for the connection inside a transaction and remembers what changed something."""

    def __init__(self, conn: sqlite3.Connection):
        self.conn, self.done = conn, []

    def _run(self, fn, sql: str, params):
        before = self.conn.total_changes
        cur = fn(sql, params)
        # SQLite counts the changes of UPDATE ... RETURNING only once its rows have been read.
        if self.conn.total_changes != before or "RETURNING" in sql:
            self.done.append([sql, params])
        return cur

    def execute(self, sql: str, params=()):
        return self._run(self.conn.execute, sql, list(params))

    def executemany(self, sql: str, params):
        rows = [list(p) for p in params]
        before = self.conn.total_changes
        cur = self.conn.executemany(sql, rows)
        if self.conn.total_changes != before:
            self.done += [[sql, r] for r in rows]
        return cur


class Journal:
    def __init__(self, conn: sqlite3.Connection, lock=None):
        self.conn, self.lock = conn, lock or threading.RLock()
        self.leading = 0  # the term in which this controller may write; 0 = it may not
        self.on_write = lambda: None
        conn.executescript(SCHEMA)
        self._load()

    def _load(self) -> None:
        s = self.conn.execute("SELECT applied, base, base_term FROM raft_state").fetchone()
        self.applied, self.base, self.base_term = s[0], s[1], s[2]
        row = self.conn.execute("SELECT idx, term FROM raft_log ORDER BY idx DESC LIMIT 1").fetchone()
        self.last = (row[0], row[1]) if row else (self.base, self.base_term)

    def adopt(self) -> None:
        """The database was filled by a single controller: count its content as entry 1. All controllers
        must start with the same copy of it."""
        with self.lock:
            self.conn.execute("UPDATE raft_state SET applied = 1, base = 1")
            self._load()

    def reopen(self, conn: sqlite3.Connection) -> None:
        """The database file was replaced."""
        with self.lock:
            self.conn = conn
            conn.executescript(SCHEMA)
            self._load()

    @contextmanager
    def _tx(self):
        with self.lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                yield
            except BaseException:
                self.conn.execute("ROLLBACK")
                raise
            self.conn.execute("COMMIT")

    # ---- Used by raft.py ----

    def term(self, idx: int) -> int:
        if idx <= self.base:
            return self.base_term if idx == self.base else -1
        with self.lock:
            return self.conn.execute("SELECT term FROM raft_log WHERE idx = ?", (idx,)).fetchone()[0]

    def read(self, start: int, n: int) -> list[tuple[int, str]]:
        with self.lock:
            rows = self.conn.execute("SELECT term, data FROM raft_log WHERE idx >= ? ORDER BY idx LIMIT ?", (start, n)).fetchall()
        out, size = [], 0
        for r in rows:
            size += len(r[1])
            if out and size > 4_000_000:
                break
            out.append((r[0], r[1]))
        return out

    def append(self, start: int, entries: list) -> None:
        with self._tx():
            self.conn.executemany("INSERT INTO raft_log VALUES (?, ?, ?)", [(start + n, t, d) for n, (t, d) in enumerate(entries)])
        self.last = (start + len(entries) - 1, entries[-1][0])

    def cut(self, idx: int) -> None:
        assert idx > self.applied
        with self._tx():
            self.conn.execute("DELETE FROM raft_log WHERE idx >= ?", (idx,))
        self.last = (idx - 1, self.term(idx - 1))

    def apply(self, upto: int) -> None:
        """Bring the tables up to an entry."""
        while self.applied < upto:
            with self.lock:
                rows = self.conn.execute("SELECT idx, data FROM raft_log WHERE idx > ? AND idx <= ? ORDER BY idx LIMIT 500",
                                         (self.applied, upto)).fetchall()
            with self._tx():
                for _, data in rows:
                    for sql, params in json.loads(data, object_hook=_unpack):
                        self.conn.execute(sql, params)
                self.conn.execute("UPDATE raft_state SET applied = ?", (rows[-1][0],))
            self.applied = rows[-1][0]

    def lead(self, term: int) -> None:
        """This controller was elected. An empty entry of the new term commits everything before it."""
        with self.write(term, always=True):
            pass
        self.leading = term

    # ---- Used by the leader's transactions ----

    @contextmanager
    def write(self, term: int = 0, always: bool = False):
        with self.lock:
            term = term or self.leading
            if not term:
                raise NotLeader("this controller is not the leader")
            idx = self.last[0] + 1
            with self._tx():
                rec = Recorder(self.conn)
                yield rec
                if rec.done or always:
                    self.conn.execute("INSERT INTO raft_log VALUES (?, ?, ?)", (idx, term, json.dumps(rec.done, default=_pack, separators=(",", ":"))))
                    self.conn.execute("UPDATE raft_state SET applied = ?", (idx,))
            if rec.done or always:
                self.last, self.applied = (idx, term), idx
        if rec.done or always:
            self.on_write()

    def compact(self, commit: int) -> None:
        """Drop entries that every controller is likely to have."""
        upto = min(commit, self.applied) - KEEP
        if upto < self.base + KEEP:
            return
        term = self.term(upto)
        with self._tx():
            self.conn.execute("DELETE FROM raft_log WHERE idx <= ?", (upto,))
            self.conn.execute("UPDATE raft_state SET base = ?, base_term = ?", (upto, term))
        self.base, self.base_term = upto, term
