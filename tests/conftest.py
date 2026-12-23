import os
import sqlite3
import sys

import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, os.path.join(ROOT, "controller"))


def contents(conn):
    """Every table except the journal's own."""
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'raft_%'")]
    return {t: sorted((tuple(r) for r in conn.execute(f'SELECT * FROM "{t}"')), key=repr) for t in tables}


@pytest.fixture(params=["one controller", "several"])
def database(tmp_path, request):
    """An empty controller database with keys, in a temporary directory.

    Every test also runs as the leader of several controllers. At its end, the journal is played into
    an empty database, which must come out identical."""
    from app import config, crypto, db, maintenance, storage
    from app.journal import Journal
    config.MASTER_KEY_PATH = str(tmp_path / "master.key")
    crypto.init()
    several = request.param == "several"
    db.open_(str(tmp_path / "meta.db"), shared=several)
    if several:
        db.journal.lead(1)
    db.bootstrap()
    storage.counts.clear()
    storage.reads.clear()
    for state in (maintenance._unverified, maintenance._dead_since, maintenance._last_reported):
        state.clear()
    yield db
    if several:
        other = sqlite3.connect(tmp_path / "follower.db", isolation_level=None)
        other.execute("PRAGMA foreign_keys=ON")
        other.executescript(db.SCHEMA)
        follower = Journal(other)
        while follower.last[0] < db.journal.last[0]:
            follower.append(follower.last[0] + 1, db.journal.read(follower.last[0] + 1, 200))
        follower.apply(follower.last[0])
        assert contents(other) == contents(db._conn)
        other.close()
    db.close()
