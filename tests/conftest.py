import os
import sys

import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, os.path.join(ROOT, "controller"))


@pytest.fixture
def database(tmp_path):
    """An empty controller database with keys, in a temporary directory."""
    from app import config, crypto, db, maintenance, storage
    config.MASTER_KEY_PATH = str(tmp_path / "master.key")
    crypto.init()
    db.init(str(tmp_path / "meta.db"))
    storage.counts.clear()
    storage.reads.clear()
    for state in (maintenance._unverified, maintenance._dead_since, maintenance._last_reported):
        state.clear()
    yield db
    db.close()
