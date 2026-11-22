"""Controller settings. Every tunable is read from the environment (see docs/DESIGN.md, Configuration)."""
import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


DATA_DIR = os.environ.get("DATA_DIR", "/data")
DB_PATH = os.path.join(DATA_DIR, "meta.db")

CHUNK_SIZE = _int("CHUNK_SIZE", 1024 * 1024)  # 1 MB, fixed by the spec
REPLICATION_FACTOR = _int("REPLICATION_FACTOR", 2)  # fixed by the spec

WORKER_TIMEOUT = _float("WORKER_TIMEOUT", 10.0)  # seconds without a heartbeat before a worker is dead
MAINTENANCE_TICK = _float("MAINTENANCE_TICK", 2.0)  # seconds between maintenance passes
SCRUB_INTERVAL = _float("SCRUB_INTERVAL", 60.0)  # seconds between full integrity scrubs
# How long a newly dead worker gets to come back before its chunks are copied elsewhere.
# Avoids copying data around for short restarts, and leaves a visible degraded window in the demo.
REPAIR_DELAY = _float("REPAIR_DELAY", 15.0)
