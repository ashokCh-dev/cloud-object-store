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

# ---- Authentication (OAuth2 token endpoint + JWT bearer tokens) ----
AUTH_ENABLED = os.environ.get("AUTH_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")
# HMAC key for signing JWTs. If empty, a random key is generated once and kept in DATA_DIR,
# so tokens stay valid across controller restarts.
JWT_SECRET = os.environ.get("JWT_SECRET", "")
JWT_SECRET_PATH = os.path.join(DATA_DIR, "jwt_secret")
JWT_TTL = _float("JWT_TTL_MINUTES", 60.0) * 60  # access-token lifetime in seconds
# Accounts created (or updated) at startup: "name:password:role,name:password:role" (role: admin|user).
AUTH_USERS = os.environ.get("AUTH_USERS", "")
# Shared secret between controller and workers for the /internal API (X-Internal-Token header).
INTERNAL_TOKEN = os.environ.get("INTERNAL_TOKEN", "")
