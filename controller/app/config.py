"""Controller settings. Every tunable is read from the environment."""
import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name) or default)


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name) or default)


def _bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name, "").strip().lower()
    return default if not raw else raw not in ("0", "false", "no", "off")


DATA_DIR = os.environ.get("DATA_DIR", "/data")
DB_PATH = os.path.join(DATA_DIR, "meta.db")
PORT = _int("PORT", 8000)

# ---- Several controllers (see ha.py). Empty = one controller ----
CONTROLLER_ID = os.environ.get("CONTROLLER_ID", "")
CONTROLLERS = dict(c.strip().split("=", 1) for c in os.environ.get("CONTROLLERS", "").split(",") if c.strip())  # "c1=http://host:8000,c2=..."

CHUNK_SIZE = _int("CHUNK_SIZE", 1024 * 1024)
REPLICATION_FACTOR = _int("REPLICATION_FACTOR", 2)

# ---- Erasure coding ("3+2": every 3 chunks get 2 parity chunks; empty = off) ----
EC_DATA, EC_PARITY = (int(n) for n in (os.environ.get("ERASURE_CODE") or "0+0").split("+"))
# Automatic storage class: objects nobody read for COLD_AFTER seconds are erasure coded, and
# become replicated again once they are read HOT_READS times within about HOT_WINDOW seconds.
TIERING = _bool("TIERING", True) and EC_DATA > 0
TIER_INTERVAL = _float("TIER_INTERVAL", 60.0)
COLD_AFTER = _float("COLD_AFTER_HOURS", 24 * 7.0) * 3600
HOT_READS = _float("HOT_READS", 3.0)
HOT_WINDOW = _float("HOT_WINDOW_HOURS", 24.0) * 3600
TIER_MIN_SIZE = _int("TIER_MIN_SIZE", 1024 * 1024)  # smaller objects gain little: they fill no stripe

CHUNK_PARALLELISM = _int("CHUNK_PARALLELISM", 4)  # chunks in flight per upload or download
# Admission control. Memory use is about MAX_TRANSFERS * CHUNK_PARALLELISM * 2 MB at most; beyond
# that, transfers wait up to TRANSFER_WAIT seconds and are then told to come back later (503).
MAX_TRANSFERS = _int("MAX_TRANSFERS", 64)
TRANSFER_WAIT = _float("TRANSFER_WAIT", 10.0)

# Calls to workers at the same time. More wait in line here, because a long queue inside the HTTP
# client's connection pool keeps the event loop busy enough to make healthy connections time out.
MAX_WORKER_CALLS = _int("MAX_WORKER_CALLS", 64)
MAX_CALLS_PER_WORKER = _int("MAX_CALLS_PER_WORKER", 16)  # so that one that hangs cannot take every place

WORKER_TIMEOUT = _float("WORKER_TIMEOUT", 10.0)  # seconds without a heartbeat before a worker is dead
MAINTENANCE_TICK = _float("MAINTENANCE_TICK", 2.0)
SCRUB_INTERVAL = _float("SCRUB_INTERVAL", 60.0)  # pause between full integrity scrubs
SCRUB_PAGE = _int("SCRUB_PAGE", 64)  # chunks verified per request to a worker
# How long a newly dead worker gets to come back before its chunks are copied elsewhere.
REPAIR_DELAY = _float("REPAIR_DELAY", 15.0)
REPAIR_BATCH = _int("REPAIR_BATCH", 256)  # chunks repaired together
REPAIR_PASS = _float("REPAIR_PASS", 20.0)  # seconds before a long repair looks at the whole cluster again
UPLOAD_TTL = _float("UPLOAD_TTL_HOURS", 24.0) * 3600  # abandoned resumable uploads are removed after this
TOMBSTONE_TTL = _float("TOMBSTONE_TTL_DAYS", 30.0) * 86400
MIN_FREE_BYTES = _int("MIN_FREE_BYTES", 256 * 1024 * 1024)  # workers below this get no new chunks
MAX_EVENTS = _int("MAX_EVENTS", 10_000)

# ---- Authentication (OAuth2 token endpoint + JWT bearer tokens) ----
AUTH_ENABLED = _bool("AUTH_ENABLED", True)
JWT_SECRET = os.environ.get("JWT_SECRET", "")  # empty: generated once and kept in DATA_DIR
JWT_SECRET_PATH = os.path.join(DATA_DIR, "jwt_secret")
JWT_TTL = _float("JWT_TTL_MINUTES", 60.0) * 60
AUTH_USERS = os.environ.get("AUTH_USERS", "")  # "name:password:role,..."
INTERNAL_TOKEN = os.environ.get("INTERNAL_TOKEN", "")  # shared with the workers
METRICS_TOKEN = os.environ.get("METRICS_TOKEN", "")  # bearer token for /metrics; empty = open

# ---- Encryption ----
ENCRYPTION = _bool("ENCRYPTION", True)  # encrypt new objects before they leave the controller
# 32 bytes, base64. Empty: generated once and kept in DATA_DIR. LOSING IT LOSES EVERY ENCRYPTED OBJECT.
MASTER_KEY = os.environ.get("MASTER_KEY", "")
MASTER_KEY_PATH = os.path.join(DATA_DIR, "master.key")
TLS_CERT = os.environ.get("TLS_CERT", "")
TLS_KEY = os.environ.get("TLS_KEY", "")
TLS_CA = os.environ.get("TLS_CA", "")  # CA that signed the workers' certificates
