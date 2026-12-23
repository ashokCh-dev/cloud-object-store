"""Worker settings, read from the environment."""
import os
import socket

PORT = int(os.environ.get("PORT") or 9000)
WORKER_ID = os.environ.get("WORKER_ID") or socket.gethostname()
# The address the controller uses to reach this worker. On another machine, that machine's address.
WORKER_URL = (os.environ.get("WORKER_URL") or f"http://localhost:{PORT}").rstrip("/")
# Several controllers are separated by commas. Any of them will do: they pass requests on to the leader.
CONTROLLER_URLS = [u.strip().rstrip("/") for u in (os.environ.get("CONTROLLER_URL") or "http://controller:8000").split(",") if u.strip()]
# Workers with the same label fail together (same machine, rack or room). Copies avoid sharing one.
RACK = os.environ.get("RACK", "")

DATA_DIR = os.environ.get("DATA_DIR", "/data")
CHUNK_DIR = os.path.join(DATA_DIR, "chunks")
QUARANTINE_DIR = os.path.join(DATA_DIR, "quarantine")
CLUSTER_FILE = os.path.join(DATA_DIR, "cluster_id")
CAPACITY_BYTES = int(os.environ.get("CAPACITY_BYTES") or 0)  # how much this worker may store; 0 = the whole disk
QUARANTINE_TTL = float(os.environ.get("QUARANTINE_TTL_DAYS") or 7) * 86400

HEARTBEAT_INTERVAL = float(os.environ.get("HEARTBEAT_INTERVAL") or 3.0)

INTERNAL_TOKEN = os.environ.get("INTERNAL_TOKEN", "")  # shared with the controller
METRICS_TOKEN = os.environ.get("METRICS_TOKEN", "")
TLS_CERT = os.environ.get("TLS_CERT", "")
TLS_KEY = os.environ.get("TLS_KEY", "")
TLS_CA = os.environ.get("TLS_CA", "")  # CA that signed the controller's certificate
