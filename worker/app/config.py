"""Worker settings, read from the environment (see docs/DESIGN.md, Configuration)."""
import os

WORKER_ID = os.environ.get("WORKER_ID", "worker-local")
WORKER_URL = os.environ.get("WORKER_URL", "http://localhost:9000")
CONTROLLER_URL = os.environ.get("CONTROLLER_URL", "http://controller:8000")

DATA_DIR = os.environ.get("DATA_DIR", "/data")
CHUNK_DIR = os.path.join(DATA_DIR, "chunks")

HEARTBEAT_INTERVAL = float(os.environ.get("HEARTBEAT_INTERVAL", 3.0))

# Shared secret with the controller: every /internal request must carry it (X-Internal-Token).
INTERNAL_TOKEN = os.environ.get("INTERNAL_TOKEN", "")
