"""Shared helpers for the end-to-end tests. Importing this skips the module if the stack is not running."""
import json
import os
import subprocess
import time
from pathlib import Path

import pytest

httpx = pytest.importorskip("httpx")

ROOT = Path(__file__).parent.parent
BASE = os.environ.get("E2E_URL", f"http://localhost:{os.environ.get('PORT', '8800')}").rstrip("/")
API = f"{BASE}/api/v1"
MB = 1024 * 1024
WORKERS = [f"worker{i}" for i in range(1, 7)]
RACKS = {w: f"rack{i // 2 + 1}" for i, w in enumerate(WORKERS)}
USERS = {"alice": "alice123", "bob": "bob123"}
ADMIN = (os.environ.get("E2E_ADMIN_USER", "admin"), os.environ.get("E2E_ADMIN_PASSWORD", "admin123"))
INTERNAL = {"X-Internal-Token": os.environ.get("INTERNAL_TOKEN", "change-me-internal-secret")}

try:
    FOLLOWER = httpx.get(f"{BASE}/health", timeout=2).raise_for_status().json().get("leads") is False  # it relays to the leader
except Exception:  # noqa: BLE001
    pytest.skip(f"controller not reachable at {BASE}; start the stack first", allow_module_level=True)


def login(username: str, password: str) -> str:
    r = httpx.post(f"{API}/auth/token", data={"grant_type": "password", "username": username, "password": password},
                   timeout=10)
    assert r.status_code == 200, r.text
    return r.json()["access_token"]


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


http = httpx.Client(headers=bearer(login(*ADMIN)), timeout=60)


def status() -> dict:
    return http.get(f"{API}/cluster/status", timeout=10).json()


def wait_for(predicate, timeout: float = 90, what: str = "condition") -> dict:
    deadline = time.time() + timeout
    while True:
        s = status()
        if predicate(s):
            return s
        if time.time() > deadline:
            raise AssertionError(f"timed out waiting for {what}; last status: {json.dumps(s)[:600]}")
        time.sleep(0.5)


def healthy(s: dict) -> bool:
    return (s["workers_alive"] == len(WORKERS) and s["replication_factor_maintained"]
            and s["corrupt_replicas"] == 0 and s["chunks"]["over_replicated"] == 0)


def compose(*args: str, check: bool = True) -> str:
    return subprocess.run(["docker", "compose", *args], check=check, capture_output=True, text=True, cwd=ROOT).stdout


def events_since(ts: str) -> list[dict]:
    evs = http.get(f"{API}/cluster/events", params={"limit": 200}, timeout=10).json()["events"]
    return [e for e in evs if e["ts"] > ts]


def now_iso() -> str:
    return http.get(f"{API}/cluster/events", params={"limit": 1}, timeout=10).json()["events"][0]["ts"]


def chunk_files(worker: str, object_id: str) -> int:
    out = compose("exec", "-T", worker, "sh", "-c", f"ls /data/chunks | grep -v sha256 | grep -c '^{object_id}' || true")
    return int(out.strip() or 0)


def corrupt(worker: str, chunk_id: str) -> None:
    compose("exec", "-T", worker, "sh", "-c",
           f"printf 'E2E-CORRUPTION' | dd of=/data/chunks/{chunk_id} bs=1 seek=0 conv=notrunc 2>/dev/null")


def download(oid: str) -> bytes:
    r = http.get(f"{API}/objects/{oid}", timeout=120)
    assert r.status_code == 200, r.text
    return r.content


def meta(oid: str) -> dict:
    r = http.get(f"{API}/objects/{oid}/metadata", timeout=10)
    assert r.status_code == 200, r.text
    return r.json()
