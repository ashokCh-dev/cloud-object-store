"""End-to-end tests against the running Docker Compose stack.

    docker compose up -d --build
    python3 -m pytest tests/test_e2e.py -v

These tests stop/start worker containers and corrupt chunk files with
`docker exec`, exactly like the demo. Each test waits for a healthy cluster
first and deletes the objects it created. Skipped if the controller is not
reachable at $E2E_URL (default http://localhost:8000).
"""
import hashlib
import json
import os
import subprocess
import time

import pytest

httpx = pytest.importorskip("httpx")

BASE = os.environ.get("E2E_URL", "http://localhost:8000").rstrip("/")
API = f"{BASE}/api/v1"
MB = 1024 * 1024
WORKERS = ["worker1", "worker2", "worker3", "worker4"]

try:
    httpx.get(f"{BASE}/health", timeout=2).raise_for_status()
except Exception:  # noqa: BLE001
    pytest.skip(f"controller not reachable at {BASE}; start the stack first", allow_module_level=True)

pytestmark = pytest.mark.e2e

# The stack runs with authentication on: these tests act as the admin account
# (it can see every object and use the cluster endpoints).
ADMIN = (os.environ.get("E2E_ADMIN_USER", "admin"), os.environ.get("E2E_ADMIN_PASSWORD", "admin123"))


def login(username: str, password: str) -> str:
    r = httpx.post(f"{API}/auth/token", data={"grant_type": "password", "username": username, "password": password},
                   timeout=10)
    assert r.status_code == 200, r.text
    return r.json()["access_token"]


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


_auth_on = httpx.get(f"{API}/auth/config", timeout=5).json()["auth_enabled"]
http = httpx.Client(headers=bearer(login(*ADMIN)) if _auth_on else {}, timeout=60)


# ---------------------------------------------------------------- helpers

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
    return (s["workers_alive"] == 4 and s["replication_factor_maintained"]
            and s["corrupt_replicas"] == 0 and s["chunks"]["over_replicated"] == 0)


def docker(*args: str, check: bool = True) -> str:
    return subprocess.run(["docker", *args], check=check, capture_output=True, text=True).stdout


def events_since(ts: str) -> list[dict]:
    evs = http.get(f"{API}/cluster/events", params={"limit": 200}, timeout=10).json()["events"]
    return [e for e in evs if e["ts"] > ts]


def now_iso() -> str:
    return http.get(f"{API}/cluster/events", params={"limit": 1}, timeout=10).json()["events"][0]["ts"]


def chunk_files(worker: str, object_id: str) -> int:
    out = docker("exec", worker, "sh", "-c", f"ls /data/chunks | grep -v sha256 | grep -c '^{object_id}' || true")
    return int(out.strip() or 0)


def corrupt(worker: str, chunk_id: str) -> None:
    docker("exec", worker, "sh", "-c",
           f"printf 'E2E-CORRUPTION' | dd of=/data/chunks/{chunk_id} bs=1 seek=0 conv=notrunc 2>/dev/null")


@pytest.fixture(autouse=True)
def cluster_healthy():
    """Every test starts (and leaves) all workers running with a fully replicated cluster."""
    for w in WORKERS:
        docker("start", w, check=False)
    wait_for(healthy, what="a healthy cluster before the test")
    yield
    for w in WORKERS:
        docker("start", w, check=False)


@pytest.fixture
def store():
    """Upload helper that deletes everything it created at the end of the test."""
    created: list[str] = []

    def upload(data: bytes, name: str = "test.bin", metadata: dict | None = None, ctype: str | None = None) -> dict:
        files = {"file": (name, data, ctype) if ctype else (name, data)}
        form = {"metadata": json.dumps(metadata)} if metadata is not None else {}
        r = http.post(f"{API}/objects", files=files, data=form, timeout=120)
        assert r.status_code == 201, r.text
        created.append(r.json()["id"])
        return r.json()

    yield upload
    for oid in created:
        http.delete(f"{API}/objects/{oid}", timeout=60)


def download(oid: str) -> bytes:
    r = http.get(f"{API}/objects/{oid}", timeout=120)
    assert r.status_code == 200, r.text
    return r.content


def meta(oid: str) -> dict:
    r = http.get(f"{API}/objects/{oid}/metadata", timeout=10)
    assert r.status_code == 200, r.text
    return r.json()


# ---------------------------------------------------------------- object storage

@pytest.mark.parametrize("size", [0, 1, MB - 1, MB, MB + 1, int(5.5 * MB)])
def test_round_trip_matches_original(store, size):
    data = os.urandom(size)
    m = store(data, name=f"file-{size}.bin")
    assert m["size"] == size
    assert m["checksum"] == hashlib.sha256(data).hexdigest()
    assert m["num_chunks"] == -(-size // MB)
    assert download(m["id"]) == data


def test_content_type_and_headers(store):
    m = store(b"hello world\n", name="greeting.txt")
    r = http.get(f"{API}/objects/{m['id']}", timeout=10)
    assert r.headers["content-type"].startswith("text/plain")
    assert r.headers["content-length"] == "12"
    assert "greeting.txt" in r.headers["content-disposition"]
    listed = http.get(f"{API}/objects", params={"limit": 1000}).json()["objects"]
    entry = next(o for o in listed if o["id"] == m["id"])
    assert entry["name"] == "greeting.txt" and entry["size"] == 12 and entry["content_type"] == "text/plain"


# ---------------------------------------------------------------- chunking and replication

def test_chunking_distribution_and_replication(store):
    data = os.urandom(int(5.5 * MB))
    m = store(data, name="big.bin")
    sizes = [c["size"] for c in m["chunks"]]
    assert sizes == [MB] * 5 + [MB // 2]
    assert [c["index"] for c in m["chunks"]] == list(range(6))
    used = set()
    for c in m["chunks"]:
        holders = [r["worker_id"] for r in c["replicas"] if r["state"] == "ok"]
        assert len(holders) == 2 and len(set(holders)) == 2, c
        used.update(holders)
    assert used == set(WORKERS), "chunks should be spread over all 4 workers"
    on_disk = sum(chunk_files(w, m["id"]) for w in WORKERS)
    assert on_disk == 12, "6 chunks x 2 copies should exist as files on the workers"


# ---------------------------------------------------------------- metadata

def test_metadata_update_without_reupload(store):
    m1 = store(os.urandom(2 * MB), metadata={"owner": "ashok", "course": "cloud", "n": 3})
    assert m1["custom_metadata"] == {"owner": "ashok", "course": "cloud", "n": "3"}
    time.sleep(0.01)
    r = http.patch(f"{API}/objects/{m1['id']}/metadata", json={"project": "dos", "course": None})
    assert r.status_code == 200
    m2 = r.json()
    assert m2["custom_metadata"] == {"owner": "ashok", "n": "3", "project": "dos"}
    assert m2["modified_at"] > m1["modified_at"] and m2["created_at"] == m1["created_at"]
    assert [(c["id"], c["checksum"]) for c in m2["chunks"]] == [(c["id"], c["checksum"]) for c in m1["chunks"]]
    assert meta(m1["id"])["custom_metadata"] == m2["custom_metadata"]


# ---------------------------------------------------------------- errors and delete

def test_error_codes(store):
    m = store(b"x")
    oid, missing = m["id"], "00000000-0000-0000-0000-000000000000"
    assert http.post(f"{API}/objects", data={"metadata": "{}"}).status_code == 400
    assert http.post(f"{API}/objects", files={"file": ("a", b"a")}, data={"metadata": "not json"}).status_code == 400
    assert http.patch(f"{API}/objects/{oid}/metadata", json=[1]).status_code == 400
    assert http.patch(f"{API}/objects/{oid}/metadata", content=b"{bad").status_code == 400
    assert http.get(f"{API}/objects", params={"limit": 0}).status_code == 400
    for method, path in [("GET", f"/objects/{missing}"), ("GET", f"/objects/{missing}/metadata"),
                         ("PATCH", f"/objects/{missing}/metadata"), ("DELETE", f"/objects/{missing}")]:
        r = http.request(method, f"{API}{path}", json={"a": "b"} if method == "PATCH" else None)
        assert r.status_code == 404, (method, path)
        assert set(r.json()) == {"error", "message"}


def test_delete_removes_data(store):
    m = store(os.urandom(3 * MB))
    assert sum(chunk_files(w, m["id"]) for w in WORKERS) == 6
    assert http.delete(f"{API}/objects/{m['id']}").status_code == 204
    assert http.delete(f"{API}/objects/{m['id']}").status_code == 404
    assert http.get(f"{API}/objects/{m['id']}").status_code == 404
    assert sum(chunk_files(w, m["id"]) for w in WORKERS) == 0


# ---------------------------------------------------------------- worker failure

def test_worker_failure_and_recovery(store):
    data = os.urandom(int(5.5 * MB))
    m = store(data, name="survivor.bin")
    t0 = now_iso()
    try:
        docker("stop", "worker2")
        s = wait_for(lambda s: s["workers_alive"] == 3, timeout=30, what="worker2 to be marked dead")
        assert not s["replication_factor_maintained"], "losing a worker must show RF not maintained"
        assert s["chunks"]["unavailable"] == 0
        assert download(m["id"]) == data, "object must stay available from the other copies"
        s = wait_for(lambda s: s["replication_factor_maintained"], timeout=60, what="re-replication")
        assert s["workers_alive"] == 3
        for c in meta(m["id"])["chunks"]:
            live = [r for r in c["replicas"] if r["state"] == "ok" and r["worker_status"] == "alive"]
            assert len(live) == 2 and "worker2" not in {r["worker_id"] for r in live}
        assert download(m["id"]) == data
    finally:
        docker("start", "worker2")
    wait_for(healthy, timeout=60, what="worker2 to return and extra copies to be trimmed")
    types = [e["type"] for e in events_since(t0)]
    for expected in ("worker_dead", "re_replicated", "worker_returned", "worker_reconciled", "trimmed"):
        assert expected in types, f"missing event {expected}: {types}"
    assert download(m["id"]) == data


# ---------------------------------------------------------------- integrity

def test_corrupt_first_copy_is_skipped_and_repaired(store):
    data = os.urandom(3 * MB)
    m = store(data)
    chunk = m["chunks"][1]
    first = chunk["replicas"][0]["worker_id"]
    t0 = now_iso()
    corrupt(first, chunk["id"])
    assert download(m["id"]) == data, "corrupt data must never be returned"
    wait_for(healthy, timeout=30, what="the corrupt copy to be repaired")
    types = [e["type"] for e in events_since(t0)]
    assert "corruption_detected" in types and "corrupt_copy_removed" in types and "re_replicated" in types
    assert download(m["id"]) == data


def test_scrub_finds_corruption_in_unread_copy(store):
    data = os.urandom(2 * MB)
    m = store(data)
    chunk = m["chunks"][0]
    second = chunk["replicas"][1]["worker_id"]
    corrupt(second, chunk["id"])
    assert status()["corrupt_replicas"] == 0, "nothing has read the damaged copy yet"
    r = http.post(f"{API}/admin/scrub", timeout=120).json()
    assert sum(w["corrupt"] for w in r["workers"]) == 1
    assert r["repair"]["copies_created"] >= 1
    wait_for(healthy, timeout=30, what="the scrubbed copy to be repaired")
    assert download(m["id"]) == data


def test_both_copies_corrupt_never_returns_bad_data(store):
    data = os.urandom(3 * MB)
    m = store(data)
    chunk = m["chunks"][1]
    for r in chunk["replicas"]:
        corrupt(r["worker_id"], chunk["id"])
    received = b""
    with pytest.raises(httpx.HTTPError):
        with http.stream("GET", f"{API}/objects/{m['id']}", timeout=60) as resp:
            assert resp.status_code == 200
            for block in resp.iter_bytes():
                received += block
    assert received == data[: len(received)], "only intact bytes may be sent before the abort"
    assert len(received) < len(data)
    r = http.get(f"{API}/objects/{m['id']}", timeout=10)
    assert r.status_code == 503 and r.json()["error"] == "data_unavailable"
    assert status()["corrupt_replicas"] == 2, "the last (corrupt) copies are kept, not deleted"
    # the store fixture deletes the object, which removes the corrupt copies


# ---------------------------------------------------------------- authentication and ownership

auth_only = pytest.mark.skipif(not _auth_on, reason="the stack runs with AUTH_ENABLED=false")
USERS = {"alice": "alice123", "bob": "bob123"}


def _b64(data: bytes) -> str:
    import base64
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


@auth_only
def test_requests_without_a_token_are_rejected():
    for method, path in [("GET", "/objects"), ("POST", "/objects"), ("GET", "/objects/x"),
                         ("GET", "/objects/x/metadata"), ("PATCH", "/objects/x/metadata"),
                         ("DELETE", "/objects/x"), ("GET", "/cluster/status"), ("POST", "/admin/scrub")]:
        r = httpx.request(method, f"{API}{path}", timeout=10)
        assert r.status_code == 401, (method, path, r.status_code)
        assert r.headers["www-authenticate"] == "Bearer"
        assert r.json()["error"] == "unauthorized"
    assert httpx.get(f"{BASE}/health", timeout=5).status_code == 200  # health and the console stay public


@auth_only
def test_token_endpoint_grants_and_errors():
    tok = lambda **d: httpx.post(f"{API}/auth/token", data=d, timeout=10)  # noqa: E731
    r = tok(grant_type="password", username="alice", password=USERS["alice"])
    assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
    body = r.json()
    assert body["token_type"] == "bearer" and body["username"] == "alice" and body["role"] == "user"
    assert body["access_token"].count(".") == 2 and body["expires_in"] > 0
    me = httpx.get(f"{API}/auth/me", headers=bearer(body["access_token"]), timeout=10).json()
    assert me["username"] == "alice" and me["role"] == "user"
    # client_credentials grant, with HTTP Basic or form fields
    r = httpx.post(f"{API}/auth/token", data={"grant_type": "client_credentials"}, auth=("bob", USERS["bob"]), timeout=10)
    assert r.status_code == 200 and r.json()["username"] == "bob"
    assert tok(grant_type="client_credentials", client_id="bob", client_secret=USERS["bob"]).status_code == 200
    # errors use the OAuth2 error codes
    assert tok(grant_type="password", username="alice", password="wrong").json()["error"] == "invalid_grant"
    assert tok(grant_type="password", username="nobody", password="x").json()["error"] == "invalid_grant"
    r = tok(grant_type="client_credentials", client_id="bob", client_secret="wrong")
    assert r.status_code == 401 and r.json()["error"] == "invalid_client"
    assert tok(grant_type="implicit").json()["error"] == "unsupported_grant_type"


@auth_only
def test_forged_and_tampered_tokens_are_rejected():
    import hashlib as _h
    import hmac as _hmac
    good = login("alice", USERS["alice"])
    header, payload, sig = good.split(".")
    claims = json.loads(__import__("base64").urlsafe_b64decode(payload + "=="))
    claims["role"] = "admin"
    tampered = f"{header}.{_b64(json.dumps(claims).encode())}.{sig}"  # old signature no longer matches
    forged_input = f"{header}.{_b64(json.dumps(claims).encode())}"
    forged = forged_input + "." + _b64(_hmac.new(b"guessed-key", forged_input.encode(), _h.sha256).digest())
    for token in (tampered, forged, "not-a-jwt", good[:-4] + "AAAA"):
        assert httpx.get(f"{API}/cluster/status", headers=bearer(token), timeout=10).status_code == 401


@auth_only
def test_users_only_see_their_own_objects():
    alice, bob = bearer(login("alice", USERS["alice"])), bearer(login("bob", USERS["bob"]))
    r = httpx.post(f"{API}/objects", files={"file": ("diary.txt", b"alice's private notes")}, headers=alice, timeout=30)
    assert r.status_code == 201 and r.json()["owner"] == "alice"
    oid = r.json()["id"]
    try:
        assert oid in [o["id"] for o in httpx.get(f"{API}/objects", headers=alice, timeout=10).json()["objects"]]
        assert oid not in [o["id"] for o in httpx.get(f"{API}/objects", params={"limit": 1000}, headers=bob,
                                                      timeout=10).json()["objects"]]
        # Someone else's object looks exactly like one that does not exist.
        for method, path in [("GET", f"/objects/{oid}"), ("GET", f"/objects/{oid}/metadata"),
                             ("PATCH", f"/objects/{oid}/metadata"), ("DELETE", f"/objects/{oid}")]:
            r = httpx.request(method, f"{API}{path}", headers=bob, json={"x": "y"} if method == "PATCH" else None,
                              timeout=10)
            assert r.status_code == 404, (method, path)
        assert httpx.get(f"{API}/objects/{oid}", headers=alice, timeout=10).content == b"alice's private notes"
        admin_view = http.get(f"{API}/objects", params={"limit": 1000}).json()["objects"]
        assert {"id": oid, "owner": "alice"}.items() <= next(o for o in admin_view if o["id"] == oid).items()
    finally:
        assert httpx.delete(f"{API}/objects/{oid}", headers=alice, timeout=30).status_code == 204


@auth_only
def test_cluster_endpoints_are_admin_only():
    user = bearer(login("bob", USERS["bob"]))
    for method, path in [("GET", "/cluster/status"), ("GET", "/cluster/events"), ("POST", "/admin/scrub")]:
        r = httpx.request(method, f"{API}{path}", headers=user, timeout=30)
        assert r.status_code == 403 and r.json()["error"] == "forbidden", (method, path)
    assert http.get(f"{API}/cluster/status").status_code == 200


@auth_only
def test_internal_api_requires_the_shared_secret():
    # Nobody but a worker can register a worker with the controller...
    r = httpx.post(f"{BASE}/internal/workers/register", json={"worker_id": "fake", "url": "http://fake:9000"}, timeout=10)
    assert r.status_code == 401
    # ...and no other container can read chunks from a worker directly, bypassing ownership.
    probe = ("import httpx; print(httpx.get('http://worker1:9000/internal/workers/worker1/chunks').status_code,"
             " httpx.get('http://worker1:9000/health').status_code)")
    assert docker("compose", "exec", "-T", "client", "python", "-c", probe).split() == ["401", "200"]
