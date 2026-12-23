"""End-to-end tests of ranges, resumable uploads, encryption at rest, metrics and the command-line client."""
import hashlib
import json
import os
import subprocess

import pytest

from e2e import API, BASE, FOLLOWER, MB, ROOT, USERS, bearer, compose, httpx, login, meta

pytestmark = pytest.mark.e2e


@pytest.fixture(scope="module")
def alice():
    with httpx.Client(base_url=API, headers=bearer(login("alice", USERS["alice"])), timeout=60) as c:
        yield c


@pytest.fixture
def cleanup(alice):
    ids: list[str] = []
    yield ids
    for i in ids:
        alice.delete(f"/objects/{i}")


@pytest.mark.parametrize("server", ["controller:8000", "worker1:9000"])
def test_idle_connection_stays_open(server):
    """HTTP clients reuse a connection that was idle for about 5 s. A server that closes it at that moment
    makes the next request fail for no visible reason."""
    code = ("import http.client, time; c = http.client.HTTPConnection('%s', timeout=5); c.auto_open = 0; c.connect()\n"
            "for pause in (0, 8):\n time.sleep(pause); c.request('GET', '/health'); r = c.getresponse(); r.read(); print(r.status)" % server)
    assert compose("exec", "-T", "client", "python", "-c", code).split() == ["200", "200"]


def test_ranges(alice, cleanup):
    data = os.urandom(3 * MB + 17)
    o = alice.post("/objects", files={"file": ("r.bin", data)}).json()
    cleanup.append(o["id"])
    url = f"/objects/{o['id']}"
    for spec, a, b in [("0-0", 0, 1), (f"{MB - 1}-{MB}", MB - 1, MB + 1), (f"{2 * MB}-", 2 * MB, None), ("-5", -5, None),
                       ("0-99999999", 0, None)]:
        r = alice.get(url, headers={"Range": f"bytes={spec}"})
        assert r.status_code == 206 and r.content == data[a:b], spec
        assert r.headers["content-range"].endswith(f"/{len(data)}")
    assert alice.get(url, headers={"Range": "bytes=99999999-"}).status_code == 416
    assert alice.get(url, headers={"Range": "bytes=0-1,5-6"}).status_code == 200
    # a stale If-Range gets the whole new object instead of a mix of two versions
    r = alice.get(url, headers={"Range": "bytes=0-1", "If-Range": '"old"'})
    assert r.status_code == 200 and r.content == data


def test_resumable_upload(alice, cleanup):
    data = os.urandom(5 * MB)
    up = alice.post("/uploads", json={"name": "big.bin", "metadata": {"k": 1}}).json()["upload_id"]
    assert up in [u["upload_id"] for u in alice.get("/uploads").json()["uploads"]]
    assert alice.put(f"/uploads/{up}/parts/2", content=data[3 * MB:]).status_code == 200
    assert alice.post(f"/uploads/{up}/complete").json()["error"] == "missing_parts"
    bad = alice.put(f"/uploads/{up}/parts/1", content=data[:3 * MB], headers={"X-Part-SHA256": "0" * 64})
    assert bad.status_code == 400 and [p["part"] for p in alice.get(f"/uploads/{up}").json()["parts"]] == [2]
    assert alice.put(f"/uploads/{up}/parts/1", content=data[:3 * MB]).status_code == 200
    assert alice.get(f"/objects/{up}").status_code == 404, "invisible until it is complete"
    sha = hashlib.sha256(data).hexdigest()
    r = alice.post(f"/uploads/{up}/complete", json={"sha256": sha})
    assert r.status_code == 201
    cleanup.append(up)
    got = alice.get(f"/objects/{up}")
    assert got.content == data and got.headers["x-object-sha256"] == sha
    assert r.json()["custom_metadata"] == {"k": "1"}


def test_uploads_are_private_and_can_be_aborted(alice):
    up = alice.post("/uploads", json={"name": "x"}).json()["upload_id"]
    alice.put(f"/uploads/{up}/parts/1", content=b"x")
    bob = bearer(login("bob", USERS["bob"]))
    assert httpx.get(f"{API}/uploads/{up}", headers=bob).status_code == 404
    assert httpx.put(f"{API}/uploads/{up}/parts/1", content=b"y", headers=bob).status_code == 404
    assert alice.delete(f"/uploads/{up}").status_code == 204
    assert alice.get(f"/uploads/{up}").status_code == 404


def test_workers_only_hold_encrypted_bytes(alice, cleanup):
    marker = b"this-is-a-very-recognisable-secret" * 100
    o = alice.post("/objects", files={"file": ("s.txt", marker)}).json()
    cleanup.append(o["id"])
    c = meta(o["id"])["chunks"][0]
    for r in c["replicas"]:
        found = compose("exec", "-T", r["worker_id"], "sh", "-c", f"grep -c recognisable /data/chunks/{c['id']} || true")
        assert found.strip() == "0"
        assert compose("exec", "-T", r["worker_id"], "sha256sum", f"/data/chunks/{c['id']}").split()[0] == c["checksum"]


@pytest.mark.skipif(FOLLOWER, reason="only the leader reports on the cluster")
def test_metrics():
    text = httpx.get(f"{BASE}/metrics").text
    for name in ("objstore_objects ", 'objstore_worker_up{rack="rack1",worker="worker1"} 1.0', "objstore_http_requests_total{"):
        assert name in text, name
    assert {t["labels"]["worker"] for t in httpx.get(f"{BASE}/metrics/targets").json()} >= {"worker1", "worker4"}


def osc(*args: str) -> dict:
    env = ["-e", "OSC_USERNAME=alice", "-e", f"OSC_PASSWORD={USERS['alice']}", "-e", "OSC_TOKEN_FILE=/tmp/osc-e2e.json"]
    return json.loads(compose("exec", "-T", *env, "client", "osc", "--json", *args))


def test_osc_sends_big_files_in_parts_and_resumes_a_download(cleanup):
    work = ROOT / "demo-data"
    src, dst = work / "e2e-big.bin", work / "e2e-copy.bin"
    data = os.urandom(20 * MB + 5)
    try:
        src.write_bytes(data)
        with pytest.raises(subprocess.CalledProcessError):
            osc("upload", "e2e-big.bin", "--meta", "a=b", "--stop-after", "1")
        pending = osc("uploads")["uploads"]
        o = osc("upload", "e2e-big.bin", "--meta", "a=b")
        assert o["id"] in [u["upload_id"] for u in pending], "the second run continued the first one"
        cleanup.append(o["id"])
        assert o["etag"].endswith("-3") and o["checksum"] == hashlib.sha256(data).hexdigest()
        # an interrupted download leaves a .part file; continue from it
        name = hashlib.sha256((o["id"] + f'"{o["etag"]}"').encode()).hexdigest()[:8]
        part = work / f"e2e-copy.bin.{name}.part"
        part.write_bytes(data[: 7 * MB + 3])
        r = osc("download", o["id"], "-o", "e2e-copy.bin")
        assert r["resumed_at"] == 7 * MB + 3 and r["verified"] and dst.read_bytes() == data and not part.exists()
    finally:
        for f in work.glob("e2e-*"):
            f.unlink()


@pytest.mark.skipif(FOLLOWER, reason="a follower asks for the body before it knows the leader's answer")
def test_a_refused_upload_does_not_break_the_next_request_on_the_connection():
    """Regression: with 'Expect: 100-continue' the refused body was never sent, but still waited for."""
    import http.client
    host = BASE.partition("://")[2]
    c = http.client.HTTPConnection(host, timeout=10)
    c.request("PUT", "/api/v1/uploads/x/parts/1", headers={"Expect": "100-continue", "Content-Length": "5000000"})
    r = c.getresponse()
    assert r.status == 401 and r.getheader("connection") == "close"
    r.read()
    c.request("GET", "/health")  # http.client reconnects, because the server closed the connection
    assert c.getresponse().status == 200
