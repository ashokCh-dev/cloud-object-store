#!/usr/bin/env python3
"""Break the leading controller again and again while clients write, then check that nothing was lost.

    docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d --build --wait
    python scripts/failover_test.py               each kind of failure once (about 1.5 minutes)
    python scripts/failover_test.py --rounds 5    five times

Failures: the leader is killed, frozen, or cut off from the network; it is killed together with a
worker; a controller loses its disk. Checks: every confirmed upload is there and intact, everything
whose deletion was confirmed is gone, nobody read a value older than a confirmed one, and in the end
all three databases are identical.
"""
import argparse
import hashlib
import json
import random
import subprocess
import threading
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.ha.yml"]
CONTROLLERS = {"c1": ("controller", 8810), "c2": ("controller2", 8811), "c3": ("controller3", 8812)}
NETWORK = "object-store-ha_default"
URLS = [f"http://localhost:{port}" for _, port in CONTROLLERS.values()]


def sh(*cmd: str) -> str:
    return subprocess.run(cmd, check=True, capture_output=True, text=True, cwd=ROOT).stdout


def container(service: str) -> str:
    return f"object-store-ha-{service}-1"


def leader(timeout: float = 30) -> str:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        for c, (_, port) in CONTROLLERS.items():
            try:
                if httpx.get(f"http://localhost:{port}/health", timeout=1).json()["leads"]:
                    return c
            except (httpx.HTTPError, ValueError):
                pass
        time.sleep(0.1)
    raise SystemExit("FAILED: no controller leads")


def login() -> dict:
    for _ in range(60):
        for url in URLS:
            try:
                r = httpx.post(f"{url}/api/v1/auth/token", data={"grant_type": "password", "username": "admin", "password": "admin123"}, timeout=5)
                if r.status_code == 200:
                    return {"Authorization": f"Bearer {r.json()['access_token']}"}
            except httpx.HTTPError:
                pass
        time.sleep(0.5)
    raise SystemExit("FAILED: cannot sign in")


class Client(threading.Thread):
    """Uploads, deletes and changes metadata, always through a random controller."""

    def __init__(self, n: int, headers: dict, stop: threading.Event):
        super().__init__(daemon=True)
        self.rng, self.halt = random.Random(n), stop
        self.http = httpx.Client(headers=headers, timeout=httpx.Timeout(4, connect=1))
        self.stored: dict[str, str] = {}  # confirmed uploads: id -> sha256
        self.deleted: set[str] = set()
        self.unclear: set[str] = set()  # the answer to a deletion never came
        self.done: list[tuple[float, float]] = []  # when each confirmed change began and ended
        self.failed = 0
        self.errors: list[str] = []
        self.value = 0
        self.counter = None  # an object whose metadata only grows

    def call(self, method: str, path: str, **kw) -> httpx.Response | None:
        try:
            r = self.http.request(method, f"{self.rng.choice(URLS)}/api/v1{path}", **kw)
        except httpx.HTTPError:
            r = None
        if r is None or r.status_code >= 500:
            self.failed += 1
            time.sleep(0.1)
            return None
        return r

    def run(self) -> None:
        try:
            while not self.halt.is_set():
                self.step()
        except Exception as e:  # noqa: BLE001
            self.errors.append(repr(e))

    def step(self) -> None:
        began = time.monotonic()
        kind = self.rng.random()
        if self.counter is None or kind < 0.5:
            data = self.rng.randbytes(self.rng.randint(1, 60_000))
            r = self.call("POST", "/objects", files={"file": ("x.bin", data)})
            if r is None:
                return
            if r.status_code != 201:
                self.errors.append(f"upload: {r.status_code} {r.text[:200]}")
                return
            oid = r.json()["id"]
            if self.counter is None:
                self.counter = oid
            self.stored[oid] = hashlib.sha256(data).hexdigest()
        elif kind < 0.65 and len(self.stored) > 5:
            oid = self.rng.choice([o for o in self.stored if o != self.counter])
            r = self.call("DELETE", f"/objects/{oid}")
            sha = self.stored.pop(oid)
            if r is None:
                self.unclear.add(oid)
                return
            if r.status_code != 204:
                self.errors.append(f"delete of a confirmed object: {r.status_code} {r.text[:200]}")
                self.stored[oid] = sha
                return
            self.deleted.add(oid)
        elif kind < 0.85:
            r = self.call("PATCH", f"/objects/{self.counter}/metadata", json={"value": self.value + 1})
            self.value += 1  # even if the answer was lost it may have happened
            if r is None:
                return
            if r.status_code != 200:
                self.errors.append(f"patch: {r.status_code} {r.text[:200]}")
                return
            self.confirmed = self.value
        else:
            wanted = getattr(self, "confirmed", 0)
            r = self.call("GET", f"/objects/{self.counter}/metadata")
            if r is None:
                return
            got = int(r.json()["custom_metadata"].get("value", 0)) if r.status_code == 200 else -1
            if got < wanted:
                self.errors.append(f"read {got} after {wanted} was confirmed")
            return
        self.done.append((began, time.monotonic()))


def break_it(kind: str, who: str) -> None:
    box = container(CONTROLLERS[who][0])
    if kind == "killed":
        sh("docker", "kill", box)
        time.sleep(8)
        sh("docker", "start", box)
    elif kind == "frozen":
        sh("docker", "pause", box)
        time.sleep(8)
        sh("docker", "unpause", box)
    elif kind == "cut off":
        sh("docker", "network", "disconnect", NETWORK, box)
        time.sleep(8)
        sh("docker", "network", "connect", "--alias", CONTROLLERS[who][0], NETWORK, box)
    elif kind == "killed with a worker":
        sh("docker", "kill", box, container("worker3"))
        time.sleep(8)
        sh("docker", "start", box, container("worker3"))
    elif kind == "disk lost":
        sh("docker", "exec", box, "sh", "-c", "rm -rf /data/*")
        sh("docker", "kill", box)
        sh("docker", "start", box)
        time.sleep(4)


DUMP = """
import hashlib, json, sqlite3
c = sqlite3.connect('file:/data/meta.db?mode=ro', uri=True)
c.execute('BEGIN')
at = c.execute('SELECT applied FROM raft_state').fetchone()[0]
out = {}
for (t,) in c.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'raft%' AND name NOT LIKE 'sqlite%'").fetchall():
    out[t] = hashlib.sha256(repr(sorted(map(repr, c.execute(f'SELECT * FROM {t}')))).encode()).hexdigest()[:16]
print(json.dumps([at, out]))
"""


def databases() -> list:
    return [json.loads(sh("docker", "exec", container(s), "python", "-c", DUMP)) for s, _ in CONTROLLERS.values()]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rounds", type=int, default=1)
    p.add_argument("--clients", type=int, default=8)
    p.add_argument("--json", help="write the measurements to this file")
    a = p.parse_args()
    headers, stop = login(), threading.Event()
    leader()
    clients = [Client(n, headers, stop) for n in range(a.clients)]
    for c in clients:
        c.start()
    time.sleep(3)
    outages: dict[str, list[float]] = {}
    for _ in range(a.rounds):
        for kind in ("killed", "frozen", "cut off", "killed with a worker", "disk lost"):
            who = leader()
            if kind == "disk lost":
                who = next(c for c in CONTROLLERS if c != who)
            start = time.monotonic()
            break_it(kind, who)
            now = leader()
            time.sleep(3)
            if any(c.errors for c in clients):
                break
            ends = [start] + sorted(e for c in clients for _, e in list(c.done) if e > start) + [time.monotonic()]
            gap = max(b - a_ for a_, b in zip(ends, ends[1:]))
            outages.setdefault(kind, []).append(gap)
            print(f"  {who} {kind:<21} {now} leads; no change was confirmed for {gap:4.1f} s", flush=True)
    stop.set()
    for c in clients:
        c.join(30)

    problems = [e for c in clients for e in c.errors]
    print("waiting until every chunk has all of its copies")
    http, end = httpx.Client(headers=headers, timeout=30), time.monotonic() + 90
    while True:
        try:
            s = http.get(f"{URLS[0]}/api/v1/cluster/status").json()
            if s["workers_alive"] == 6 and s["replication_factor_maintained"] and all(c["alive"] and not c["changes_behind"] for c in s["controllers"]):
                break
        except (httpx.HTTPError, KeyError):
            pass
        if time.monotonic() > end:
            problems.append("the cluster did not become healthy again")
            break
        time.sleep(0.5)

    stored = {o: h for c in clients for o, h in c.stored.items()}
    for n, (oid, sha) in enumerate(stored.items()):
        r = http.get(f"{URLS[n % 3]}/api/v1/objects/{oid}")
        if r.status_code != 200 or hashlib.sha256(r.content).hexdigest() != sha:
            problems.append(f"confirmed object {oid}: {r.status_code}")
    deleted = {o for c in clients for o in c.deleted}
    for n, oid in enumerate(deleted):
        r = http.get(f"{URLS[n % 3]}/api/v1/objects/{oid}/metadata")
        if r.status_code != 404:
            problems.append(f"deleted object {oid} is back: {r.status_code}")
    scrub = http.post(f"{URLS[0]}/api/v1/admin/scrub", timeout=120).json()
    if any(w["corrupt"] or w["missing"] for w in scrub["workers"]):
        problems.append(f"damaged or missing copies: {scrub}")
    for _ in range(20):
        dbs = databases()
        if len({d[0] for d in dbs}) == 1:
            break
        time.sleep(0.3)
    if len({d[0] for d in dbs}) != 1:
        problems.append("the databases never reached the same change")
    elif not dbs[0][1] == dbs[1][1] == dbs[2][1]:
        problems.append(f"the databases differ: {dbs}")

    changes = sum(len(c.done) for c in clients)
    print(f"{changes} changes confirmed, {sum(c.failed for c in clients)} requests failed; {len(stored)} objects and {len(deleted)} deletions checked")
    for q in problems[:20]:
        print("  PROBLEM", q)
    if a.json:
        Path(a.json).write_text(json.dumps({"rounds": a.rounds, "clients": a.clients, "confirmed": changes, "outages": outages, "problems": problems}, indent=1) + "\n")
    print("FAILED" if problems else "nothing was lost, and the three databases are identical")
    raise SystemExit(bool(problems))


if __name__ == "__main__":
    main()
