#!/usr/bin/env python3
"""Measure the running stack: replication against erasure coding.

    python bench/bench.py transfer     upload and download speed by object size, also with a dead worker
    python bench/bench.py clients      total speed with 1 to 64 clients at once
    python bench/bench.py failure      cost of losing a worker: time, chunks and bytes to repair
    python bench/bench.py report       print the saved results as Markdown tables

Each measurement takes about a minute and saves bench/results/<name>-<label>.json. --label names the
configuration, --classes picks what to compare. Everything runs on one computer, so the workers
share its disk, processor and memory: compare the numbers with each other, not with other systems. Start
with an empty store: other objects would be repaired and counted too.
"""
import argparse
import json
import os
import statistics
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "bench" / "results"
BASE = os.environ.get("BENCH_URL", f"http://localhost:{os.environ.get('PORT', '8800')}")
API = f"{BASE}/api/v1"
COMPOSE = os.environ.get("COMPOSE", "docker compose").split()
KB, MB = 1024, 1024 * 1024

http = httpx.Client(timeout=300, limits=httpx.Limits(max_connections=100))


def login() -> None:
    account = {"username": os.environ.get("OSC_USERNAME", "admin"), "password": os.environ.get("OSC_PASSWORD", "admin123")}
    r = http.post(f"{API}/auth/token", data={"grant_type": "password", **account})
    r.raise_for_status()
    http.headers["Authorization"] = f"Bearer {r.json()['access_token']}"


def upload(data: bytes, kind: str) -> dict:
    r = http.post(f"{API}/objects", files={"file": ("bench.bin", data)}, data={"storage_class": kind})
    r.raise_for_status()
    return r.json()


def download(oid: str, size: int) -> None:
    n = 0
    with http.stream("GET", f"{API}/objects/{oid}") as r:
        r.raise_for_status()
        for block in r.iter_raw(MB):
            n += len(block)
    assert n == size


def status() -> dict:
    return http.get(f"{API}/cluster/status").json()


def wait(check, timeout: float = 120) -> dict:
    end = time.time() + timeout
    while not check(s := status()):
        if time.time() > end:
            raise SystemExit(f"timed out: {s}")
        time.sleep(0.1)
    return s


def all_well(s: dict) -> bool:
    return s["workers_alive"] == s["workers_total"] and s["replication_factor_maintained"] and s["chunks"]["over_replicated"] == 0


def compose(*args: str) -> None:
    subprocess.run([*COMPOSE, *args], check=True, capture_output=True, cwd=ROOT)


def timed(fn, *args) -> tuple[float, object]:
    start = time.perf_counter()
    out = fn(*args)
    return time.perf_counter() - start, out


def summary(times: list[float], size: int) -> dict:
    return {"ms": round(statistics.median(times) * 1000, 1), "p95_ms": round(sorted(times)[max(0, int(len(times) * .95) - 1)] * 1000, 1),
            "mb_s": round(size / MB / statistics.median(times), 1), "n": len(times)}


def transfer(classes: list[str]) -> list[dict]:
    rows, kept = [], []
    for size, n in ((4 * KB, 40), (MB, 25), (16 * MB, 10), (64 * MB, 5)):
        data = os.urandom(size)
        for kind in classes:
            upload(data, kind)  # not measured: connections and caches are cold
            ups = [timed(upload, data, kind) for _ in range(n)]
            ids = [o["id"] for _, o in ups]
            downs = [timed(download, i, size)[0] for i in ids]
            o = ups[0][1]
            disk = sum(c["stored_size"] * len(c["replicas"]) for c in o["chunks"] + o["parity_chunks"])
            rows.append({"class": kind, "size": size, "upload": summary([t for t, _ in ups], size), "download": summary(downs, size),
                         "disk_per_byte": round(disk / size, 2)})
            kept.append((rows[-1], ids))
            print(rows[-1], flush=True)
    compose("stop", "worker2")
    try:
        wait(lambda s: s["workers_alive"] == s["workers_total"] - 1)
        for row, ids in kept:  # run with a long REPAIR_DELAY, or repair competes with this
            row["download_worker_down"] = summary([timed(download, i, row["size"])[0] for i in ids], row["size"])
            print(row["class"], row["size"], row["download_worker_down"], flush=True)
    finally:
        compose("start", "worker2")
    return rows


def clients(classes: list[str]) -> list[dict]:
    rows, data = [], os.urandom(8 * MB)
    for kind in classes:
        for n in (1, 4, 16, 64):
            total = max(24, n * 2)
            with ThreadPoolExecutor(n) as pool:
                up, objects = timed(lambda: list(pool.map(lambda _: upload(data, kind), range(total))))
                down, _ = timed(lambda: list(pool.map(lambda o: download(o["id"], len(data)), objects)))
            rows.append({"class": kind, "clients": n, "upload_mb_s": round(total * 8 / up), "download_mb_s": round(total * 8 / down)})
            print(rows[-1], flush=True)
            for o in objects:
                http.delete(f"{API}/objects/{o['id']}")
    return rows


def failure(classes: list[str]) -> list[dict]:
    """For each class alone in the cluster: stop a worker and watch the repair."""
    rows = []
    for kind in classes:
        cleanup()
        before = status()["stored_bytes"]
        data = os.urandom(32 * MB)
        for _ in range(8):
            upload(data, kind)
        s = wait(all_well)
        disk = s["stored_bytes"] - before
        lost = next(w["chunk_copies"] for w in s["workers"] if w["id"] == "worker2")
        read0 = metric("objstore_worker_chunk_ops_total", 'op="get"')
        start = time.time()
        compose("stop", "worker2")
        try:
            wait(lambda s: s["workers_alive"] == s["workers_total"] - 1)
            noticed = time.time()
            s = wait(lambda s: s["repair_starts_in_seconds"] == 0)
            repair = time.time()
            wait(lambda s: s["replication_factor_maintained"])
            done = time.time()
            read = metric("objstore_worker_chunk_ops_total", 'op="get"') - read0
        finally:
            compose("start", "worker2")
        rows.append({"class": kind, "data_mb": 256, "disk_mb": round(disk / MB), "chunks_lost": lost, "noticed_s": round(noticed - start, 1),
                     "repair_s": round(done - repair, 1), "chunks_read": round(read), "read_per_lost": round(read / lost, 2),
                     "repair_mb_s": round(lost / max(done - repair, .1))})
        print(rows[-1], flush=True)
        wait(all_well)
    return rows


def metric(name: str, label: str) -> float:
    """Sum of a counter over all workers that answer, except worker2: its counter restarts with it."""
    code = ("import urllib.request,sys\nfor i in (1,3,4,5,6,7,8):\n try: print(urllib.request.urlopen(f'http://worker{i}:9000/metrics',timeout=1).read().decode())\n"
            " except Exception: pass")
    out = subprocess.run([*COMPOSE, "exec", "-T", "client", "python", "-c", code], capture_output=True, text=True, cwd=ROOT).stdout
    return sum(float(line.rsplit(" ", 1)[1]) for line in out.splitlines() if line.startswith(name) and label in line)


def cleanup() -> None:
    while objects := [o for o in http.get(f"{API}/objects", params={"limit": 1000}).json()["objects"] if o["name"] == "bench.bin"]:
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda o: http.delete(f"{API}/objects/{o['id']}"), objects))


def report() -> None:
    def table(title: str, head: list[str], rows: list[list]) -> None:
        print(f"\n**{title}**\n\n| {' | '.join(head)} |\n|{'---|' * len(head)}")
        for row in rows:
            print(f"| {' | '.join(map(str, row))} |")

    def load(what: str):
        for f in sorted(RESULTS.glob(f"{what}-*.json")):
            d = json.loads(f.read_text())
            for row in d["rows"]:
                yield (f"{d['replication_factor']} copies" if row["class"] == "replicated" else f"{d['erasure_code']} coding"), row

    size = lambda n: f"{n // MB} MB" if n >= MB else f"{n // KB} KB"
    speed = lambda r, n: f"{r['mb_s']:.0f} MB/s" if n >= MB else f"{r['ms']} ms"
    rows = sorted(load("transfer"), key=lambda x: (x[1]["size"], x[0]))
    table("One client", ["Object size", "Storage", "Upload", "Download", "Download, one worker dead", "Disk per byte"],
          [[size(r["size"]), k, *(speed(r[c], r["size"]) for c in ("upload", "download", "download_worker_down")), r["disk_per_byte"]] for k, r in rows])
    rows = sorted(load("clients"), key=lambda x: (x[1]["clients"], x[0]))
    table("Many clients, 8 MB objects, total speed", ["Clients", "Storage", "Upload", "Download"],
          [[r["clients"], k, f"{r['upload_mb_s']} MB/s", f"{r['download_mb_s']} MB/s"] for k, r in rows])
    table("Losing one of the workers, 256 MB of data", ["Storage", "Disk used", "Blocks lost", "Noticed after", "Repair took", "Blocks read per lost block"],
          [[k, f"{r['disk_mb']} MB", r["chunks_lost"], f"{r['noticed_s']} s", f"{r['repair_s']} s", r["read_per_lost"]] for k, r in load("failure")])


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("what", choices=["transfer", "clients", "failure", "report"])
    p.add_argument("--label", default="default")
    p.add_argument("--classes", default="replicated,erasure")
    a = p.parse_args()
    if a.what == "report":
        report()
        raise SystemExit
    login()
    wait(all_well)
    try:
        rows = {"transfer": transfer, "clients": clients, "failure": failure}[a.what](a.classes.split(","))
    finally:
        cleanup()
    s = status()
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / f"{a.what}-{a.label}.json").write_text(json.dumps({
        "what": a.what, "label": a.label, "when": time.strftime("%Y-%m-%d %H:%M"), "workers": s["workers_total"],
        "replication_factor": s["replication_factor"], "erasure_code": s["erasure_code"], "rows": rows}, indent=1))
