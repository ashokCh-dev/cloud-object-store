#!/usr/bin/env python3
"""Upload a small object and read an older one, again and again, and show every interruption.

At the end (Ctrl+C, or after --seconds) every confirmed upload is read back and compared.
Needs only Python. Settings: CONTROLLER_URL (separated by commas), ADMIN_PASSWORD.
"""
import argparse
import http.client
import json
import os
import random
import ssl
import time
import urllib.error
import urllib.request

p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--ca")
p.add_argument("--seconds", type=float, default=1e9)
a = p.parse_args()
URLS = os.environ["CONTROLLER_URL"].split(",")
CTX = ssl.create_default_context(cafile=a.ca) if a.ca else None
token = None


def call(method: str, path: str, body: bytes | None = None, kind: str = "", timeout: float = 4) -> bytes:
    """Ask the controller that answered last; after a failure, the next one is asked next time."""
    headers = {"Content-Type": kind} if kind else {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    try:
        with urllib.request.urlopen(urllib.request.Request(URLS[0] + path, body, headers, method=method), timeout=timeout, context=CTX) as r:
            return r.read()
    except (OSError, http.client.HTTPException):
        URLS.append(URLS.pop(0))
        raise


def login() -> None:
    global token
    form = f"grant_type=password&username=admin&password={os.environ['ADMIN_PASSWORD']}"
    token = json.loads(call("POST", "/api/v1/auth/token", form.encode(), "application/x-www-form-urlencoded"))["access_token"]


def upload(data: bytes) -> str:
    b = "----watch"
    body = f'--{b}\r\nContent-Disposition: form-data; name="file"; filename="watch.bin"\r\n\r\n'.encode() + data + f"\r\n--{b}--\r\n".encode()
    return json.loads(call("POST", "/api/v1/objects", body, f"multipart/form-data; boundary={b}"))["id"]


def works(what, *args):
    try:
        return what(*args), None
    except (OSError, http.client.HTTPException, ValueError) as e:
        if isinstance(e, urllib.error.HTTPError) and e.code == 401:
            works(login)
        return None, e


stored: dict[str, bytes] = {}
start = last = time.monotonic()
worst, broken, count, shown = 0.0, False, 0, 0.0
print("writing and reading; now unplug something. Ctrl+C to stop")
try:
    while time.monotonic() - start < a.seconds:
        error = None
        if token is None:
            _, error = works(login)
        if not error:
            data = os.urandom(2000)
            oid, error = works(upload, data)
            if oid:
                stored[oid] = data
        if not error:
            old = random.choice(list(stored))
            got, error = works(call, "GET", f"/api/v1/objects/{old}")
            if got is not None and got != stored[old]:
                raise SystemExit(f"WRONG DATA in {old}")
        now = time.monotonic()
        if error:
            if not broken:
                print(f"{time.strftime('%H:%M:%S')}  interrupted: {error}", flush=True)
            broken = True
            time.sleep(0.3)
            continue
        count += 1
        worst = max(worst, now - last)
        if broken:
            print(f"{time.strftime('%H:%M:%S')}  working again after {now - last:.1f} s, through {URLS[0]}", flush=True)
        elif now - shown > 5:
            print(f"{time.strftime('%H:%M:%S')}  fine, {count} rounds", flush=True)
            shown = now
        broken, last = False, now
        time.sleep(0.1)
except KeyboardInterrupt:
    print()
lost = []
for oid, data in stored.items():
    for _ in range(20):
        got, error = works(call, "GET", f"/api/v1/objects/{oid}")
        if not error or isinstance(error, urllib.error.HTTPError) and error.code == 404:
            break
        time.sleep(0.5)
    if got != data:
        lost.append(oid)
print(f"{len(stored)} confirmed uploads, {len(lost)} of them lost or wrong; longest interruption {worst:.1f} s")
raise SystemExit(bool(lost))
