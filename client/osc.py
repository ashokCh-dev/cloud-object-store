#!/usr/bin/env python3
"""osc: command-line client for the Distributed Object Store.

Talks only to the controller ($CONTROLLER_URL); it never needs to know where
chunks are stored. Run inside the client container:

    docker compose exec client osc upload big.bin --meta owner=ashok
    docker compose exec client osc download <id> -o copy.bin
    docker compose exec client osc chunks <id>
    docker compose exec client osc status

Authentication: log in once with `osc login` (OAuth2 password grant). The JWT access
token is kept in $OSC_TOKEN_FILE (default /tmp/osc-token.json, so each client container
has its own login). Alternatively set OSC_USERNAME and OSC_PASSWORD: osc then logs in by
itself (OAuth2 client_credentials grant) whenever it has no valid token.

Files over 16 MB are sent in parts. If an upload or download is interrupted, run the same
command again and it continues where it stopped. With TLS and your own certificate authority,
set OSC_CA to the CA certificate.
"""
import hashlib
import json
import os
import ssl
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Optional

import httpx
import typer

# Several controllers are separated by commas. Any of them will do; the next one is tried if one is down.
CONTROLLER_URL = os.environ.get("CONTROLLER_URL", "http://localhost:8000")
URLS = [u.strip().rstrip("/") for u in CONTROLLER_URL.split(",") if u.strip()]
PATIENCE = 30.0 if len(URLS) > 1 else 0.0  # seconds to wait for a new leader
TOKEN_FILE = os.environ.get("OSC_TOKEN_FILE", "/tmp/osc-token.json")
STATE_DIR = os.environ.get("OSC_STATE_DIR", os.path.dirname(TOKEN_FILE) or ".")
VERIFY = ssl.create_default_context(cafile=os.environ["OSC_CA"]) if os.environ.get("OSC_CA") else True

MB = 1024 * 1024
PART_SIZE = 8 * MB  # grows for files that would need more than 10,000 parts
RESUMABLE_FROM = 16 * MB
PARALLEL = 4
ATTEMPTS = 6

app = typer.Typer(
    help="Client for the Distributed Object Store.",
    no_args_is_help=True,
    add_completion=False,
    pretty_exceptions_enable=False,
)
state = {"json": False}


# ---------------------------------------------------------------- helpers

def fail(message: str, code: int = 1) -> None:
    typer.secho(f"error: {message}", fg=typer.colors.RED, err=True)
    raise typer.Exit(code)


# ---------------------------------------------------------------- authentication

def load_token() -> dict | None:
    try:
        with open(TOKEN_FILE) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def save_token(body: dict) -> None:
    fd = os.open(TOKEN_FILE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)  # readable only by us
    with os.fdopen(fd, "w") as f:
        json.dump({"access_token": body["access_token"], "username": body.get("username"),
                   "role": body.get("role"), "expires_at": time.time() + body.get("expires_in", 0)}, f)


def auth_headers() -> dict[str, str]:
    tok = load_token()
    return {"Authorization": f"Bearer {tok['access_token']}"} if tok else {}


def api() -> str:
    return f"{URLS[0]}/api/v1"


def next_controller() -> None:
    URLS[:] = URLS[1:] + URLS[:1]  # in one step, for the threads that read it


def rewind(kwargs: dict) -> None:
    """Uploaded files must be read from the start when a request is sent again."""
    for v in kwargs.values():
        if isinstance(v, dict):
            for item in v.values():
                f = item[1] if isinstance(item, tuple) and len(item) > 1 else None
                if hasattr(f, "seek"):
                    f.seek(0)


def send(method: str, path: str, timeout: float = 60, **kwargs) -> httpx.Response:
    """One request to whichever controller answers. While a new leader is being elected it is repeated,
    unless it might have been carried out already and doing it twice would make a difference."""
    end = time.monotonic() + PATIENCE
    while True:
        r = None
        try:
            r = httpx.request(method, f"{URLS[0]}{path}", timeout=httpx.Timeout(timeout, connect=min(timeout, 3 if PATIENCE else 60)),
                              verify=VERIFY, **kwargs)
            code = r.json().get("error") if r.status_code == 503 else None
            if code not in ("no_leader", "unconfirmed"):
                return r
            harmless = code == "no_leader"
        except (httpx.ConnectError, httpx.ConnectTimeout) as e:
            error, harmless = e, True
        except httpx.HTTPError as e:
            error, harmless = e, False
        if not (harmless or method in ("GET", "PUT")) or time.monotonic() > end:
            if r is not None:
                return r
            fail(f"controller unreachable at {CONTROLLER_URL}: {error}")
        next_controller()
        rewind(kwargs)
        time.sleep(0.5)


def get_token(data: dict, auth: tuple[str, str] | None = None) -> httpx.Response:
    return send("POST", "/api/v1/auth/token", timeout=30, data=data, auth=auth)


def auto_login() -> bool:
    """Log in with OSC_USERNAME/OSC_PASSWORD (client_credentials grant), if they are set."""
    user, secret = os.environ.get("OSC_USERNAME"), os.environ.get("OSC_PASSWORD")
    if not user or not secret:
        return False
    r = get_token({"grant_type": "client_credentials"}, auth=(user, secret))
    if r.status_code != 200:
        return False
    save_token(r.json())
    return True


def ensure_token() -> None:
    tok = load_token()
    if tok is None or tok.get("expires_at", 0) < time.time() + 10:
        auto_login()


def request(method: str, path: str, **kwargs) -> httpx.Response:
    timeout, headers = kwargs.pop("timeout", 60), kwargs.pop("headers", {})
    ensure_token()
    for attempt in range(2):
        r = send(method, f"/api/v1{path}", timeout=timeout, headers={**auth_headers(), **headers}, **kwargs)
        if r.status_code == 401 and attempt == 0 and auto_login():
            rewind(kwargs)
            continue
        return r
    return r


def check(r: httpx.Response, *ok: int) -> httpx.Response:
    if r.status_code in ok:
        return r
    if r.status_code == 401:
        fail("not logged in, or the session expired: run `osc login` (or set OSC_USERNAME/OSC_PASSWORD)")
    if r.status_code == 403:
        fail("permission denied: this command needs an administrator account")
    try:
        body = r.json()
        msg = f"{body.get('error', 'error')}: {body.get('message', r.text)}"
    except ValueError:
        msg = r.text or r.reason_phrase
    fail(f"HTTP {r.status_code} {msg}")


def emit(data) -> bool:
    """Print raw JSON in --json mode. Returns True if the caller should skip human output."""
    if state["json"]:
        typer.echo(json.dumps(data, indent=2))
        return True
    return False


def human_size(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.2f} {unit}"
        n /= 1024


def parse_pairs(pairs: list[str]) -> dict[str, str]:
    out = {}
    for p in pairs:
        if "=" not in p:
            fail(f"expected key=value, got '{p}'")
        k, v = p.split("=", 1)
        out[k] = v
    return out


def color_state(text: str, good: bool) -> str:
    return typer.style(text, fg=typer.colors.GREEN if good else typer.colors.RED, bold=not good)


def print_metadata(m: dict) -> None:
    typer.echo(f"Object ID      {m['id']}")
    typer.echo(f"Name           {m['name']}")
    typer.echo(f"Size           {m['size']} bytes ({human_size(m['size'])})")
    typer.echo(f"Content type   {m['content_type']}")
    kind = {"client": " (declared by the client)", "composite": " (of the parts' checksums)"}.get(m["checksum_type"], "")
    typer.echo(f"Checksum       sha256:{m['checksum']}{kind}")
    typer.echo(f"Encrypted      {'yes' if m['encrypted'] else 'no'}")
    typer.echo(f"Storage class  {m['storage_class']} (chosen by the {m['storage_class_chosen_by']})")
    typer.echo(f"Chunks         {m['num_chunks']} x {human_size(m['chunk_size'])} max")
    typer.echo(f"Created        {m['created_at']}")
    typer.echo(f"Modified       {m['modified_at']}")
    typer.echo(f"Owner          {m.get('owner') or '-'}")
    if m["bucket"]:
        typer.echo(f"S3 location    s3://{m['bucket']}/{m['key']}")
    if m["custom_metadata"]:
        typer.echo("Custom metadata")
        width = max(len(k) for k in m["custom_metadata"])
        for k, v in m["custom_metadata"].items():
            typer.echo(f"  {k:<{width}}  {v}")
    else:
        typer.echo("Custom metadata  (none)")


def print_chunks(m: dict) -> None:
    rf, erasure = m["replication_factor"], m["storage_class"] == "erasure"
    rows = list(m["chunks"])
    for p in m["parity_chunks"]:  # after the data chunks of its stripe
        rows.insert(max(i for i, c in enumerate(rows) if c.get("stripe") == p["stripe"]) + 1, p)
    typer.echo(f"{m['name']}  ({m['size']} bytes, {m['num_chunks']} chunks, " +
               (f"erasure coded, {len(m['parity_chunks'])} parity chunks)" if erasure else f"{rf} copies of each)"))
    typer.echo(f"{'#':>3}  {'chunk id':<45} {'size':>9}  {'sha256':<12}  {'stored on' if erasure else 'copies (* = read first)'}")
    for c in rows:
        copies = []
        for i, r in enumerate(c["replicas"]):
            good = r["state"] == "ok" and r["worker_status"] == "alive"
            label = r["worker_id"] if good else f"{r['worker_id']}({r['state']},{r['worker_status']})"
            copies.append(("*" if i == 0 and good and "stripe" not in c else " ") + color_state(label, good))
        n_good = sum(r["state"] == "ok" and r["worker_status"] == "alive" for r in c["replicas"])
        flag = "" if n_good == (1 if "stripe" in c else rf) else color_state("  <- lost" if n_good == 0 else f"  <- {n_good} available", False)
        typer.echo(f"{c.get('index', 'P'):>3}  {c['id']:<45} {c.get('size', c['stored_size']):>9}  {c['checksum'][:12]}  {'  '.join(copies)}{flag}")
    per_worker: dict[str, int] = {}
    for c in rows:
        for r in c["replicas"]:
            per_worker[r["worker_id"]] = per_worker.get(r["worker_id"], 0) + 1
    typer.echo("copies per worker: " + ", ".join(f"{w}={n}" for w, n in sorted(per_worker.items())))


# ---------------------------------------------------------------- big transfers

def progress(what: str, done: int, total: int) -> None:
    if sys.stderr.isatty() and not state["json"]:
        end = "\n" if done >= total else ""
        typer.echo(f"\r{what} {human_size(done)} of {human_size(total)} ({100 * done // max(total, 1)}%)  {end}", nl=False, err=True)


def pause(attempt: int, r: httpx.Response | None = None) -> None:
    """Exponential backoff, or whatever the server asked for."""
    try:
        time.sleep(float(r.headers["retry-after"]))
    except (AttributeError, KeyError, ValueError):
        time.sleep(min(10, 0.5 * 2 ** attempt))


def read_part(path: str, number: int, part_size: int) -> bytes:
    with open(path, "rb") as f:
        f.seek((number - 1) * part_size)
        return f.read(part_size)


def file_sha256(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def resumable_upload(path: str, content_type: str | None, custom: dict, storage_class: str, stop_after: int = 0) -> dict:
    """Send a file in parallel parts. The upload id is remembered until it is finished."""
    st = os.stat(path)
    part_size = max(PART_SIZE, -(-st.st_size // 10_000 // MB) * MB)
    count = -(-st.st_size // part_size)
    ensure_token()
    me = (load_token() or {}).get("username")
    fingerprint = json.dumps([CONTROLLER_URL, me, os.path.abspath(path), st.st_size, st.st_mtime_ns, content_type, custom, storage_class])
    memo = os.path.join(STATE_DIR, f"osc-upload-{hashlib.sha256(fingerprint.encode()).hexdigest()[:16]}")
    upload_id, there = None, {}
    if os.path.exists(memo):
        with open(memo) as f:
            upload_id = f.read().strip()
        r = request("GET", f"/uploads/{upload_id}")
        if r.status_code == 200:
            there = {p["part"]: p["sha256"] for p in r.json()["parts"]}
        else:  # finished, aborted or expired
            check(r, 404)
            upload_id = None
    if upload_id is None:
        body = {"name": os.path.basename(path), "content_type": content_type, "metadata": custom, "storage_class": storage_class}
        upload_id = check(request("POST", "/uploads", json=body), 201).json()["upload_id"]
        with open(memo, "w") as f:
            f.write(upload_id)
    elif there and not state["json"]:
        typer.echo(f"continuing the upload: {len(there)} of {count} parts are already stored", err=True)

    lock, done, stop = threading.Lock(), 0, threading.Event()

    def send(number: int) -> None:
        nonlocal done
        data = read_part(path, number, part_size)
        digest = hashlib.sha256(data).hexdigest()
        for attempt in range(ATTEMPTS):
            if there.get(number) == digest:
                break
            if stop.is_set():
                return
            r = None
            try:
                r = httpx.put(f"{api()}/uploads/{upload_id}/parts/{number}", content=data, timeout=300, verify=VERIFY,
                              headers={**auth_headers(), "X-Part-SHA256": digest})
                if r.status_code == 200:
                    break
                if r.status_code < 500 and not (r.status_code == 401 and auto_login()):
                    check(r, 200)
            except httpx.HTTPError as e:
                if attempt == ATTEMPTS - 1:
                    fail(f"part {number} could not be sent ({e!r}); run the same command again to continue")
            else:
                if attempt == ATTEMPTS - 1:
                    check(r, 200)
            if r is None or r.status_code >= 500:
                next_controller()
            pause(attempt, r)
        with lock:
            done += len(data)
            progress("uploading", done, st.st_size)

    with ThreadPoolExecutor(PARALLEL + 1) as pool:
        whole = pool.submit(file_sha256, path)
        parts = [pool.submit(send, n) for n in range(1, (stop_after or count) + 1)]
        try:
            for p in parts:
                p.result()
        except BaseException:
            stop.set()
            pool.shutdown(cancel_futures=True)
            raise
        sha = whole.result()
    if stop_after:
        fail(f"interrupted after {stop_after} of {count} parts; run the same command again to continue")
    r = request("POST", f"/uploads/{upload_id}/complete", json={"sha256": sha}, timeout=600)
    if r.status_code == 503 and r.json().get("error") == "unconfirmed":  # the object has the upload's id
        r = request("GET", f"/objects/{upload_id}/metadata")
        if r.status_code == 404:
            r = request("POST", f"/uploads/{upload_id}/complete", json={"sha256": sha}, timeout=600)
    m = check(r, 200, 201).json()
    os.remove(memo)
    return m


def fetch_to(tmp: str, object_id: str, size: int, etag: str) -> None:
    """Fill the file up to size, continuing after the bytes it already has and after dropped connections."""
    attempt = 0
    while (have := os.path.getsize(tmp) if os.path.exists(tmp) else 0) < size or not os.path.exists(tmp):
        ensure_token()
        headers = {**auth_headers(), **({"Range": f"bytes={have}-", "If-Range": etag} if have else {})}
        r, got, reason = None, 0, ""
        try:
            with httpx.stream("GET", f"{api()}/objects/{object_id}", timeout=60, headers=headers, verify=VERIFY) as r:
                if r.status_code not in (200, 206):
                    r.read()
                    if r.status_code != 503 or r.json().get("error") not in ("slow_down", "no_leader", "unconfirmed"):
                        check(r, 200, 206)
                    reason = "the server is busy"
                else:
                    with open(tmp, "ab" if r.status_code == 206 else "wb") as f:
                        for block in r.iter_bytes():
                            f.write(block)
                            got += len(block)
                            progress("downloading", have + got, size)
        except httpx.HTTPError as e:
            reason = str(e) or repr(e)
        attempt = 0 if got else attempt + 1
        if attempt >= ATTEMPTS:
            fail(f"download interrupted at byte {have} of {size} ({reason}); run the same command again to continue")
        if reason:
            next_controller()
            pause(attempt, r)


# ---------------------------------------------------------------- commands

@app.callback()
def main(json_out: bool = typer.Option(False, "--json", help="Print raw JSON responses.")) -> None:
    """Talk to the controller at $CONTROLLER_URL."""
    state["json"] = json_out


@app.command()
def login(
    username: str = typer.Option(..., "--username", "-u", prompt=True, help="Account name"),
    password: str = typer.Option(..., "--password", "-p", prompt=True, hide_input=True, help="Password"),
) -> None:
    """Log in (OAuth2 password grant) and keep the access token for later commands."""
    r = get_token({"grant_type": "password", "username": username, "password": password})
    if r.status_code != 200:
        try:
            msg = r.json().get("error_description") or r.text
        except ValueError:
            msg = r.text
        fail(f"login failed: {msg}")
    body = r.json()
    save_token(body)
    if not emit({k: body[k] for k in ("username", "role", "expires_in")}):
        typer.secho(f"logged in as {body['username']} ({body['role']}); token valid for "
                    f"{body['expires_in'] // 60} minutes", fg=typer.colors.GREEN)


@app.command()
def logout() -> None:
    """Forget the stored access token."""
    try:
        os.remove(TOKEN_FILE)
    except FileNotFoundError:
        pass
    typer.echo("logged out")


@app.command()
def whoami() -> None:
    """Show which account this client is using."""
    me = check(request("GET", "/auth/me"), 200).json()
    if not emit(me):
        if not me["auth_enabled"]:
            typer.echo("authentication is disabled on the controller (everyone has full access)")
        else:
            typer.echo(f"{me['username']} ({me['role']})")


@app.command()
def health() -> None:
    """Check that the controller is up."""
    r = send("GET", "/health", timeout=5)
    if not emit(r.json()):
        typer.echo(f"controller OK at {URLS[0]}: {r.json()}")


@app.command()
def upload(
    path: str = typer.Argument(..., help="File to upload"),
    meta: list[str] = typer.Option([], "--meta", "-m", help="Custom metadata key=value (repeatable)"),
    content_type: Optional[str] = typer.Option(None, "--type", help="Override the content type"),
    show_chunks: bool = typer.Option(False, "--chunks", help="Also print where each chunk was stored"),
    storage_class: str = typer.Option("auto", "--class", "-c", help="auto, replicated or erasure"),
    stop_after: int = typer.Option(0, "--stop-after", hidden=True, help="Give up after this many parts, to show resuming"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Print only the new object id (for scripts)"),
) -> None:
    """Upload a file. Big files go in parts and can be continued after an interruption."""
    if not os.path.isfile(path):
        fail(f"no such file: {path}")
    custom = parse_pairs(meta)
    if os.path.getsize(path) > RESUMABLE_FROM:
        m = resumable_upload(path, content_type, custom, storage_class, stop_after)
    else:
        with open(path, "rb") as f:
            name = os.path.basename(path)
            files = {"file": (name, f, content_type) if content_type else (name, f)}
            data = {"storage_class": storage_class, **({"metadata": json.dumps(custom)} if custom else {})}
            m = check(request("POST", "/objects", files=files, data=data, timeout=600), 201).json()
    if quiet:
        typer.echo(m["id"])
        return
    if emit(m):
        return
    typer.secho(f"uploaded {m['name']} -> {m['id']}", fg=typer.colors.GREEN)
    typer.echo(f"  {m['size']} bytes, {m['num_chunks']} chunks, {m['content_type']}, sha256 {m['checksum'][:16]}...")
    if show_chunks:
        print_chunks(m)


@app.command()
def download(
    object_id: str,
    output: Optional[str] = typer.Option(None, "--output", "-o", help="Where to save (default: original name)"),
) -> None:
    """Download an object and verify its sha256. Continues an interrupted download of the same object."""
    m = check(request("GET", f"/objects/{object_id}/metadata"), 200).json()
    name, size, etag = output or os.path.basename(m["name"]) or object_id, m["size"], f'"{m["etag"]}"'
    # The ETag in the file name means a leftover is only continued if it is of the same data.
    tmp = f"{name}.{hashlib.sha256((object_id + etag).encode()).hexdigest()[:8]}.part"
    resumed = have = os.path.getsize(tmp) if os.path.exists(tmp) else 0
    fetch_to(tmp, object_id, size, etag)
    h = hashlib.sha256()
    with open(tmp, "rb") as f:
        while block := f.read(MB):
            h.update(block)
    verified = m["checksum_type"] != "composite"
    if verified and h.hexdigest() != m["checksum"]:
        os.remove(tmp)
        fail(f"checksum mismatch: got {h.hexdigest()}, object checksum is {m['checksum']}")
    os.replace(tmp, name)
    result = {"object_id": object_id, "path": name, "bytes": size, "sha256": h.hexdigest(), "verified": verified, "resumed_at": resumed}
    if not emit(result):
        typer.secho(f"downloaded {object_id} -> {name}", fg=typer.colors.GREEN)
        if have:
            typer.echo(f"  continued from byte {resumed}")
        typer.echo(f"  {size} bytes, sha256 {h.hexdigest()[:16]}... " +
                   ("matches the object checksum" if verified else "(every chunk was verified by the server)"))


@app.command()
def meta(object_id: str) -> None:
    """Show an object's metadata (GET /api/v1/objects/{id}/metadata)."""
    m = check(request("GET", f"/objects/{object_id}/metadata"), 200).json()
    if not emit(m):
        print_metadata(m)


@app.command("set-meta")
def set_meta(
    object_id: str,
    pairs: list[str] = typer.Argument(None, help="key=value pairs to add or update"),
    remove: list[str] = typer.Option([], "--remove", "-r", help="Key to remove (repeatable)"),
) -> None:
    """Add, update or remove custom metadata (PATCH /api/v1/objects/{id}/metadata)."""
    body: dict = parse_pairs(pairs or [])
    body.update({k: None for k in remove})
    if not body:
        fail("nothing to change: give key=value pairs and/or --remove key")
    m = check(request("PATCH", f"/objects/{object_id}/metadata", json=body), 200).json()
    if not emit(m):
        typer.secho("metadata updated (object data was not re-uploaded)", fg=typer.colors.GREEN)
        print_metadata(m)


@app.command("set-class")
def set_class(object_id: str, storage_class: str = typer.Argument(..., help="auto, replicated or erasure")) -> None:
    """Change how an object is stored, without uploading it again."""
    m = check(request("PUT", f"/objects/{object_id}/storage-class", json={"storage_class": storage_class}, timeout=600), 200).json()
    if not emit(m):
        typer.secho(f"{m['name']} is {m['storage_class']} (chosen by the {m['storage_class_chosen_by']})", fg=typer.colors.GREEN)


@app.command()
def delete(object_id: str) -> None:
    """Delete an object (DELETE /api/v1/objects/{id})."""
    check(request("DELETE", f"/objects/{object_id}"), 204)
    if not emit({"object_id": object_id, "deleted": True}):
        typer.secho(f"deleted {object_id}", fg=typer.colors.GREEN)


@app.command("list")
def list_objects(
    limit: int = typer.Option(50, help="Page size"),
    offset: int = typer.Option(0, help="Skip this many objects"),
) -> None:
    """List stored objects, newest first (GET /api/v1/objects)."""
    body = check(request("GET", "/objects", params={"limit": limit, "offset": offset}), 200).json()
    if emit(body):
        return
    if not body["objects"]:
        typer.echo("no objects stored")
        return
    typer.echo(f"{'object id':<36}  {'size':>12}  {'content type':<26}  {'owner':<10}  name")
    for o in body["objects"]:
        owner = o.get("owner") or "-"
        typer.echo(f"{o['id']:<36}  {o['size']:>12}  {o['content_type'][:26]:<26}  {owner[:10]:<10}  {o['name']}")
    end = body["offset"] + len(body["objects"])
    typer.echo(f"showing {body['offset'] + 1}-{end} of {body['total']}")


@app.command()
def chunks(object_id: str) -> None:
    """Show every chunk of an object and where its copies are stored."""
    m = check(request("GET", f"/objects/{object_id}/metadata"), 200).json()
    if not emit(m["chunks"]):
        print_chunks(m)


@app.command()
def status() -> None:
    """Cluster health: workers, replication state, corrupt copies."""
    s = check(request("GET", "/cluster/status"), 200).json()
    if emit(s):
        return
    c = s["chunks"]
    rf_ok = s["replication_factor_maintained"]
    width = max([9, *(len(w["id"]) for w in s["workers"])])
    typer.echo(f"{'worker':<{width}} {'rack':<10} {'status':<7} {'copies':>6}  {'free':>10}  {'last heartbeat':>14}")
    for w in s["workers"]:
        label = color_state(w["status"].ljust(7), w["status"] == "alive")
        free = human_size(w["disk_free_bytes"]) if w["disk_free_bytes"] is not None else "?"
        typer.echo(f"{w['id']:<{width}} {w['rack'][:10] or '-':<10} {label} {w['chunk_copies']:>6}  {free:>10}  {w['seconds_since_heartbeat']:>13.1f}s")
    typer.echo(f"workers alive: {s['workers_alive']}/{s['workers_total']}   objects: {s['objects']} ({human_size(s['logical_bytes'])}, {human_size(s['stored_bytes'])} on disk)"
               f"   chunks: {c['total']}")
    if s["erasure_code"] and s["storage_classes"]:
        typer.echo("storage classes: " + ", ".join(f"{k} {v['objects']} ({human_size(v['bytes'])})" for k, v in s["storage_classes"].items()))
    typer.echo(f"chunks: {c['healthy']} healthy, {c['under_replicated']} under-replicated, "
               f"{c['unavailable']} unavailable, {c['over_replicated']} over-replicated; "
               f"corrupt copies: {s['corrupt_replicas']}")
    if s.get("controllers"):
        typer.echo("controllers: " + ", ".join(
            f"{c['id']} {'leads' if c['role'] == 'leader' else color_state('follows' if c['alive'] else 'DOWN', c['alive'])}"
            + (f" ({c['changes_behind']} changes behind)" if c["alive"] and c["changes_behind"] else "") for c in s["controllers"]))
    verdict = "MAINTAINED" if rf_ok else "NOT MAINTAINED"
    extra = ""
    if not rf_ok and s.get("repair_starts_in_seconds"):
        extra = f" (repair starts in {s['repair_starts_in_seconds']:.0f}s unless the worker returns)"
    typer.echo(f"replication factor {s['replication_factor']}" + (f", erasure code {s['erasure_code']}" if s["erasure_code"] else "") + ": " + color_state(verdict, rf_ok) + extra)


@app.command()
def events(limit: int = typer.Option(15, "--limit", "-n", help="How many recent events")) -> None:
    """What the system detected and did (failures, repairs, corruption), oldest first."""
    evs = check(request("GET", "/cluster/events", params={"limit": limit}), 200).json()["events"]
    if emit(evs):
        return
    for e in reversed(evs):
        typer.echo(f"{e['ts'][11:23]}  {e['type']:<20}  {e['message']}")


@app.command()
def scrub() -> None:
    """Verify every chunk on every alive worker now, and repair what is found."""
    r = check(request("POST", "/admin/scrub", timeout=600), 200).json()
    if emit(r):
        return
    for w in r["workers"]:
        typer.echo(f"{w['worker_id']}: {w['chunks_on_worker']} chunks checked, {w['verified']} intact, "
                   f"{w['corrupt']} corrupt, {w['missing']} missing, {w['orphans_removed']} leftovers removed, "
                   f"{w['quarantined']} unknown chunks set aside")
    rep = r["repair"]
    typer.echo(f"repair: {rep['corrupt_copies_removed']} corrupt copies removed, {rep['copies_created']} copies created, "
               f"{rep['extra_copies_removed']} extra copies removed ({r['seconds']}s)")


@app.command()
def wait(
    alive: Optional[int] = typer.Option(None, help="Until exactly N workers are alive"),
    maintained: bool = typer.Option(False, "--maintained", help="Until the replication factor is maintained"),
    degraded: bool = typer.Option(False, "--degraded", help="Until the replication factor is NOT maintained"),
    clean: bool = typer.Option(False, "--clean", help="Until there are no corrupt or extra copies"),
    timeout: float = typer.Option(120, help="Give up after this many seconds"),
) -> None:
    """Block until the cluster reaches a state (used by scripts/demo.sh)."""
    start = time.time()
    while True:
        s = check(request("GET", "/cluster/status"), 200).json()
        ok = (
            (alive is None or s["workers_alive"] == alive)
            and (not maintained or s["replication_factor_maintained"])
            and (not degraded or not s["replication_factor_maintained"])
            and (not clean or (s["corrupt_replicas"] == 0 and s["chunks"]["over_replicated"] == 0))
        )
        if ok:
            if not state["json"]:
                typer.echo(f"  (reached after {time.time() - start:.1f}s)")
            return
        if time.time() - start > timeout:
            fail(f"timed out after {timeout:.0f}s waiting for the cluster state")
        time.sleep(0.5)


@app.command()
def uploads(abort: Optional[str] = typer.Option(None, "--abort", help="Abort this unfinished upload")) -> None:
    """List unfinished uploads, or abort one."""
    if abort:
        check(request("DELETE", f"/uploads/{abort}"), 204)
        if not emit({"upload_id": abort, "aborted": True}):
            typer.echo(f"aborted {abort}")
        return
    body = check(request("GET", "/uploads"), 200).json()
    if not emit(body):
        for u in body["uploads"]:
            typer.echo(f"{u['upload_id']}  {u['created_at'][:19]}  {u['name']}")
        if not body["uploads"]:
            typer.echo("no unfinished uploads")


@app.command("s3-key")
def s3_key(delete: Optional[str] = typer.Option(None, "--delete", help="Delete this access key"),
           list_: bool = typer.Option(False, "--list", help="List your access keys instead of making one")) -> None:
    """Create an access key for S3 tools (aws, boto3, rclone)."""
    if delete:
        check(request("DELETE", f"/auth/s3-keys/{delete}"), 204)
        typer.echo(f"deleted {delete}")
    elif list_:
        body = check(request("GET", "/auth/s3-keys"), 200).json()
        if not emit(body):
            for k in body["keys"]:
                typer.echo(f"{k['access_key']}  {k['created_at'][:19]}")
    else:
        k = check(request("POST", "/auth/s3-keys"), 201).json()
        if not emit(k):
            typer.echo(f"export AWS_ACCESS_KEY_ID={k['access_key']}\nexport AWS_SECRET_ACCESS_KEY={k['secret_key']}")
            typer.secho("the secret is not shown again", err=True)


@app.command("forget-worker")
def forget_worker(worker_id: str) -> None:
    """Remove a dead worker that will not come back (administrators)."""
    body = check(request("DELETE", f"/cluster/workers/{worker_id}"), 200).json()
    if not emit(body):
        typer.echo(f"removed {worker_id} ({body['copies_forgotten']} copy records)")


@app.command(hidden=True)
def locate(object_id: str, index: int = 0, position: int = 0) -> None:
    """Print '<worker> <chunk_id>' for one copy of a chunk (position 0 = read first). Used by scripts."""
    m = check(request("GET", f"/objects/{object_id}/metadata"), 200).json()
    try:
        chunk = m["chunks"][index]
        replica = chunk["replicas"][position]
    except IndexError:
        fail(f"object has no chunk {index} with a copy at position {position}")
    typer.echo(f"{replica['worker_id']} {chunk['id']}")


if __name__ == "__main__":
    try:
        app()
    except KeyboardInterrupt:
        sys.exit(130)
