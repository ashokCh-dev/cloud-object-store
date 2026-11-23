#!/usr/bin/env python3
"""osc — command-line client for the Mini Distributed Cloud Object Store.

Talks only to the controller ($CONTROLLER_URL); it never needs to know where
chunks are stored (spec §5.2). Run inside the client container:

    docker compose exec client osc upload big.bin --meta owner=ashok
    docker compose exec client osc download <id> -o copy.bin
    docker compose exec client osc chunks <id>
    docker compose exec client osc status

Authentication: log in once with `osc login` (OAuth2 password grant). The JWT access
token is kept in $OSC_TOKEN_FILE (default /tmp/osc-token.json, so each client container
has its own login). Alternatively set OSC_USERNAME and OSC_PASSWORD: osc then logs in by
itself (OAuth2 client_credentials grant) whenever it has no valid token.
"""
import hashlib
import json
import os
import sys
import time
from typing import Optional

import httpx
import typer

CONTROLLER_URL = os.environ.get("CONTROLLER_URL", "http://localhost:8000").rstrip("/")
API = f"{CONTROLLER_URL}/api/v1"
TOKEN_FILE = os.environ.get("OSC_TOKEN_FILE", "/tmp/osc-token.json")

app = typer.Typer(
    help="Client for the Mini Distributed Cloud Object Store.",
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


def get_token(data: dict, auth: tuple[str, str] | None = None) -> httpx.Response:
    try:
        return httpx.post(f"{API}/auth/token", data=data, auth=auth, timeout=30)
    except httpx.HTTPError as e:
        fail(f"controller unreachable at {CONTROLLER_URL}: {e}")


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
    timeout = kwargs.pop("timeout", 60)
    ensure_token()
    for attempt in range(2):
        try:
            r = httpx.request(method, f"{API}{path}", timeout=timeout, headers=auth_headers(), **kwargs)
        except httpx.HTTPError as e:
            fail(f"controller unreachable at {CONTROLLER_URL}: {e}")
        if r.status_code == 401 and attempt == 0 and auto_login():
            for v in kwargs.values():  # rewind uploaded files before resending
                if isinstance(v, dict):
                    for item in v.values():
                        f = item[1] if isinstance(item, tuple) and len(item) > 1 else None
                        if hasattr(f, "seek"):
                            f.seek(0)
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
    typer.echo(f"Checksum       sha256:{m['checksum']}")
    typer.echo(f"Chunks         {m['num_chunks']} x {human_size(m['chunk_size'])} max")
    typer.echo(f"Created        {m['created_at']}")
    typer.echo(f"Modified       {m['modified_at']}")
    typer.echo(f"Owner          {m.get('owner') or '-'}")
    if m["custom_metadata"]:
        typer.echo("Custom metadata")
        width = max(len(k) for k in m["custom_metadata"])
        for k, v in m["custom_metadata"].items():
            typer.echo(f"  {k:<{width}}  {v}")
    else:
        typer.echo("Custom metadata  (none)")


def print_chunks(m: dict) -> None:
    typer.echo(f"{m['name']}  ({m['size']} bytes, {m['num_chunks']} chunks, replication factor 2)")
    typer.echo(f"{'#':>3}  {'chunk id':<44} {'size':>9}  {'sha256':<12}  copies (* = read first)")
    for c in m["chunks"]:
        copies = []
        for i, r in enumerate(c["replicas"]):
            good = r["state"] == "ok" and r["worker_status"] == "alive"
            label = r["worker_id"] if good else f"{r['worker_id']}({r['state']},{r['worker_status']})"
            copies.append(("*" if i == 0 and good else " ") + color_state(label, good))
        n_good = sum(r["state"] == "ok" and r["worker_status"] == "alive" for r in c["replicas"])
        flag = "" if n_good == 2 else color_state(f"  <- {n_good} available", False)
        typer.echo(f"{c['index']:>3}  {c['id']:<44} {c['size']:>9}  {c['checksum'][:12]}  {'  '.join(copies)}{flag}")
    per_worker: dict[str, int] = {}
    for c in m["chunks"]:
        for r in c["replicas"]:
            per_worker[r["worker_id"]] = per_worker.get(r["worker_id"], 0) + 1
    typer.echo("copies per worker: " + ", ".join(f"{w}={n}" for w, n in sorted(per_worker.items())))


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
    try:
        r = httpx.get(f"{CONTROLLER_URL}/health", timeout=5)
    except httpx.HTTPError as e:
        fail(f"controller unreachable at {CONTROLLER_URL}: {e}")
    if not emit(r.json()):
        typer.echo(f"controller OK at {CONTROLLER_URL}: {r.json()}")


@app.command()
def upload(
    path: str = typer.Argument(..., help="File to upload"),
    meta: list[str] = typer.Option([], "--meta", "-m", help="Custom metadata key=value (repeatable)"),
    content_type: Optional[str] = typer.Option(None, "--type", help="Override the content type"),
    show_chunks: bool = typer.Option(False, "--chunks", help="Also print where each chunk was stored"),
    quiet: bool = typer.Option(False, "--quiet", "-q", help="Print only the new object id (for scripts)"),
) -> None:
    """Upload a file (POST /api/v1/objects)."""
    if not os.path.isfile(path):
        fail(f"no such file: {path}")
    data = {"metadata": json.dumps(parse_pairs(meta))} if meta else {}
    with open(path, "rb") as f:
        files = {"file": (os.path.basename(path), f, content_type) if content_type else (os.path.basename(path), f)}
        r = check(request("POST", "/objects", files=files, data=data, timeout=600), 201)
    m = r.json()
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
    """Download an object (GET /api/v1/objects/{id}) and verify its sha256."""
    h = hashlib.sha256()
    received = 0
    ensure_token()  # streams cannot be retried, so renew an expired token first
    try:
        with httpx.stream("GET", f"{API}/objects/{object_id}", timeout=600, headers=auth_headers()) as r:
            if r.status_code != 200:
                r.read()
                check(r, 200)
            expected_size = int(r.headers.get("content-length", -1))
            expected_sum = r.headers.get("etag", "").strip('"')
            name = output or object_id
            cd = r.headers.get("content-disposition", "")
            if output is None and 'filename="' in cd:
                name = os.path.basename(cd.split('filename="', 1)[1].split('"', 1)[0]) or object_id
            tmp = f"{name}.part"
            with open(tmp, "wb") as f:
                for block in r.iter_bytes():
                    f.write(block)
                    h.update(block)
                    received += len(block)
    except httpx.HTTPError as e:
        if "tmp" in locals() and os.path.exists(tmp):
            os.remove(tmp)
        fail(f"download interrupted after {received} bytes ({e}); the server could not read every chunk")
    if received != expected_size:
        os.remove(tmp)
        fail(f"incomplete download: {received} of {expected_size} bytes")
    if h.hexdigest() != expected_sum:
        os.remove(tmp)
        fail(f"checksum mismatch: got {h.hexdigest()}, object checksum is {expected_sum}")
    os.replace(tmp, name)
    result = {"object_id": object_id, "path": name, "bytes": received, "sha256": h.hexdigest(), "verified": True}
    if not emit(result):
        typer.secho(f"downloaded {object_id} -> {name}", fg=typer.colors.GREEN)
        typer.echo(f"  {received} bytes, sha256 {h.hexdigest()[:16]}... matches the object checksum")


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
    typer.echo(f"{'worker':<9} {'status':<7} {'copies':>6}  {'last heartbeat':>14}")
    for w in s["workers"]:
        label = color_state(w["status"].ljust(7), w["status"] == "alive")
        typer.echo(f"{w['id']:<9} {label} {w['chunk_copies']:>6}  {w['seconds_since_heartbeat']:>12.1f}s")
    typer.echo(f"workers alive: {s['workers_alive']}/{s['workers_total']}   objects: {s['objects']}   chunks: {c['total']}")
    typer.echo(f"chunks: {c['healthy']} healthy, {c['under_replicated']} under-replicated, "
               f"{c['unavailable']} unavailable, {c['over_replicated']} over-replicated; "
               f"corrupt copies: {s['corrupt_replicas']}")
    verdict = "MAINTAINED" if rf_ok else "NOT MAINTAINED"
    extra = ""
    if not rf_ok and s.get("repair_starts_in_seconds"):
        extra = f" (re-replication starts in {s['repair_starts_in_seconds']:.0f}s unless the worker returns)"
    typer.echo(f"replication factor {s['replication_factor']}: " + color_state(verdict, rf_ok) + extra)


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
                   f"{w['corrupt']} corrupt, {w['missing']} missing, {w['orphans_removed']} orphans removed")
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
