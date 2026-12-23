"""High availability: several controllers, of which one leads. Off unless CONTROLLERS names more than one.

raft.py decides who leads and in which order changes happen, journal.py stores them. This module
connects both to the network and enforces three rules:

  - Nothing leaves before it is safe. The leader changes its own database at once, but an answer to a
    client, or a deletion on a worker, waits in confirmed() until a majority has stored every change
    made so far, and until it is certain that no other leader exists.
  - Every call to a worker carries the leader's term, and workers refuse older terms. So a leader that
    was frozen or cut off cannot delete anything after another one took over.
  - A leader that loses its position starts its process again. No memory of it can mislead anybody.

The other controllers pass all requests on to the leader, so clients may talk to any of them.
"""
import asyncio
import contextlib
import json
import logging
import os
import sys
import time

import httpx
from starlette.responses import JSONResponse

from . import config, db, tls
from .raft import LEASE, Raft

log = logging.getLogger("controller.ha")

ENABLED = len(config.CONTROLLERS) > 1
CONFIRM_TIMEOUT = 8.0
RELAYED = b"x-relayed-by"

raft: Raft | None = None
ready = False  # this controller leads and has finished starting
_client: httpx.AsyncClient | None = None
_loop: asyncio.AbstractEventLoop | None = None
_tasks: set[asyncio.Task] = set()
_progress: asyncio.Condition
_lead = None  # coroutine function that starts the controller's work


def clock() -> float:
    """Goes on while a computer sleeps, unlike time.monotonic(), so a lease cannot survive a closed lid."""
    return time.clock_gettime(time.CLOCK_BOOTTIME) if hasattr(time, "CLOCK_BOOTTIME") else time.monotonic()


class _Vote:
    path = os.path.join(config.DATA_DIR, "raft.json")

    def load(self):
        try:
            with open(self.path) as f:
                return tuple(json.load(f))
        except FileNotFoundError:
            return 0, None, False

    def save(self, *state) -> None:
        with open(self.path + ".tmp", "w") as f:
            json.dump(state, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(self.path + ".tmp", self.path)
        fd = os.open(config.DATA_DIR, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def term() -> int:
    return raft.term if raft else 0


async def start(lead) -> None:
    global raft, _client, _loop, _progress, _lead
    if config.CONTROLLER_ID not in config.CONTROLLERS:
        raise SystemExit(f"CONTROLLER_ID must be one of {', '.join(config.CONTROLLERS)}")
    if not (config.MASTER_KEY and config.JWT_SECRET and config.INTERNAL_TOKEN):
        raise SystemExit("several controllers must share their secrets: set MASTER_KEY, JWT_SECRET and INTERNAL_TOKEN")
    _loop, _lead, _progress = asyncio.get_running_loop(), lead, asyncio.Condition()
    _client = httpx.AsyncClient(timeout=httpx.Timeout(5.0, connect=1.0), headers={"X-Internal-Token": config.INTERNAL_TOKEN},
                                verify=tls.context(), trust_env=False, limits=httpx.Limits(max_connections=None, max_keepalive_connections=64))
    raft = Raft(config.CONTROLLER_ID, list(config.CONTROLLERS), db.journal, _Vote(), clock())
    db.journal.on_write = lambda: _loop.call_soon_threadsafe(_written)
    _spawn(_ticking())


async def stop() -> None:
    for t in list(_tasks):
        t.cancel()
    await asyncio.gather(*_tasks, return_exceptions=True)
    if _client:
        await _client.aclose()


def _spawn(coro) -> None:
    t = asyncio.create_task(coro)
    _tasks.add(t)
    t.add_done_callback(_done)


def _done(t: asyncio.Task) -> None:
    _tasks.discard(t)
    if not t.cancelled() and t.exception():
        log.critical("this controller cannot go on", exc_info=t.exception())
        restart("an unexpected error")


def outranked(term: int) -> None:
    """A worker refused a call because it has seen a newer leader. The terms can also be behind the
    workers' after a restored backup, so go on from there."""
    raft.outranked(term)
    restart(f"a worker obeys the leader of term {term}")


def restart(why: str) -> None:
    """Begin again as a new process with the same id, so that nothing is left of the old role."""
    log.warning("starting again: %s", why)
    sys.stdout.flush()
    sys.stderr.flush()
    os.execv(sys.executable, [sys.executable, "-m", "app.serve"])


# ---------------------------------------------------------------- consensus

async def _ticking() -> None:
    last_compact = clock()
    while True:
        raft.tick(clock())
        _act()
        if clock() - last_compact > 30:
            last_compact = clock()
            db.journal.compact(raft.commit)
        await asyncio.sleep(0.05)


def _written() -> None:
    raft.kick(clock())
    _act()


_role = "follower"
_followed: tuple[str | None, asyncio.Event] = (None, asyncio.Event())  # the leader, and an event for when it is no longer
_seen_commit = 0
_copying = False


def _act() -> None:
    """Do what the last step of the consensus asks for."""
    global _role, _followed, _seen_commit, _copying
    if raft.deposed:
        restart("another controller leads" if raft.leader else "this controller no longer leads")
    out, raft.outbox = raft.outbox, []
    for peer, m in out:
        _spawn(_post(peer, m))
    if raft.commit != _seen_commit:
        _seen_commit = raft.commit
        _spawn(_notify())
    if raft.leader != _followed[0]:
        _followed[1].set()
        _followed = (raft.leader, asyncio.Event())
    if raft.role != _role:
        _role = raft.role
        log.info("%s in term %d", {"leader": "elected leader", "candidate": "no leader; asking for votes"}.get(_role, f"following {raft.leader}"), raft.term)
        if _role == "leader":
            _spawn(_take_over())
    if raft.rebuild and not _copying:
        _copying = True
        _spawn(_copy_leader())


async def _notify() -> None:
    async with _progress:
        _progress.notify_all()


async def _post(peer: str, m: dict) -> None:
    answer = None
    with contextlib.suppress(httpx.HTTPError, ValueError):
        r = await _client.post(f"{config.CONTROLLERS[peer]}/internal/raft/message", json=m, timeout=httpx.Timeout(5.0, connect=1.0))
        if r.status_code == 200:
            answer = r.json()
    raft.reply(peer, m, answer, clock())
    _act()


def receive(m: dict) -> dict:
    """A message from another controller. Returns the answer to it."""
    answer = raft.receive(m, clock())
    # A new role takes effect after the answer is on its way.
    asyncio.get_running_loop().call_soon(_act)
    return answer


async def _take_over() -> None:
    global ready
    if not await confirmed():
        return  # deposed again before anything happened
    await _lead()
    ready = True
    log.info("leading the cluster in term %d", raft.term)


async def confirmed(timeout: float = CONFIRM_TIMEOUT) -> bool:
    """Wait until a majority has stored every change made so far, and this controller certainly leads."""
    if not ENABLED:
        return True
    idx, end = db.journal.last[0], clock() + timeout
    while not (raft.commit >= idx and raft.lease(clock())):
        left = end - clock()
        if left <= 0 or raft.role != "leader":
            return False
        with contextlib.suppress(asyncio.TimeoutError):
            async with _progress:
                if raft.commit < idx:
                    await asyncio.wait_for(_progress.wait(), min(left, 0.25))
                    continue
            await asyncio.sleep(0.05)  # stored, but the lease has to be renewed by the next heartbeat
    return True


# ---------------------------------------------------------------- copying the whole database

async def _until_replaced(leader: str, work) -> bool:
    """Do something with the leader, but give up when it is replaced: it may be frozen and never answer."""
    work = asyncio.create_task(work)
    replaced = asyncio.create_task(_followed[1].wait() if _followed[0] == leader else asyncio.sleep(0))
    try:
        await asyncio.wait({work, replaced}, return_when=asyncio.FIRST_COMPLETED)
        if work.done():
            work.result()
            return True
        return False
    finally:
        work.cancel()
        replaced.cancel()
        await asyncio.gather(work, replaced, return_exceptions=True)


async def _copy_leader() -> None:
    global _copying
    term, leader, path = raft.term, raft.leader, config.DB_PATH + ".new"
    try:
        log.warning("this database does not fit the leader's; copying it from %s", leader)
        async def fetch():
            async with _client.stream("GET", f"{config.CONTROLLERS[leader]}/internal/raft/copy", params={"term": term}, timeout=60) as r:
                r.raise_for_status()
                with open(path, "wb") as f:
                    async for block in r.aiter_bytes():
                        await asyncio.to_thread(f.write, block)
                    f.flush()
                    await asyncio.to_thread(os.fsync, f.fileno())
        if await _until_replaced(leader, fetch()) and raft.term == term and raft.rebuild:
            db.replace_with(path)
            raft.rebuilt()
            log.info("copied the database up to change %d", db.journal.last[0])
    except (httpx.HTTPError, KeyError) as e:
        log.warning("copying failed: %r", e)
        await asyncio.sleep(1)
    except db.OtherCluster as e:
        log.critical("%s", e)
        await asyncio.sleep(30)
    finally:
        _copying = False


# ---------------------------------------------------------------- requests

_LOCAL = ("/internal/raft/", "/health", "/metrics")
_HOP = {b"connection", b"keep-alive", b"transfer-encoding", b"te", b"trailer", b"upgrade", b"proxy-authorization", b"proxy-authenticate"}


class Gate:
    """The outermost layer: lets the leader answer only what is confirmed, and relays to the leader elsewhere."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if not ENABLED or scope["type"] != "http" or scope["path"].startswith(_LOCAL):
            return await self.app(scope, receive, send)
        headers = dict(scope["headers"])
        if not ready:
            leader = raft.leader if raft else None
            if leader and leader != raft.me and RELAYED not in headers:
                return await _relay(leader, scope, receive, send)
            return await _refuse(scope, receive, send, "no controller leads at the moment")
        refused = False

        async def answering(message):
            nonlocal refused
            if message["type"] == "http.response.start" and not await confirmed():
                refused = True
                await _refuse(scope, receive, send, "the change could not be confirmed by a majority of the controllers; it may or may not have happened", "unconfirmed")
            if not refused:
                await send(message)
        await self.app(scope, receive, answering)


async def _refuse(scope, receive, send, why: str, code: str = "no_leader") -> None:
    """no_leader: nothing happened. unconfirmed: a change may have happened."""
    await JSONResponse({"error": code, "message": why + "; try again in a few seconds"}, 503,
                       {"Retry-After": "2", "Connection": "close"})(scope, receive, send)


async def _relay(leader: str, scope, receive, send) -> None:
    started = False

    async def sending(message):
        nonlocal started
        started = True
        await send(message)

    if await _until_replaced(leader, _pass_on(leader, scope, receive, sending)):
        return
    if started:
        raise ConnectionError(f"{leader} was replaced during its answer")  # the client sees a broken connection
    await _refuse(scope, receive, send, f"the leading controller {leader} was replaced before it answered", "unconfirmed")


async def _pass_on(leader: str, scope, receive, send) -> None:
    headers = [(k, v) for k, v in scope["headers"] if k not in _HOP and k != b"expect"] + [(RELAYED, raft.me.encode())]
    has_body = any(k in (b"content-length", b"transfer-encoding") for k, _ in scope["headers"])
    gone = asyncio.Event()

    async def body():
        while True:
            m = await receive()
            if m["type"] == "http.disconnect":
                gone.set()
                raise httpx.ReadError("the client went away")
            yield m["body"]
            if not m.get("more_body"):
                return

    async def watch():
        while (await receive())["type"] != "http.disconnect":
            pass
        gone.set()

    url = httpx.URL(config.CONTROLLERS[leader]).copy_with(raw_path=scope["raw_path"] + (b"?" + scope["query_string"] if scope["query_string"] else b""))
    request = httpx.Request(scope["method"], url, headers=headers, content=body() if has_body else None,
                            extensions={"timeout": httpx.Timeout(60.0, connect=1.0).as_dict()})
    try:
        r = await _client.send(request, stream=True)
    except httpx.HTTPError as e:
        if gone.is_set():
            return
        log.warning("relaying to %s failed: %r", leader, e)
        nothing_sent = isinstance(e, (httpx.ConnectError, httpx.ConnectTimeout))
        return await _refuse(scope, receive, send, f"the leading controller {leader} does not answer", "no_leader" if nothing_sent else "unconfirmed")
    watcher = asyncio.create_task(watch())
    try:
        await send({"type": "http.response.start", "status": r.status_code, "headers": [(k.lower(), v) for k, v in r.headers.raw if k.lower() not in _HOP]})
        async for block in r.aiter_raw():
            if gone.is_set():
                break
            await send({"type": "http.response.body", "body": block, "more_body": True})
        await send({"type": "http.response.body", "body": b""})
    finally:
        watcher.cancel()
        await r.aclose()


def describe() -> list[dict]:
    """For the status page."""
    if not ENABLED:
        return []
    now, last = clock(), db.journal.last[0]
    return [{"id": c, "url": url, "role": "leader" if c == raft.me else "follower",
             "alive": c == raft.me or now - raft.acked.get(c, -1e9) < 2 * LEASE,
             "changes_behind": 0 if c == raft.me else max(0, last - raft.match.get(c, 0))} for c, url in config.CONTROLLERS.items()]
