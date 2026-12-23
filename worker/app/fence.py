"""Obey only the newest leader when there are several controllers.

Every call carries the leader's term, a number that grows with each election. Once a call with a
higher term arrives, older ones are refused (412), so a controller that was frozen or cut off cannot
change anything here after another one took over. The new leader's calls wait until changes that the
old one had already started are finished, so the two cannot mix.
"""
import asyncio
import os
from contextlib import asynccontextmanager

from . import config

_FILE = os.path.join(config.DATA_DIR, "controller_term")
term = 0
_running: dict[int, int] = {}  # changes in progress, by term
_changed = asyncio.Condition()
_raising = asyncio.Lock()


class Outdated(Exception):
    pass


def init() -> None:
    global term
    try:
        with open(_FILE) as f:
            term = int(f.read())
    except FileNotFoundError:
        term = 0


def _save(value: int) -> None:
    with open(_FILE + ".tmp", "w") as f:
        f.write(str(value))
        f.flush()
        os.fsync(f.fileno())
    os.replace(_FILE + ".tmp", _FILE)
    fd = os.open(config.DATA_DIR, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _check(theirs: int) -> None:
    if theirs < term:
        raise Outdated(f"this worker obeys the controller of term {term}, not {theirs}")


async def admit(theirs: int) -> None:
    """Let a call in, or raise Outdated."""
    global term
    _check(theirs)
    if theirs > term:
        async with _raising:
            if theirs > term:
                await asyncio.to_thread(_save, theirs)  # a restarted worker must remember it
                term = theirs
        _check(theirs)
    async with _changed:
        await _changed.wait_for(lambda: not any(t < theirs for t in _running))


@asynccontextmanager
async def change(theirs: int):
    """Around every change on the disk. The term may have grown while the request's body arrived."""
    _check(theirs)
    _running[theirs] = _running.get(theirs, 0) + 1
    try:
        yield
    finally:
        _running[theirs] -= 1
        if not _running[theirs]:
            del _running[theirs]
        async with _changed:
            _changed.notify_all()
