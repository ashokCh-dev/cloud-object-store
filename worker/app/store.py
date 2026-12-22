"""On-disk chunk store for one worker.

Layout:
    <CHUNK_DIR>/<chunk_id>          chunk bytes
    <CHUNK_DIR>/<chunk_id>.sha256   sha256 hex recorded when the chunk was stored
    <QUARANTINE_DIR>/...            chunks the controller did not recognise, deleted after QUARANTINE_TTL

Writes are atomic: temp file -> fsync -> rename. The sidecar is renamed into
place before the data file, so a data file never exists without its checksum.
All functions here do blocking I/O; call them from a threadpool.
"""
import hashlib
import os
import re
import shutil
import tempfile
import threading
import time
from dataclasses import dataclass

from . import config

# "<uuid4>-<8-digit number>", e.g. 1b4e28ba-2fa1-41d2-883f-0016d3cca427-00000003.
# Rejecting anything else also blocks path traversal.
CHUNK_ID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-\d{8}$")
SIDECAR = ".sha256"
_TMP_PREFIX = ".tmp-"


_lock = threading.Lock()
_count = 0  # stored chunks and their total size, kept up to date so heartbeats need no directory scan
_bytes = 0


class StoreFull(Exception):
    """Storing the chunk would exceed CAPACITY_BYTES."""


class ChecksumMismatch(Exception):
    """The uploaded bytes do not match the checksum the sender declared."""


@dataclass
class ChunkRead:
    data: bytes
    stored_checksum: str | None
    actual_checksum: str

    @property
    def valid(self) -> bool:
        return self.stored_checksum is not None and self.stored_checksum == self.actual_checksum


def is_valid_id(chunk_id: str) -> bool:
    return bool(CHUNK_ID_RE.match(chunk_id))


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _data_path(chunk_id: str) -> str:
    return os.path.join(config.CHUNK_DIR, chunk_id)


def _sidecar_path(chunk_id: str) -> str:
    return _data_path(chunk_id) + SIDECAR


def init() -> None:
    global _count, _bytes
    os.makedirs(config.CHUNK_DIR, exist_ok=True)
    os.makedirs(config.QUARANTINE_DIR, exist_ok=True)
    # Remove temp files left by a crash in the middle of a write.
    for name in os.listdir(config.CHUNK_DIR):
        if name.startswith(_TMP_PREFIX):
            os.remove(os.path.join(config.CHUNK_DIR, name))
    sizes = [_size(c) for c in _chunk_ids()]
    _count, _bytes = len(sizes), sum(sizes)


def _size(chunk_id: str) -> int | None:
    try:
        return os.path.getsize(_data_path(chunk_id))
    except FileNotFoundError:
        return None


def _account(before: int | None, after: int | None) -> None:
    """Update the totals after a chunk's file changed size, appeared or disappeared (None)."""
    global _count, _bytes
    with _lock:
        _count += (after is not None) - (before is not None)
        _bytes += (after or 0) - (before or 0)


def _atomic_write(path: str, data: bytes) -> None:
    fd, tmp = tempfile.mkstemp(prefix=_TMP_PREFIX, dir=config.CHUNK_DIR)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise


def _fsync_dir() -> None:
    fd = os.open(config.CHUNK_DIR, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write(chunk_id: str, data: bytes, declared_checksum: str) -> str:
    """Store a chunk after checking its bytes against the declared sha256. Returns the checksum."""
    actual = sha256_hex(data)
    if actual != declared_checksum.lower():
        raise ChecksumMismatch(f"declared {declared_checksum}, received data hashes to {actual}")
    before = _size(chunk_id)
    if config.CAPACITY_BYTES and _bytes - (before or 0) + len(data) > config.CAPACITY_BYTES:
        raise StoreFull(f"the worker's limit of {config.CAPACITY_BYTES} bytes is reached")
    _atomic_write(_sidecar_path(chunk_id), actual.encode())
    _atomic_write(_data_path(chunk_id), data)
    _fsync_dir()
    _account(before, len(data))
    return actual


def _stored_checksum(chunk_id: str) -> str | None:
    try:
        with open(_sidecar_path(chunk_id)) as f:
            return f.read().strip() or None
    except FileNotFoundError:
        return None


def read(chunk_id: str) -> ChunkRead | None:
    """Read a chunk and re-hash it. Returns None if the chunk does not exist."""
    try:
        with open(_data_path(chunk_id), "rb") as f:
            data = f.read()
    except FileNotFoundError:
        return None
    return ChunkRead(data=data, stored_checksum=_stored_checksum(chunk_id), actual_checksum=sha256_hex(data))


def delete(chunk_id: str) -> bool:
    """Delete a chunk and its sidecar. Returns False if the chunk did not exist."""
    existed = False
    size = _size(chunk_id)
    for path in (_data_path(chunk_id), _sidecar_path(chunk_id)):
        try:
            os.remove(path)
            existed = True
        except FileNotFoundError:
            pass
    if size is not None:
        _account(size, None)
    return existed


def quarantine(chunk_id: str) -> bool:
    """Move a chunk aside. Returns False if it is not stored here."""
    size = _size(chunk_id)
    if size is None:
        return False
    os.utime(_data_path(chunk_id))  # the time it was set aside decides when it is deleted
    for path in (_sidecar_path(chunk_id), _data_path(chunk_id)):
        if os.path.exists(path):
            os.replace(path, os.path.join(config.QUARANTINE_DIR, os.path.basename(path)))
    _account(size, None)
    return True


def restore(chunk_id: str) -> bool:
    """Bring a chunk back from quarantine. Returns False if it is not there."""
    source = os.path.join(config.QUARANTINE_DIR, chunk_id)
    if not os.path.exists(source):
        return False
    before = _size(chunk_id)
    if os.path.exists(source + SIDECAR):
        os.replace(source + SIDECAR, _sidecar_path(chunk_id))
    os.replace(source, _data_path(chunk_id))
    _account(before, _size(chunk_id))
    return True


def expire_quarantine() -> int:
    """Delete chunks that have been in quarantine for longer than QUARANTINE_TTL."""
    removed = 0
    for e in os.scandir(config.QUARANTINE_DIR):
        if is_valid_id(e.name) and e.stat().st_mtime < time.time() - config.QUARANTINE_TTL:
            os.remove(e.path)
            if os.path.exists(e.path + SIDECAR):
                os.remove(e.path + SIDECAR)
            removed += 1
    return removed


def _chunk_ids() -> list[str]:
    return sorted(e.name for e in os.scandir(config.CHUNK_DIR) if e.is_file() and is_valid_id(e.name))


def count() -> int:
    return _count


def used_bytes() -> int:
    return _bytes


def list_chunks(after: str = "", limit: int = 1000, verify: bool = False) -> tuple[list[dict], bool]:
    """Describe up to `limit` chunks with ids greater than `after`, in order, and whether they are the last ones.

    With verify=True, re-hash each one and add actual_checksum.
    """
    ids = [c for c in _chunk_ids() if c > after]
    out: list[dict] = []
    for chunk_id in ids:
        if len(out) == limit:
            return out, False
        path = _data_path(chunk_id)
        try:
            entry = {
                "chunk_id": chunk_id,
                "size": os.path.getsize(path),
                "stored_checksum": _stored_checksum(chunk_id),
            }
            if verify:
                with open(path, "rb") as f:
                    entry["actual_checksum"] = sha256_hex(f.read())
        except FileNotFoundError:
            continue  # deleted while we were listing
        out.append(entry)
    return out, True


def disk_free() -> int:
    free = shutil.disk_usage(config.CHUNK_DIR).free
    return max(0, min(free, config.CAPACITY_BYTES - _bytes)) if config.CAPACITY_BYTES else free


def capacity() -> int:
    """How much this worker could store in total: what is free plus what it already uses."""
    return config.CAPACITY_BYTES or shutil.disk_usage(config.CHUNK_DIR).free + _bytes
