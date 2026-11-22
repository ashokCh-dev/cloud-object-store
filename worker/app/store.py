"""On-disk chunk store for one worker.

Layout (docs/DESIGN.md, Worker):
    <CHUNK_DIR>/<chunk_id>          chunk bytes
    <CHUNK_DIR>/<chunk_id>.sha256   sha256 hex recorded when the chunk was stored

Writes are atomic: temp file -> fsync -> rename. The sidecar is renamed into
place before the data file, so a data file never exists without its checksum.
All functions here do blocking I/O; call them from a threadpool.
"""
import hashlib
import os
import re
import shutil
import tempfile
from dataclasses import dataclass

from . import config

# "<uuid4>-<5-digit index>", e.g. 1b4e28ba-2fa1-11d2-883f-0016d3cca427-00003.
# Rejecting anything else also blocks path traversal.
CHUNK_ID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-\d{5}$")
SIDECAR = ".sha256"
_TMP_PREFIX = ".tmp-"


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
    os.makedirs(config.CHUNK_DIR, exist_ok=True)
    # Remove temp files left by a crash in the middle of a write.
    for name in os.listdir(config.CHUNK_DIR):
        if name.startswith(_TMP_PREFIX):
            os.remove(os.path.join(config.CHUNK_DIR, name))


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
    _atomic_write(_sidecar_path(chunk_id), actual.encode())
    _atomic_write(_data_path(chunk_id), data)
    _fsync_dir()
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
    for path in (_data_path(chunk_id), _sidecar_path(chunk_id)):
        try:
            os.remove(path)
            existed = True
        except FileNotFoundError:
            pass
    return existed


def _chunk_ids() -> list[str]:
    return sorted(e.name for e in os.scandir(config.CHUNK_DIR) if e.is_file() and is_valid_id(e.name))


def count() -> int:
    return len(_chunk_ids())


def list_chunks(verify: bool = False) -> list[dict]:
    """Describe every stored chunk. With verify=True, re-hash each one and add actual_checksum."""
    out = []
    for chunk_id in _chunk_ids():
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
    return out


def disk_free() -> int:
    return shutil.disk_usage(config.CHUNK_DIR).free
