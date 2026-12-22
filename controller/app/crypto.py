"""Encryption at rest (envelope encryption, AES-256-GCM).

Each object gets its own random data key. Chunks are encrypted with it on the controller, so
workers only ever store ciphertext. The data key is stored in the database, encrypted
("wrapped") with the master key. The chunk id is authenticated too, so a chunk cannot be
swapped for another one. Stored chunk = 12-byte nonce + ciphertext + 16-byte tag.
"""
import base64
import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from . import config

OVERHEAD = 28
_master = b""


class DecryptionError(Exception):
    pass


def init() -> None:
    global _master
    raw = config.MASTER_KEY
    if not raw:
        try:
            with open(config.MASTER_KEY_PATH) as f:
                raw = f.read().strip()
        except FileNotFoundError:
            raw = base64.b64encode(os.urandom(32)).decode()
            fd = os.open(config.MASTER_KEY_PATH, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w") as f:
                f.write(raw)
    _master = base64.b64decode(raw)
    if len(_master) != 32:
        raise ValueError("MASTER_KEY must be 32 bytes, base64-encoded")


def seal(key: bytes, data: bytes, context: str) -> bytes:
    nonce = os.urandom(12)
    return nonce + AESGCM(key).encrypt(nonce, data, context.encode())


def unseal(key: bytes, blob: bytes, context: str) -> bytes:
    try:
        return AESGCM(key).decrypt(blob[:12], blob[12:], context.encode())
    except (InvalidTag, ValueError) as e:
        raise DecryptionError(f"cannot decrypt {context}: wrong key or altered data") from e


def new_data_key() -> bytes:
    return os.urandom(32)


def wrap(secret: bytes, context: str) -> bytes:
    return seal(_master, secret, context)


def unwrap(blob: bytes, context: str) -> bytes:
    return unseal(_master, blob, context)
