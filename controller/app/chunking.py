"""Splitting objects into fixed-size chunks (spec §4). Pure functions, no I/O of their own."""
from typing import BinaryIO, Iterator

# Chunk ids are "<object_id>-<idx:05d>". The worker validates this exact shape.
INDEX_DIGITS = 5
MAX_CHUNKS = 10**INDEX_DIGITS  # 100,000 chunks = ~97 GB at 1 MB, far beyond this project


def chunk_id(object_id: str, idx: int) -> str:
    if not 0 <= idx < MAX_CHUNKS:
        raise ValueError(f"chunk index {idx} out of range")
    return f"{object_id}-{idx:0{INDEX_DIGITS}d}"


def object_id_of(chunk_id_: str) -> str:
    """The object id is everything before the last '-'."""
    return chunk_id_.rsplit("-", 1)[0]


def index_of(chunk_id_: str) -> int:
    return int(chunk_id_.rsplit("-", 1)[1])


def read_chunk(f: BinaryIO, chunk_size: int) -> bytes:
    """Read exactly chunk_size bytes, or fewer only at end of file.

    A single f.read(n) may return less than n even before EOF (pipes, sockets),
    so keep reading until the chunk is full or the stream is exhausted.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    parts: list[bytes] = []
    remaining = chunk_size
    while remaining > 0:
        part = f.read(remaining)
        if not part:
            break
        parts.append(part)
        remaining -= len(part)
    return b"".join(parts)


def iter_chunks(f: BinaryIO, chunk_size: int) -> Iterator[tuple[int, bytes]]:
    """Yield (index, data) for each chunk. Every chunk is chunk_size bytes except possibly the last.

    An empty stream yields nothing (a 0-byte object has 0 chunks).
    """
    idx = 0
    while True:
        data = read_chunk(f, chunk_size)
        if not data:
            return
        yield idx, data
        idx += 1
        if len(data) < chunk_size:
            return


def expected_chunk_count(size: int, chunk_size: int) -> int:
    return -(-size // chunk_size)  # ceiling division; 0 for size 0
