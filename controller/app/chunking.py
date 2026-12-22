"""Splitting objects into fixed-size chunks. No I/O of its own."""
from typing import AsyncIterable, AsyncIterator

# Chunk ids are "<object_id>-<seq:08d>". seq is unique within the object, so re-uploading a
# part never reuses the id of a chunk that is still referenced. The worker validates this shape.
SEQ_DIGITS = 8


def chunk_id(object_id: str, seq: int) -> str:
    if not 0 <= seq < 10**SEQ_DIGITS:
        raise ValueError(f"chunk number {seq} out of range")
    return f"{object_id}-{seq:0{SEQ_DIGITS}d}"


def object_id_of(cid: str) -> str:
    return cid.rsplit("-", 1)[0]


def seq_of(cid: str) -> int:
    return int(cid.rsplit("-", 1)[1])


async def rechunk(source: AsyncIterable[bytes], chunk_size: int) -> AsyncIterator[bytes]:
    """Regroup blocks of any size into chunks of exactly chunk_size (the last may be smaller).

    An empty stream yields nothing: a 0-byte object has 0 chunks.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    buf = bytearray()
    async for block in source:
        buf += block
        while len(buf) >= chunk_size:
            yield bytes(buf[:chunk_size])
            del buf[:chunk_size]
    if buf:
        yield bytes(buf)


def expected_chunk_count(size: int, chunk_size: int) -> int:
    return -(-size // chunk_size)
