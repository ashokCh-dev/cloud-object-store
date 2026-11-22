import io

import pytest

from app.chunking import chunk_id, expected_chunk_count, index_of, iter_chunks, object_id_of, read_chunk

MB = 1024 * 1024
OID = "1b4e28ba-2fa1-41d2-883f-0016d3cca427"


def chunks_of(data: bytes, size: int = MB) -> list[tuple[int, bytes]]:
    return list(iter_chunks(io.BytesIO(data), size))


def test_empty_object_has_no_chunks():
    assert chunks_of(b"") == []
    assert expected_chunk_count(0, MB) == 0


def test_smaller_than_one_chunk():
    out = chunks_of(b"hello")
    assert out == [(0, b"hello")]


def test_exactly_one_chunk():
    data = bytes(range(256)) * (MB // 256)
    out = chunks_of(data)
    assert len(out) == 1 and out[0][1] == data


def test_exact_multiple_has_no_empty_trailing_chunk():
    data = b"a" * (3 * MB)
    out = chunks_of(data)
    assert [len(c) for _, c in out] == [MB, MB, MB]
    assert expected_chunk_count(len(data), MB) == 3


def test_last_chunk_smaller_and_order_preserved():
    data = bytes(i % 251 for i in range(int(5.5 * MB)))
    out = chunks_of(data)
    assert [i for i, _ in out] == list(range(6))
    assert [len(c) for _, c in out] == [MB] * 5 + [MB // 2]
    assert b"".join(c for _, c in out) == data
    assert expected_chunk_count(len(data), MB) == 6


class Trickle(io.RawIOBase):
    """A stream that returns at most 7 bytes per read, like a slow socket."""

    def __init__(self, data: bytes):
        self._buf = io.BytesIO(data)

    def readable(self):
        return True

    def read(self, n=-1):
        return self._buf.read(min(n, 7) if n and n > 0 else 7)


def test_short_reads_still_give_full_chunks():
    data = bytes(range(100)) * 10  # 1000 bytes
    out = list(iter_chunks(Trickle(data), 300))
    assert [len(c) for _, c in out] == [300, 300, 300, 100]
    assert b"".join(c for _, c in out) == data


def test_read_chunk_rejects_bad_size():
    with pytest.raises(ValueError):
        read_chunk(io.BytesIO(b"x"), 0)


def test_chunk_id_round_trip():
    cid = chunk_id(OID, 42)
    assert cid == f"{OID}-00042"
    assert object_id_of(cid) == OID
    assert index_of(cid) == 42


def test_chunk_id_matches_worker_validation():
    # Same regex the worker uses (worker/app/store.py).
    import re

    worker_re = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-\d{5}$")
    assert worker_re.match(chunk_id(OID, 0))
    assert worker_re.match(chunk_id(OID, 99999))


def test_chunk_index_out_of_range():
    with pytest.raises(ValueError):
        chunk_id(OID, 100000)
    with pytest.raises(ValueError):
        chunk_id(OID, -1)
