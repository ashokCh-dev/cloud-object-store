import asyncio

import pytest

from app.chunking import chunk_id, expected_chunk_count, object_id_of, rechunk, seq_of

MB = 1024 * 1024


def split(blocks, size=MB):
    async def run():
        async def source():
            for b in blocks:
                yield b
        return [c async for c in rechunk(source(), size)]
    return asyncio.run(run())


@pytest.mark.parametrize("size", [0, 1, MB - 1, MB, MB + 1, 5 * MB + MB // 2])
def test_sizes_and_content(size):
    data = bytes(i % 251 for i in range(1000)) * (size // 1000 + 1)
    chunks = split([data[:size]])
    assert b"".join(chunks) == data[:size]
    assert len(chunks) == expected_chunk_count(size, MB)
    assert all(len(c) == MB for c in chunks[:-1]) and all(chunks)


def test_block_sizes_do_not_matter():
    data = bytes(range(256)) * 5
    assert split([data[i:i + 7] for i in range(0, len(data), 7)], 100) == split([data], 100)


def test_invalid_chunk_size():
    with pytest.raises(ValueError):
        split([b"x"], 0)


def test_ids_round_trip_and_match_the_worker():
    import re
    oid = "1b4e28ba-2fa1-41d2-883f-0016d3cca427"
    assert chunk_id(oid, 3) == oid + "-00000003"
    assert (object_id_of(chunk_id(oid, 42)), seq_of(chunk_id(oid, 42))) == (oid, 42)
    source = open(__file__.replace("tests/test_chunking.py", "worker/app/store.py")).read()
    pattern = re.search(r'CHUNK_ID_RE = re.compile\(r"(.+)"\)', source)[1]
    assert re.match(pattern, chunk_id(oid, 99_999_999))
    with pytest.raises(ValueError):
        chunk_id(oid, 10**8)
