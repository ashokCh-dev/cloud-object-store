import os
from itertools import combinations

import pytest

from app.erasure import encode, reconstruct


@pytest.mark.parametrize("k,m", [(1, 1), (1, 2), (2, 1), (3, 2), (4, 2), (6, 3), (10, 4)])
def test_any_k_blocks_restore_everything(k, m):
    data = [os.urandom(97) for _ in range(k)]
    blocks = dict(enumerate(data + encode(data, m)))
    for keep in combinations(blocks, k):
        lost = [s for s in blocks if s not in keep]
        assert reconstruct({s: blocks[s] for s in keep}, k, lost, 97) == {s: blocks[s] for s in lost}


def test_short_last_block_is_padded():
    data = [os.urandom(100), os.urandom(100), b"end\x00"]
    parity = encode(data, 2)
    assert [len(p) for p in parity] == [100, 100]
    got = reconstruct({0: data[0], 3: parity[0], 4: parity[1]}, 3, [1, 2], 100)
    assert got[1] == data[1] and got[2] == b"end\x00".ljust(100, b"\0")


def test_known_values():
    """The parity of old stripes must never change, or they could not be read any more."""
    assert [p.hex() for p in encode([b"\x01\x02", b"\x03\x04", b"\x05"], 2)] == KNOWN


def test_too_few_blocks():
    with pytest.raises(ValueError):
        reconstruct({0: b"a"}, 2, [1], 1)


KNOWN = ["5b02", "fa2f"]
