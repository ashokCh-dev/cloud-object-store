"""Reed-Solomon erasure coding over GF(256). Pure functions, no dependencies.

A stripe is k data blocks and m parity blocks of equal length. Any k of the k+m blocks are
enough to compute all the others. Parity row i is the Cauchy row 1/(x_i + y_j) with
x_i = 255-i and y_j = j; every square submatrix of a Cauchy matrix is invertible, which is what
makes "any k" true. Data blocks are stored unchanged, so reading needs no decoding unless a
block is lost.

Addition in GF(256) is XOR. Multiplying a block by a constant is a 256-entry table lookup, for
which bytes.translate is a fast C loop, and XOR of whole blocks is done on Python integers.
"""

_EXP, _LOG = [0] * 512, [0] * 256
_x = 1
for _i in range(255):
    _EXP[_i] = _EXP[_i + 255] = _x
    _LOG[_x] = _i
    _x <<= 1
    if _x & 0x100:
        _x ^= 0x11D  # the field's polynomial, x^8 + x^4 + x^3 + x^2 + 1


def _mul(a: int, b: int) -> int:
    return _EXP[_LOG[a] + _LOG[b]] if a and b else 0


def _inv(a: int) -> int:
    return _EXP[255 - _LOG[a]]


_TABLES = [bytes(_mul(c, v) for v in range(256)) for c in range(256)]
MAX_BLOCKS = 128


def _row(shard: int, k: int) -> list[int]:
    """How a block is made from the k data blocks."""
    if shard < k:
        return [int(j == shard) for j in range(k)]
    return [_inv((255 - (shard - k)) ^ j) for j in range(k)]


def _combine(row: list[int], blocks: list[bytes], length: int) -> bytes:
    """The sum of blocks[j] * row[j]. Short blocks count as padded with zeros."""
    acc = 0
    for c, block in zip(row, blocks):
        if c:  # little-endian, so padding at the end does not change the number
            acc ^= int.from_bytes(block if c == 1 else block.translate(_TABLES[c]), "little")
    return acc.to_bytes(length, "little")


def encode(data: list[bytes], m: int) -> list[bytes]:
    """The m parity blocks for k data blocks. Parity blocks are as long as the longest data block."""
    k, length = len(data), max(map(len, data))
    if not 1 <= k <= MAX_BLOCKS or not 0 <= m <= MAX_BLOCKS:
        raise ValueError("invalid stripe size")
    return [_combine(_row(k + i, k), data, length) for i in range(m)]


def _invert(matrix: list[list[int]]) -> list[list[int]]:
    """Gauss-Jordan elimination."""
    n = len(matrix)
    a = [row + [int(i == j) for j in range(n)] for i, row in enumerate(matrix)]
    for col in range(n):
        pivot = next(r for r in range(col, n) if a[r][col])
        a[col], a[pivot] = a[pivot], a[col]
        scale = _inv(a[col][col])
        a[col] = [_mul(scale, v) for v in a[col]]
        for r in range(n):
            if r != col and (f := a[r][col]):
                a[r] = [v ^ _mul(f, p) for v, p in zip(a[r], a[col])]
    return [row[n:] for row in a]


def reconstruct(have: dict[int, bytes], k: int, want: list[int], length: int) -> dict[int, bytes]:
    """Compute blocks from any k others. Blocks 0..k-1 are data, k.. are parity.

    Results have the full stripe length; cut a short data block to its real size.
    """
    if len(have) < k:
        raise ValueError(f"{k} blocks are needed, got {len(have)}")
    use = sorted(have)[:k]
    inverse = _invert([_row(s, k) for s in use])
    out = {}
    for s in want:
        # block s = row(s) * data, and data = inverse * the blocks we have
        row = _row(s, k)
        coefficients = [0] * k
        for j, c in enumerate(row):
            if c:
                coefficients = [v ^ _mul(c, inverse[j][i]) for i, v in enumerate(coefficients)]
        out[s] = _combine(coefficients, [have[i] for i in use], length)
    return out
