"""Where chunk copies go, and which copy is read first (docs/DESIGN.md, Placement). Pure functions."""
from typing import Iterable, Mapping


def choose_workers(
    alive: Iterable[str],
    counts: Mapping[str, int],
    idx: int,
    n: int,
    exclude: Iterable[str] = (),
) -> list[str]:
    """Pick up to n distinct workers for chunk `idx`.

    Workers are picked one at a time. Each pick takes the worker holding the
    fewest chunks; ties are broken by distance from a preferred position in
    the sorted worker list. The first copy prefers position `idx`, and each
    further copy is offset by a stride that changes with `idx`. That makes the
    *pairs* of workers vary between chunks (1+2, 3+4, 2+3, 1+4, 1+3, 2+4, ...)
    instead of repeating the same two pairs, so losing any two workers never
    takes out a whole run of chunks, and re-replication after a failure draws
    on every surviving worker.

    Returns fewer than n workers when there are not enough candidates; the
    caller decides what that means. The caller must add 1 to `counts` for each
    chosen worker before placing the next chunk, or balance is lost.
    """
    excluded = set(exclude)
    ordered = sorted(set(alive))
    total = len(ordered)
    if total == 0:
        return []
    pos = {w: i for i, w in enumerate(ordered)}
    stride = 1 + idx % (total - 1) if total > 1 else 1
    chosen: list[str] = []
    for copy in range(n):
        preferred = idx + copy * stride
        candidates = [w for w in ordered if w not in excluded and w not in chosen]
        if not candidates:
            break
        chosen.append(min(candidates, key=lambda w: (counts.get(w, 0), (pos[w] - preferred) % total)))
    return chosen


def read_order(worker_ids: Iterable[str], idx: int) -> list[str]:
    """Order in which copies of chunk `idx` are tried: sorted by worker id, rotated by the index.

    Deterministic, so the "first-read copy" of a chunk is predictable (used by
    the corruption demo), and reads of consecutive chunks alternate between holders.
    """
    ordered = sorted(set(worker_ids))
    if not ordered:
        return []
    k = idx % len(ordered)
    return ordered[k:] + ordered[:k]
