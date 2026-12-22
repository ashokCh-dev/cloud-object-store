"""Where chunk copies go, and which copy is read first. Pure functions.

A worker's load is its number of chunk copies divided by its relative disk size, so a disk
twice as big receives twice as many chunks. Copies of a chunk go to different racks when
possible, and always to different workers.
"""
from dataclasses import dataclass
from typing import Iterable, Mapping


@dataclass(frozen=True)
class Node:
    id: str
    url: str = ""
    rack: str = ""
    free: int | None = None  # bytes; None = not reported yet
    capacity: int | None = None


def _weights(nodes: list[Node]) -> dict[str, float]:
    """Disk size relative to the biggest one, in steps of 5% so equal disks compare as equal."""
    biggest = max((n.capacity or 0 for n in nodes), default=0)
    return {n.id: max(0.05, round(n.capacity / biggest * 20) / 20) if biggest and n.capacity else 1.0 for n in nodes}


def choose_workers(
    nodes: Iterable[Node],
    counts: Mapping[str, int],
    idx: int,
    n: int,
    exclude: Iterable[str] = (),
    used_racks: Iterable[str] = (),
    min_free: int = 0,
) -> list[str]:
    """Pick up to n distinct workers for chunk `idx`, one at a time.

    Each pick prefers a rack without a copy, then the lowest load. Ties are broken by distance
    from a preferred position that changes with `idx`, so the pairs of workers vary between
    chunks and repair after a failure draws on every surviving worker. Workers with less than
    min_free bytes are skipped. The caller adds 1 to counts for each chosen worker.
    """
    ordered = sorted(nodes, key=lambda x: x.id)
    total = len(ordered)
    if not total:
        return []
    excluded, racks = set(exclude), set(used_racks) - {""}
    weights = _weights(ordered)
    pos = {x.id: i for i, x in enumerate(ordered)}
    stride = 1 + idx % (total - 1) if total > 1 else 1
    chosen: list[str] = []
    for copy in range(n):
        preferred = idx + copy * stride
        candidates = [x for x in ordered if x.id not in excluded and x.id not in chosen
                      and (x.free is None or x.free >= min_free)]
        if not candidates:
            break
        best = min(candidates, key=lambda x: (x.rack in racks, counts.get(x.id, 0) / weights[x.id],
                                              (pos[x.id] - preferred) % total))
        chosen.append(best.id)
        if best.rack:
            racks.add(best.rack)
    return chosen


def choose_victims(holders: list[Node], counts: Mapping[str, int], keep: int) -> list[str]:
    """Which copies to drop when a chunk has too many: first those sharing a rack, then the fullest worker."""
    weights = _weights(holders)
    left = list(holders)
    victims = []
    while len(left) > keep:
        racks = [x.rack for x in left if x.rack]
        worst = max(left, key=lambda x: (racks.count(x.rack) > 1, counts.get(x.id, 0) / weights[x.id], x.id))
        left.remove(worst)
        victims.append(worst.id)
    return victims


def read_order(worker_ids: Iterable[str], idx: int) -> list[str]:
    """Order in which copies are tried: sorted by worker id, rotated by the chunk's number.

    Deterministic, so the first-read copy is predictable, and consecutive chunks alternate.
    """
    ordered = sorted(set(worker_ids))
    k = idx % len(ordered) if ordered else 0
    return ordered[k:] + ordered[:k]
