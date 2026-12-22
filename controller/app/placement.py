"""Where chunk copies go, and which copy is read first. Pure functions.

A worker's load is its number of chunk copies divided by its relative disk size, so a disk
twice as big receives twice as many chunks. Copies of a chunk go to different racks when
possible, and always to different workers. The chunks of an erasure-coded stripe are placed by
the same rules, as if they were copies of each other: losing one must not mean losing two.
"""
from collections import Counter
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

    Each pick prefers the rack with the fewest copies, then the lowest load. Ties are broken by distance
    from a preferred position that changes with `idx`, so the pairs of workers vary between
    chunks and repair after a failure draws on every surviving worker. Workers with less than
    min_free bytes are skipped. The caller adds 1 to counts for each chosen worker.
    """
    ordered = sorted(nodes, key=lambda x: x.id)
    total = len(ordered)
    if not total:
        return []
    excluded, racks = set(exclude), Counter(r for r in used_racks if r)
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
        best = min(candidates, key=lambda x: (racks[x.rack], counts.get(x.id, 0) / weights[x.id],
                                              (pos[x.id] - preferred) % total))
        chosen.append(best.id)
        if best.rack:
            racks[best.rack] += 1
    return chosen


def choose_victims(holders: list[Node], counts: Mapping[str, int], keep: int, siblings: Iterable[Node] = ()) -> list[str]:
    """Which copies to drop when a chunk has too many: first those sharing a worker or rack with
    another copy (or with another chunk of the stripe), then the one on the fullest worker."""
    near = list(siblings)
    ids, near_racks = [n.id for n in near], [n.rack for n in near if n.rack]
    weights = _weights(holders)
    left = list(holders)
    victims = []
    while len(left) > keep:
        racks = [x.rack for x in left if x.rack] + near_racks
        worst = max(left, key=lambda x: (ids.count(x.id), racks.count(x.rack), counts.get(x.id, 0) / weights[x.id], x.id))
        left.remove(worst)
        victims.append(worst.id)
    return victims


def assign_stripe(options: list[list[Node]]) -> list[Node | None]:
    """Pick one copy to keep for each chunk of a stripe, so that all are on different workers and spread
    over the racks. None where that is impossible and the chunk has to be copied elsewhere.

    options[i] are the workers holding chunk i. Tries every combination, which is cheap because
    chunks have few copies: 2 copies of 4 chunks make 16.
    """
    best, best_cost = [None] * len(options), None

    def walk(i: int, picked: list[Node | None]) -> None:
        nonlocal best, best_cost
        if i == len(options):
            racks = Counter(p.rack for p in picked if p and p.rack)
            cost = (picked.count(None), max(racks.values(), default=0), sum(v * v for v in racks.values()))
            if best_cost is None or cost < best_cost:
                best, best_cost = list(picked), cost
            return
        used = {p.id for p in picked if p}
        free = [n for n in options[i] if n.id not in used]
        for n in free or [None]:
            walk(i + 1, picked + [n])

    walk(0, [])
    return best


def read_order(worker_ids: Iterable[str], idx: int) -> list[str]:
    """Order in which copies are tried: sorted by worker id, rotated by the chunk's number.

    Deterministic, so the first-read copy is predictable, and consecutive chunks alternate.
    """
    ordered = sorted(set(worker_ids))
    k = idx % len(ordered) if ordered else 0
    return ordered[k:] + ordered[:k]
