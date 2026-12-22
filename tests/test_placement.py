from collections import Counter
from itertools import combinations

from app.placement import Node, assign_stripe, choose_victims, choose_workers, read_order


def cluster(n=4, **kw):
    return [Node(f"worker{i + 1}", **kw) for i in range(n)]


def place(nodes, chunks, counts=None, **kw):
    counts = Counter(counts or {})
    out = []
    for i in range(chunks):
        out.append(choose_workers(nodes, counts, i, 2, **kw))
        counts.update(out[-1])
    return out, counts


def test_distinct_even_and_varied():
    placed, counts = place(cluster(), 60)
    assert all(len(set(p)) == 2 for p in placed)
    assert max(counts.values()) - min(counts.values()) <= 1
    assert {tuple(sorted(p)) for p in placed[:6]} == set(combinations(sorted(counts), 2))


def test_prefers_emptier_worker_and_respects_exclude():
    assert choose_workers(cluster(), {"worker1": 9, "worker2": 9, "worker3": 9}, 0, 1) == ["worker4"]
    assert not set(choose_workers(cluster(), {}, 0, 4, exclude=["worker2"])) & {"worker2"}
    assert len(choose_workers(cluster(), {}, 0, 9)) == 4
    assert choose_workers([], {}, 0, 2) == []


def test_copies_go_to_different_racks_when_possible():
    nodes = [Node("a", rack="r1"), Node("b", rack="r1"), Node("c", rack="r1"), Node("d", rack="r2")]
    racks = {n.id: n.rack for n in nodes}
    placed, _ = place(nodes, 30)
    assert all(racks[x] != racks[y] for x, y in placed)
    # repair: a copy survives in r1, so the new one goes to r2 even if d is the fullest
    assert choose_workers(nodes, {"d": 99}, 0, 1, exclude=["a"], used_racks=["r1"]) == ["d"]
    # with only one rack left, a second copy there is better than none
    assert len(choose_workers(nodes[:3], {}, 0, 2)) == 2


def test_bigger_disks_get_more_chunks():
    nodes = [Node("big", capacity=2000), Node("s1", capacity=1000), Node("s2", capacity=1000), Node("s3", capacity=1000)]
    _, counts = place(nodes, 250)
    assert abs(counts["big"] / counts["s1"] - 2) < 0.1


def test_nearly_equal_disks_count_as_equal():
    nodes = [Node(f"w{i}", capacity=10**12 + i * 10**6) for i in range(4)]
    placed, _ = place(nodes, 6)
    assert len({tuple(sorted(p)) for p in placed}) == 6


def test_full_workers_are_skipped():
    nodes = [Node("a", free=10), Node("b", free=10**9), Node("c")]
    assert set(choose_workers(nodes, {}, 0, 3, min_free=1000)) == {"b", "c"}


def test_victims_share_a_rack_first_then_fullest():
    nodes = [Node("a", rack="r1"), Node("b", rack="r2"), Node("c", rack="r2")]
    assert choose_victims(nodes, {"a": 100, "b": 1, "c": 2}, 2) == ["c"]
    assert choose_victims([Node("a"), Node("b"), Node("c")], {"b": 5}, 2) == ["b"]


def test_read_order():
    assert read_order(["b", "a"], 0) == ["a", "b"]
    assert read_order(["b", "a"], 1) == ["b", "a"]
    assert read_order([], 5) == []


def test_assign_stripe_uses_every_worker_once_and_spreads_racks():
    n = {i: Node(f"w{i}", rack=f"r{i // 2}") for i in range(6)}
    kept = assign_stripe([[n[0], n[1]], [n[0], n[2]], [n[0], n[4]]])
    assert len({k.id for k in kept}) == 3 and len({k.rack for k in kept}) == 3
    # three chunks on the same two workers: one of them has to move
    kept = assign_stripe([[n[0], n[1]]] * 3)
    assert kept.count(None) == 1
