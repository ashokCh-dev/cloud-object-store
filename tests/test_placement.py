from collections import Counter

from app.placement import choose_workers, read_order

W4 = ["worker1", "worker2", "worker3", "worker4"]


def place_upload(num_chunks: int, alive=W4, counts=None, rf=2) -> list[list[str]]:
    """Place a whole upload the way the controller does: update counts after each chunk."""
    counts = dict(counts or {})
    out = []
    for idx in range(num_chunks):
        chosen = choose_workers(alive, counts, idx, rf)
        for w in chosen:
            counts[w] = counts.get(w, 0) + 1
        out.append(chosen)
    return out


def test_copies_always_on_distinct_workers():
    for chosen in place_upload(50):
        assert len(chosen) == 2
        assert len(set(chosen)) == 2


def test_upload_spreads_over_all_workers_evenly():
    placements = place_upload(6)  # the 5.5 MB demo file
    per_worker = Counter(w for chosen in placements for w in chosen)
    assert set(per_worker) == set(W4)
    assert max(per_worker.values()) - min(per_worker.values()) <= 1


def test_balance_holds_for_large_uploads():
    per_worker = Counter(w for chosen in place_upload(1000) for w in chosen)
    assert max(per_worker.values()) - min(per_worker.values()) <= 1


def test_pairs_vary_across_chunks():
    # With fixed pairs (1+2, 3+4) losing two workers would lose half of every file.
    pairs = {frozenset(c) for c in place_upload(6)}
    assert len(pairs) == 6  # all C(4,2) pairs used by the 6 chunks of the demo file
    pairs = {frozenset(c) for c in place_upload(60)}
    assert len(pairs) == 6


def test_pairs_vary_with_three_workers():
    pairs = {frozenset(c) for c in place_upload(9, alive=["worker1", "worker3", "worker4"])}
    assert len(pairs) == 3


def test_prefers_emptier_workers():
    counts = {"worker1": 10, "worker2": 10, "worker3": 0, "worker4": 2}
    assert choose_workers(W4, counts, 0, 2) == ["worker3", "worker4"]


def test_exclude_is_respected():
    chosen = choose_workers(W4, {}, 0, 2, exclude={"worker1", "worker2"})
    assert set(chosen) == {"worker3", "worker4"}


def test_not_enough_workers_returns_fewer():
    assert choose_workers(["worker1"], {}, 0, 2) == ["worker1"]
    assert choose_workers([], {}, 0, 2) == []
    assert choose_workers(W4, {}, 0, 2, exclude=W4) == []


def test_three_alive_workers_still_distinct_and_balanced():
    alive = ["worker1", "worker3", "worker4"]
    placements = place_upload(9, alive=alive)
    assert all(len(set(c)) == 2 and "worker2" not in c for c in placements)
    per_worker = Counter(w for c in placements for w in c)
    assert sorted(per_worker.values()) == [6, 6, 6]


def test_read_order_is_deterministic_and_rotates():
    holders = ["worker3", "worker1"]
    assert read_order(holders, 0) == ["worker1", "worker3"]
    assert read_order(holders, 1) == ["worker3", "worker1"]
    assert read_order(holders, 2) == ["worker1", "worker3"]
    assert read_order([], 5) == []
