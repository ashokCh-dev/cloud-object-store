"""Consensus between controllers, in a simulated network with simulated time.

Each run is a random but repeatable disaster: messages are lost, delayed, doubled and overtake each
other, nodes crash, are cut off or freeze, and clients keep writing. What must always hold is checked
all the time. RAFT_SEEDS sets the number of runs.
"""
import heapq
import os
import random
import sqlite3

import pytest

from app import journal, raft
from app.journal import Journal, NotLeader
from app.raft import Raft

SEEDS = int(os.environ.get("RAFT_SEEDS", 150))


class Vote:
    def __init__(self):
        self.state = (0, None, False)

    def load(self):
        return self.state

    def save(self, *state):
        self.state = state


class Node:
    def __init__(self, sim, name):
        self.sim, self.name = sim, name
        self.conn = sqlite3.connect(":memory:", isolation_level=None)
        self.vote = Vote()
        self.up = True
        self.frozen_until = 0.0
        self.boot()

    def boot(self):
        """A new process on the same disk."""
        self.up = True
        self.generation = getattr(self, "generation", 0) + 1
        self.conn.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v INTEGER)")
        self.log = Journal(self.conn)
        self.raft = Raft(self.name, self.sim.names, self.log, self.vote, self.sim.now, self.sim.rng)
        self.copying = False

    def wipe(self):
        self.conn = sqlite3.connect(":memory:", isolation_level=None)
        self.vote = Vote()

    def state(self):
        return dict(self.conn.execute("SELECT k, v FROM kv").fetchall())


class Sim:
    def __init__(self, seed, n=3, loss=0.05):
        self.rng, self.now, self.loss = random.Random(seed), 0.0, loss
        self.names = [f"c{i}" for i in range(n)]
        self.events, self.count = [], 0
        self.cut: set[frozenset] = set()
        self.nodes = {}
        for name in self.names:
            self.nodes[name] = Node(self, name)
        self.leaders: dict[int, str] = {}
        self.confirmed: dict[str, int] = {}  # what a client was told is stored
        self.chosen: dict[int, tuple] = {}  # index -> entry, once any node calls it committed
        self.written = 0

    def at(self, delay, fn):
        self.count += 1
        heapq.heappush(self.events, (self.now + delay, self.count, fn))

    def reachable(self, a, b):
        return frozenset((a, b)) not in self.cut and self.rng.random() >= self.loss

    def deliver(self, node, fn):
        """Run fn on a node, later if it is frozen, never if it crashed meanwhile."""
        generation = node.generation

        def go():
            if not node.up or node.generation != generation:
                return
            if node.frozen_until > self.now:
                return self.at(node.frozen_until - self.now + 0.001, go)
            fn()
            self.flush(node)
        go()

    def flush(self, node):
        r = node.raft
        out, r.outbox = r.outbox, []
        for peer, m in out:
            self.post(node, peer, m)
        if r.role == "leader" and not r.deposed:
            assert self.leaders.setdefault(r.term, node.name) == node.name, f"two leaders in term {r.term}"
            if r.lease(self.now) and node.frozen_until <= self.now:
                others = [n.name for n in self.nodes.values() if n is not node and n.up and n.frozen_until <= self.now and n.raft.lease(self.now)]
                assert not others, "two leaders with a valid lease"
        assert r.commit <= node.log.last[0]
        for idx in range(max(node.log.base, r.commit - 5) + 1, r.commit + 1):
            entry = tuple(node.conn.execute("SELECT term, data FROM raft_log WHERE idx = ?", (idx,)).fetchone())
            assert self.chosen.setdefault(idx, entry) == entry, f"entry {idx} was committed twice"
        if r.deposed:
            node.boot()
        elif r.rebuild and not node.copying:
            self.copy(node)

    def post(self, src, peer, m):
        dst, generation = self.nodes[peer], src.generation
        delay = lambda: self.rng.choice([0.001, 0.005, 0.02, 0.3 if self.rng.random() < 0.1 else 0.002])

        def answer(r):
            if src.generation == generation:
                self.deliver(src, lambda: src.raft.reply(peer, m, r, self.now))
        if not self.reachable(src.name, peer):
            return self.at(1.0, lambda: answer(None))

        def arrive():
            r = dst.raft.receive(m, self.now)
            for _ in range(2 if self.rng.random() < 0.02 else 1):
                if self.reachable(peer, src.name):
                    self.at(delay(), lambda: answer(r))
        for _ in range(2 if self.rng.random() < 0.02 else 1):
            self.at(delay(), lambda: self.deliver(dst, arrive))

    def copy(self, node):
        """Fetch the leader's database, as ha.py does."""
        node.copying = True
        leader, term, generation = node.raft.leader, node.raft.term, node.generation

        def fetch():
            if node.generation != generation:
                return
            src = self.nodes.get(leader)
            if src is None or not src.up or not self.reachable(node.name, leader) or src.raft.role != "leader" or src.raft.term != term:
                node.copying = False
                return
            data = src.conn.serialize()

            def install():
                if node.generation == generation:
                    node.copying = False
                if node.up and node.generation == generation and node.raft.term == term and node.raft.rebuild:
                    fresh = sqlite3.connect(":memory:", isolation_level=None)
                    fresh.deserialize(data)
                    node.conn = node.log.conn = fresh
                    node.log._load()
                    node.raft.rebuilt()
            self.at(self.rng.uniform(0.05, 1.5), install)
        self.at(0.05, fetch)

    def leader(self):
        return next((n for n in self.nodes.values() if n.up and n.log.leading and n.frozen_until <= self.now and not n.raft.deposed), None)

    def write(self):
        """A client writes through any node that thinks it leads, and is answered once a majority has it."""
        candidates = [n for n in self.nodes.values() if n.up and n.log.leading and n.frozen_until <= self.now]
        if not candidates:
            return
        node = self.rng.choice(candidates)
        self.written += 1
        key, value, generation = f"k{self.rng.randrange(40)}-{self.written}", self.written, node.generation
        with node.log.write() as c:
            c.execute("INSERT INTO kv VALUES (?, ?)", (key, value))
        idx = node.log.last[0]
        node.raft.kick(self.now)
        self.flush(node)

        def confirm(tries=0):
            if node.generation != generation or not node.up or tries > 300:
                return
            if node.frozen_until <= self.now and node.raft.commit >= idx and node.raft.lease(self.now):
                self.confirmed[key] = value
            else:
                self.at(0.01, lambda: confirm(tries + 1))
        confirm()

    def read(self):
        """A leader that may answer must know everything that was confirmed before."""
        for n in self.nodes.values():
            if n.up and n.log.leading and n.frozen_until <= self.now and not n.raft.deposed and n.raft.lease(self.now) and n.raft.commit >= n.log.last[0]:
                state = n.state()
                assert all(state.get(k) == v for k, v in self.confirmed.items()), "an answer from an old leader"

    def run(self, seconds):
        end = self.now + seconds
        while self.now < end:
            for n in self.nodes.values():
                if n.up and n.frozen_until <= self.now:
                    n.raft.tick(self.now)
                    self.flush(n)
            step = self.now + 0.05
            while self.events and self.events[0][0] <= step:
                self.now, _, fn = heapq.heappop(self.events)
                fn()
            self.now = step

    def heal(self):
        self.cut.clear()
        self.loss = 0
        for n in self.nodes.values():
            n.frozen_until = 0
            if not n.up:
                n.boot()

    def check_end(self):
        """Once everything works again, all nodes agree and nothing that was confirmed is missing."""
        self.heal()
        self.run(25)
        leader = self.leader()
        assert leader, "no leader although everything works"
        with leader.log.write() as c:
            c.execute("INSERT INTO kv VALUES ('end', 1)")
        self.run(5)
        states = [n.state() for n in self.nodes.values()]
        assert all(s == states[0] for s in states) and "end" in states[0]
        missing = {k: v for k, v in self.confirmed.items() if states[0].get(k) != v}
        assert not missing, f"confirmed writes are gone: {missing}"


def disaster(sim, wipes=False):
    rng, names = sim.rng, sim.names
    what = rng.random()
    victim = sim.nodes[rng.choice(names)]
    if rng.random() < 0.5 and sim.leader():
        victim = sim.leader()  # failures of the leader are the interesting ones
    if what < 0.3 and victim.up:
        victim.up = False
        sim.at(rng.choice([0.05, 0.5, rng.uniform(0.1, 8)]), lambda: victim.up or victim.boot())
    elif what < 0.55:
        victim.frozen_until = sim.now + rng.uniform(0.5, 9)
    elif what < 0.85:
        links = {frozenset((victim.name, o)) for o in names if o != victim.name and rng.random() < 0.8}
        sim.cut |= links
        sim.at(rng.uniform(1, 12), lambda: sim.cut.difference_update(links))
    else:
        sim.loss = rng.choice([0, 0.05, 0.3])


@pytest.mark.parametrize("block", range(10))
def test_nothing_confirmed_is_ever_lost(block, monkeypatch):
    monkeypatch.setattr(journal, "KEEP", 15)  # so that copying the whole state happens often
    confirmed = 0
    for seed in range(block * SEEDS // 10, (block + 1) * SEEDS // 10):
        sim = Sim(seed, n=5 if seed % 5 == 0 else 3)
        harsh = seed % 2  # entries travel in twos, and something breaks almost every second
        monkeypatch.setattr(raft, "BATCH", 2 if harsh else 200)
        try:
            for _ in range(60):
                for _ in range(sim.rng.randrange(6)):
                    sim.at(sim.rng.uniform(0, 1), sim.write)
                sim.at(sim.rng.uniform(0, 1), sim.read)
                if sim.rng.random() < (0.8 if harsh else 0.25):
                    disaster(sim)
                if (n := sim.leader()) and sim.rng.random() < 0.3:
                    n.log.compact(n.raft.commit)
                sim.run(1)
            sim.check_end()
        except (AssertionError, sqlite3.Error, TypeError, KeyError) as e:
            raise AssertionError(f"seed {seed}: {e!r}") from e
        confirmed += len(sim.confirmed)
    assert confirmed > 20 * SEEDS // 10, "the test must also get something done"


# ---- Single rules that a random run only needs once in a while ----

class Alone(Sim):
    """One node; the test plays the others."""

    def __init__(self):
        super().__init__(0)
        self.node = self.nodes["c0"]
        self.r = self.node.raft

    def entries(self, term, prev, prev_term, terms, commit=0, sender="c1"):
        return self.r.receive({"type": "entries", "from": sender, "term": term, "prev": prev, "prev_term": prev_term, "sent": self.now, "base": 0,
                               "commit": commit, "entries": [(t, "[]") for t in terms]}, self.now)

    def vote(self, term, last, last_term, trial=False, sender="c2"):
        return self.r.receive({"type": "vote", "trial": trial, "from": sender, "term": term, "last": last, "last_term": last_term}, self.now)["granted"]


def test_no_vote_for_somebody_who_knows_less():
    s = Alone()
    s.entries(3, 0, 0, [1, 3])
    s.now = 10
    for trial in (True, False):
        assert not s.vote(4, 1, 1, trial) and not s.vote(4, 9, 2, trial)
    assert s.vote(4, 2, 3)
    assert not s.vote(4, 5, 3, sender="c1"), "one vote per term"


def test_a_promise_to_a_leader_survives_a_restart():
    s = Alone()
    s.entries(1, 0, 0, [1])
    s.node.boot()
    s.r = s.node.raft
    s.now += raft.LEASE
    assert not s.vote(2, 5, 1) and not s.vote(2, 5, 1, trial=True)
    s.now += raft.ELECTION[0]
    assert s.vote(2, 5, 1)


def test_a_vote_survives_a_restart():
    s = Alone()
    s.now = 10
    assert s.vote(1, 0, 0)
    s.node.boot()
    s.r = s.node.raft
    s.now += 10
    assert not s.vote(1, 0, 0, sender="c1") and s.vote(1, 0, 0), "one vote per term"


def test_commit_covers_only_entries_known_to_be_the_same():
    s = Alone()
    s.entries(1, 0, 0, [1, 1, 1])  # the last two never reached a majority
    assert s.entries(2, 1, 1, [], commit=3)["match"] == 1
    assert (s.r.commit, s.node.log.applied) == (1, 1)
    assert s.entries(2, 1, 1, [2, 2], commit=3)["ok"] and s.r.commit == 3


def test_entries_of_older_terms_are_not_committed_by_counting():
    """Figure 8 of the Raft paper: a majority may hold an old entry that another leader can still replace."""
    s = Alone()
    s.entries(1, 0, 0, [1])
    s.now = 20
    s.r.tick(s.now)
    for trial in (True, False):
        m = next(m for p, m in s.r.outbox if p == "c1" and m["trial"] == trial)
        s.r.reply("c1", m, {"term": s.r.term, "granted": True}, s.now)
    assert s.r.role == "leader" and s.r.term == 2 and s.node.log.last == (2, 2)
    s.r.outbox.clear()
    s.r.tick(s.now)
    m = next(m for p, m in s.r.outbox if p == "c1")
    s.r.reply("c1", m, {"term": 2, "ok": True, "match": 1}, s.now)
    assert s.r.commit == 0
    s.r.reply("c1", m, {"term": 2, "ok": True, "match": 2}, s.now)
    assert s.r.commit == 2


def test_takeover_is_quick():
    times = []
    for seed in range(20):
        sim = Sim(seed, loss=0)
        sim.run(12)
        old = sim.leader()
        old.up = False
        start = sim.now
        while sim.now - start < 30 and not ((n := sim.leader()) and n.raft.commit >= n.log.last[0]):
            sim.run(0.05)
        times.append(sim.now - start)
    assert max(times) < 11 and sorted(times)[10] < 6, times


def test_no_majority_means_no_confirmation():
    sim = Sim(1, loss=0)
    sim.run(12)
    leader = sim.leader()
    for n in sim.nodes.values():
        n.up = n is leader
    before = len(sim.confirmed)
    for _ in range(10):
        sim.write()
        sim.run(1)
    assert len(sim.confirmed) == before and sim.leader() is None, "a leader alone must give up"
    sim.check_end()


def test_replaced_disk_is_filled_again_and_does_not_decide_elections():
    sim = Sim(3, loss=0)
    sim.run(12)
    leader = sim.leader()
    behind, wiped = [n for n in sim.nodes.values() if n is not leader]
    behind.up = False
    for _ in range(20):
        sim.write()
        sim.run(0.1)
    assert len(sim.confirmed) >= 19
    # Only the leader and the wiped node ever had the writes. Now the leader is gone, too.
    leader.up = wiped.up = False
    wiped.wipe()
    wiped.boot()
    behind.boot()
    sim.run(30)
    assert sim.leader() is None, "better no service than a leader that has forgotten confirmed writes"
    leader.boot()
    sim.check_end()


def test_a_replaced_disk_needs_only_one_copy_while_clients_write(monkeypatch):
    """Regression: the leader went on asking for a copy until its first answer after the copy, so it never ended."""
    monkeypatch.setattr(journal, "KEEP", 15)
    sim = Sim(4, loss=0)
    sim.run(8)
    copies = []
    fetch = sim.copy
    sim.copy = lambda node: (copies.append(node.name), fetch(node))
    for i in range(100):
        sim.write()
        sim.run(0.05)
        for n in sim.nodes.values():
            n.log.compact(n.raft.commit)
    victim = next(n for n in sim.nodes.values() if n is not sim.leader())
    victim.up = False
    victim.wipe()
    victim.boot()
    for i in range(200):
        sim.write()
        sim.run(0.05)
    assert 1 <= len(copies) <= 2
    sim.run(2)
    assert victim.state() == sim.leader().state()


def test_followers_cannot_write_and_failed_transactions_leave_no_trace():
    conn = sqlite3.connect(":memory:", isolation_level=None)
    log = Journal(conn)
    conn.execute("CREATE TABLE t (a UNIQUE, b)")
    with pytest.raises(NotLeader):
        with log.write():
            pass
    log.lead(1)
    with log.write() as c:
        c.execute("INSERT INTO t VALUES (?, ?)", (1, b"\x00\xff"))
        c.execute("UPDATE t SET a = 5 WHERE a = 99")  # changes nothing, so it is not recorded
        c.execute("SELECT * FROM t")
    with pytest.raises(sqlite3.IntegrityError):
        with log.write() as c:
            c.execute("INSERT INTO t VALUES (2, 2)")
            c.execute("INSERT INTO t VALUES (1, 1)")
    with log.write():
        pass
    assert log.last == (2, 1) == (log.applied, 1)
    other = sqlite3.connect(":memory:", isolation_level=None)
    copy = Journal(other)
    other.execute("CREATE TABLE t (a UNIQUE, b)")
    copy.append(1, log.read(1, 10))
    copy.apply(2)
    assert other.execute("SELECT * FROM t").fetchall() == [(1, b"\x00\xff")]


def test_lease_is_shorter_than_every_election():
    assert raft.LEASE < raft.ELECTION[0] and raft.HEARTBEAT * 3 < raft.LEASE
