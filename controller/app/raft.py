"""Raft consensus: several controllers agree on one order of database changes.

Pure logic without network or timers. The caller delivers messages and the time, sends what is in
`outbox`, and passes the replies back (see ha.py). tests/test_raft.py runs it in a simulated network
that loses messages, cuts connections and crashes nodes.

Two things differ from the textbook:
  - The leader applies an entry before it is committed: the entry is the record of a transaction that
    already ran. Nobody may see its effects until `committed` says so. A leader that loses its position
    must therefore be restarted (`deposed`), and an entry that was applied but then replaced by another
    leader's makes the whole state invalid (`rebuild`): the node fetches a copy of the leader's.
  - Votes are preceded by a trial round, and nobody votes while they hear from a leader. This keeps a
    node with a bad connection from interrupting a working cluster, and it is what makes `lease` true.
"""
import random

HEARTBEAT = 0.5  # seconds between messages from the leader
ELECTION = (3.0, 5.0)  # a follower that hears nothing for a random time in this range tries to take over
LEASE = 2.0  # a leader may answer for this long after a majority heard from it. Must be below ELECTION[0]
BATCH = 200  # entries per message


class Raft:
    def __init__(self, me: str, peers: list[str], log, vote, now: float, rng=random):
        """log: see journal.Journal. vote: load() -> (term, voted_for, ever_voted) and save(...), which must be durable."""
        self.me, self.peers, self.log, self.vote, self.rng = me, [p for p in peers if p != me], log, vote, rng
        self.term, self.voted, self.ever_voted = vote.load()
        if log.last[1] > self.term:  # a database restored from a backup, without the votes
            self.term, self.voted = log.last[1], None
        self.role = "follower"
        self.leader: str | None = None
        self.commit = 0  # not remembered over a restart; the leader tells
        self.rebuild = False
        self.deposed = False
        self.outbox: list[tuple[str, dict]] = []
        # When a leader was last heard from. A node that restarts may have promised one its loyalty
        # just before, so it counts from now, unless it never took part in anything.
        self.contact = -1e9 if self.term == 0 else now
        self.timer, self.patience = now, self._patience()
        self.votes: set[str] = set()
        self.next: dict[str, int] = {}
        self.match: dict[str, int] = {}
        self.acked: dict[str, float] = {}  # when the last message that each peer answered was sent
        self.sent: dict[str, float] = {}
        self.busy: set[str] = set()  # peers that have not answered the message of that time
        self.lost: set[str] = set()  # peers that need a copy of the whole state

    def _patience(self) -> float:
        return self.rng.uniform(*ELECTION)

    @property
    def majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    def _set_term(self, term: int, voted: str | None = None) -> None:
        if term > self.term and self.role == "leader":
            self.deposed = True
        self.term, self.voted, self.ever_voted = term, voted, self.ever_voted or voted is not None
        self.vote.save(term, voted, self.ever_voted)

    def _follow(self, leader: str | None) -> None:
        if self.role == "leader":
            self.deposed = True
        self.role, self.leader = "follower", leader

    # ---- Time ----

    def tick(self, now: float) -> None:
        if self.deposed:
            return
        if self.role == "leader":
            if now - self._majority_heard(now) > ELECTION[1]:
                self._follow(None)  # cut off: clients must not wait for a leader that cannot do anything
                return
            for p in self.peers:
                if now - self.sent.get(p, -1e9) >= HEARTBEAT * (2 if p in self.busy else 1):
                    self._send_entries(p, now)
        elif now - self.timer > self.patience:
            self.timer, self.patience = now, self._patience()
            self.role, self.leader, self.votes = "candidate", None, {self.me}
            self._ask(trial=True)

    def _ask(self, trial: bool) -> None:
        idx, term = self.log.last
        for p in self.peers:
            self.outbox.append((p, {"type": "vote", "trial": trial, "from": self.me, "term": self.term + trial,
                                    "last": idx, "last_term": term}))
        self._count(trial)

    def _count(self, trial: bool) -> None:
        if len(self.votes) < self.majority:
            return
        if trial:
            self.votes = {self.me}
            self._set_term(self.term + 1, self.me)
            self._ask(trial=False)
        else:
            self.role, self.leader = "leader", self.me
            last = self.log.last[0]
            self.next = {p: last + 1 for p in self.peers}
            self.match, self.acked, self.sent, self.busy, self.lost = dict.fromkeys(self.peers, 0), {}, {}, set(), set()
            self.elected_at, self.rebuild = self.timer, False
            self.log.apply(last)  # including what may not be committed: an entry of our own term will commit it
            self.log.lead(self.term)

    # ---- Messages ----

    def receive(self, m: dict, now: float) -> dict:
        return self._on_vote(m, now) if m["type"] == "vote" else self._on_entries(m, now)

    def _on_vote(self, m: dict, now: float) -> dict:
        # While a leader is alive its lease holds: nobody else is elected, however new their term is.
        attached = self.lease(now) if self.role == "leader" else now - self.contact < ELECTION[0]
        idx, term = self.log.last
        current = (m["last_term"], m["last"]) >= (term, idx)
        # A node that lost its disk cannot know what it once confirmed, so it must not decide who is up to date.
        wiped = idx == 0 and m["last"] > 0 and not self.ever_voted
        if attached or wiped or m["term"] < self.term:
            return {"term": self.term, "granted": False}
        if m["trial"]:
            return {"term": self.term, "granted": m["term"] > self.term and current}
        if m["term"] > self.term:
            self._set_term(m["term"])
            self._follow(None)
        granted = current and self.voted in (None, m["from"]) and not self.deposed
        if granted:
            self._set_term(self.term, m["from"])
            self.timer, self.patience = now, self._patience()
        return {"term": self.term, "granted": granted}

    def _on_entries(self, m: dict, now: float) -> dict:
        if m["term"] < self.term or self.deposed:
            return {"term": self.term, "ok": False}
        if m["term"] > self.term:
            self._set_term(m["term"])
            self.rebuild = False  # that was about another leader's log
        self._follow(m["from"])
        if self.deposed:
            return {"term": self.term, "ok": False}
        self.contact, self.timer, self.patience = now, now, self._patience()
        no = {"term": self.term, "ok": False}
        if self.log.last[0] < m["base"]:  # the leader no longer has the entries that are missing here
            self.rebuild = True
        if self.rebuild:
            return no | {"rebuild": True}
        last, base = self.log.last[0], self.log.base
        if m["prev"] > last:
            return no | {"next": last + 1}
        if m["prev"] >= base and self.log.term(m["prev"]) != m["prev_term"]:
            base = max(base, m["base"])
            if m["prev"] <= base:  # different below what one of the two has dropped: no common entry can be found
                self.rebuild = True
                return no | {"rebuild": True}
            return no | {"next": max(m["prev"] - BATCH // 4, base + 1)}
        for n, (term, data) in enumerate(m["entries"]):
            idx = m["prev"] + 1 + n
            if idx <= base or idx <= last and self.log.term(idx) == term:
                continue  # known
            if idx <= last:
                if idx <= self.log.applied:
                    self.rebuild = True
                    return no | {"rebuild": True}
                self.log.cut(idx)
            self.log.append(idx, m["entries"][n:])
            break
        known = m["prev"] + len(m["entries"])
        self.commit = max(self.commit, min(m["commit"], known))
        self.log.apply(self.commit)
        return {"term": self.term, "ok": True, "match": known}

    def reply(self, peer: str, m: dict, r: dict | None, now: float) -> None:
        """The answer to a message from the outbox. None if there was none."""
        if m["type"] == "entries" and self.sent.get(peer) == m["sent"] and r is not None:
            self.busy.discard(peer)
        if r is None or self.deposed:
            return
        if r["term"] > self.term:
            self._set_term(r["term"])
            self._follow(None)
            return
        if m["type"] == "vote":
            if self.role == "candidate" and r["granted"] and m["term"] == self.term + m["trial"]:
                self.votes.add(peer)
                self._count(m["trial"])
            return
        if self.role != "leader" or m["term"] != self.term:
            return
        if r["term"] == self.term:
            self.acked[peer] = max(self.acked.get(peer, -1e9), m["sent"])
        if r["ok"]:
            self.lost.discard(peer)
            self.match[peer] = max(self.match[peer], r["match"])
            self.next[peer] = self.match[peer] + 1
            self._advance()
        elif r.get("rebuild"):
            self.lost.add(peer)
            return
        elif "next" in r:
            self.lost.discard(peer)
            self.next[peer] = max(1, min(r["next"], self.log.last[0] + 1))
            if self.next[peer] <= self.match[peer]:  # it lost what it had confirmed: a replaced disk, or an old answer
                self.match[peer] = 0
        else:
            return
        if self.next[peer] <= self.log.last[0]:
            self._send_entries(peer, now)

    def _send_entries(self, p: str, now: float) -> None:
        self.sent[p] = now
        self.busy.add(p)
        m = {"type": "entries", "from": self.me, "term": self.term, "commit": self.commit, "sent": now, "entries": [], "base": self.log.base}
        prev = self.next[p] - 1
        if prev < self.log.base or p in self.lost:
            # The peer decides from "base" whether it needs a copy. If not, its answer tells how far its log goes.
            prev = self.log.last[0]
        else:
            m["entries"] = self.log.read(self.next[p], BATCH)
        m["prev"], m["prev_term"] = prev, self.log.term(prev)
        self.outbox.append((p, m))

    # ---- For the leader ----

    def kick(self, now: float) -> None:
        """There are new entries."""
        for p in self.peers if self.role == "leader" and not self.deposed else ():
            if p not in self.busy and self.next[p] <= self.log.last[0]:
                self._send_entries(p, now)
        if not self.peers:
            self._advance()

    def _advance(self) -> None:
        idx = sorted([self.log.last[0], *self.match.values()])[-self.majority]
        if idx > self.commit and self.log.term(idx) == self.term:
            self.commit = idx

    def _majority_heard(self, now: float) -> float:
        """The latest time after which a majority, counting this node, is known to have answered."""
        times = sorted([now, *(self.acked.get(p, self.elected_at) for p in self.peers)])
        return times[-self.majority]

    def lease(self, now: float) -> bool:
        """Is it certain that no other leader exists at this moment?"""
        times = sorted([now, *(self.acked.get(p, -1e9) for p in self.peers)])
        return self.role == "leader" and not self.deposed and now - times[-self.majority] < LEASE

    def outranked(self, term: int) -> None:
        """Somebody has seen a higher term."""
        if term > self.term:
            self._set_term(term)
            self._follow(None)

    def rebuilt(self) -> None:
        """The state was replaced with a copy from the current leader."""
        self.rebuild = False
