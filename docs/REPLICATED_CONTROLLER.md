# Several controllers

The controller knows which chunks make up which object. With only one, nothing can be read or written while it is down, although every chunk is safe on the workers. With three, any one of them may fail and the cluster carries on by itself.

```bash
docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d --build --wait
python scripts/failover_test.py
```

It is off unless `CONTROLLERS` names more than one.

## Goals

1. An upload that was confirmed is never lost.
2. Service returns by itself within a few seconds.
3. Two controllers never act at the same time in a way that destroys data.

The third is the hard one. A controller that was only slow, or cut off from the others, still believes it is in charge. If it goes on removing "extra" copies from an old database while the new one repairs, the two together can delete the last copy of a chunk.

## Options

| Option | Good | Bad |
|---|---|---|
| Copy the SQLite file continuously to a second machine (Litestream) | Almost no code | Loses the last moments of writes; somebody has to switch over by hand; nothing prevents two controllers |
| Keep the metadata in etcd | Proven consensus, leases built in | The data model is relational; listing, repair and status rely on SQL |
| Keep the metadata in rqlite (SQLite copied with Raft) | Proven consensus | It cannot keep a transaction open between requests, and 11 transactions here read before they decide what to write. Each would have to be rewritten. One more service to run |
| **Raft inside the controller** | The transactions stay as they are; nothing else to run | Consensus code is easy to get almost right, so it needs its own kind of testing |

The last one was built. For a system that others depend on, etcd or rqlite would be the safer choice, because their consensus code has years of use behind it. Here, understanding it was part of the aim.

## How it works

```
        clients ── any controller; a follower passes requests to the leader
   ┌────────────┐  ┌────────────┐  ┌────────────┐
   │controller 1│  │controller 2│  │controller 3│
   │  (leader)  │  │ (follower) │  │ (follower) │
   │ SQLite+log ├──┼►SQLite+log ├──┼►SQLite+log │
   └─────┬──────┘  └────────────┘  └────────────┘
         │ every call carries the leader's term
     workers refuse calls with an older term
```

**What is copied.** The leader runs a transaction on its own SQLite and records the statements that changed something. The record goes into a log table in the *same* transaction, so database and log cannot disagree. The followers receive the log and run the same statements. For this, statements must not depend on where they run: times and random values are always parameters.

**When an answer leaves.** The leader changes its own database first and then copies the change. This is the reverse of textbook Raft, and it is what lets the transactions stay as they are. The price is a rule: *nothing leaves the leader before a majority has stored every change made so far.* It applies in exactly two places, one in front of all answers to clients (`Gate` in `ha.py`) and one in front of every deletion on a worker (`workers.py`).

**Losing the lead.** A leader that loses its position may have changes in its database that nobody else has. It starts its process again, so nothing in its memory can be wrong either. If its log contradicts the new leader's, it copies the leader's whole database.

**One leader.** Votes follow Raft, with two additions. A candidate first asks whether it *could* win, and nobody votes while they still hear from a leader. A controller with a bad connection therefore cannot interrupt a working cluster. It also makes a lease possible: a leader that reached a majority less than 2 s ago knows that nobody else can have been elected, since that takes at least 3 s of silence. So reads need no extra round trip.

**Fencing.** A lease alone is not enough, because a process can be frozen right after it checked. Every call to a worker carries the *term*, a number that grows with each election. Workers remember the highest one on disk and refuse lower ones. Before a new leader removes any extra copy, it asks each worker for its list of chunks. That call announces the new term, and it is answered only when changes the old leader had started are finished.

**Heartbeats** of the workers stay in the leader's memory and are saved once a minute. Otherwise each would be a change to copy. A new leader gives every worker a full timeout before it calls one dead.

## How it is tested

**In a simulator** (`tests/test_raft.py`). `raft.py` has no network and no clock; both are passed in. The test runs three or five controllers in simulated time with messages that are lost, delayed and doubled, and with crashes, freezes, cut connections and erased disks. It checks that no confirmed change is ever lost, that two leaders never hold a lease at once, and that all databases end up equal. To find out whether the test can see mistakes at all, 13 were put into the code on purpose, such as forgetting a vote after a restart. At first it missed 4, so the disasters were made harsher and direct tests were added. Now it finds all 13. A long run covered 10,000 random histories.

**Every storage test runs twice**, with one controller and with the log. Afterwards the log is played into an empty database, which must become identical. This found a real bug: statements with `RETURNING` were not recorded.

**On real containers** (`scripts/failover_test.py`), with clients that upload, delete, change and read through all three controllers while the leader is killed, frozen, cut off, killed together with a worker, and while a controller loses its disk.

Result of one run with 8 clients: 2,325 changes confirmed, nothing lost, all three databases identical at the end.

| Failure | No change was confirmed for |
|---|---|
| Leader killed | 4.4 s |
| Leader frozen for 8 s | 7.5 s |
| Leader cut off from the network for 8 s | 4.3 s |
| Leader and a worker killed together | 4.6 s |
| A follower loses its disk | 0.1 s |

A takeover starts after 3 to 5 s of silence, and a new leader works about a second later. With a frozen leader it can look longer to a client that is connected to exactly that controller, because it first has to give up waiting; the clients in this test do so after 4 s.

This test found three problems that the simulator had not: requests passed on to a frozen leader waited for it even after a new one was elected; so did a controller copying the database, which held up the election; and a controller with a new disk copied the database again and again instead of once. The simulator now covers the last one.

## Limits

- **Two of three must be alive.** Otherwise nothing is confirmed, and requests get `503`. Three controllers on two machines do not survive the loss of the machine that has two of them.
- **It does not add speed.** All data still passes through the leader.
- Transfers in progress break off in a takeover. Uploads in parts continue, because finished parts are in the database.
- A request can end with `503 unconfirmed`: the change may or may not have happened, because the leader failed between storing and answering. Repeating reads and part uploads is safe. For a new object, look before repeating.
- The set of controllers is fixed in the settings. Changing it means stopping all of them.
- A controller whose disk was erased does not vote until it has the leader's database again. If two lose their disks at the same time, restore a backup on all three.
