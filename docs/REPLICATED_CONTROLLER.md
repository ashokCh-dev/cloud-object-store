# Design: more than one controller

**Status: not built.** This is the plan for the next large step. It is written down because the controller is the biggest weakness of the current system.

## The problem

There is one controller. While it is down, nothing can be read or written, although every chunk is safe on the workers. If its disk is lost, objects uploaded since the last backup are lost too.

Goal: with 3 controller machines, any one may fail at any moment, and
1. an upload that was confirmed is never lost,
2. service returns by itself within about 15 seconds,
3. two controllers never act at the same time in a way that destroys data.

The third is the hard one. A controller that was only slow, or cut off from the others, still believes it is in charge. If it goes on trimming "extra" copies from an old database while the new one repairs, the two together can delete the last copy of a chunk.

## Options

| Option | Good | Bad |
|---|---|---|
| Copy the SQLite file continuously to a second machine (Litestream) | Almost no code | Loses the last moments of writes; somebody has to switch over by hand; nothing prevents two controllers |
| Keep the metadata in etcd | Proven consensus, leases built in | The data model is relational, and listing, repair and status rely on SQL. Everything would be rewritten |
| **Keep the metadata in rqlite** (SQLite copied with Raft) | Keeps the schema and the queries; proven consensus | Transactions must be sent in one request; every write needs a round trip between machines |
| Own Raft inside the controller | Most to learn, no other service to run | Consensus code is easy to get almost right. It would need far more testing than the rest of the project |

**Recommendation: rqlite.** It removes the hardest part, and what is left is specific to this project and worth studying: safe takeover.

## Design

```
        clients ── any controller; a follower passes requests to the leader
   ┌────────────┐  ┌────────────┐  ┌────────────┐
   │controller 1│  │controller 2│  │controller 3│
   │  (leader)  │  │ (follower) │  │ (follower) │
   │   rqlite ◄─┼──┼─► rqlite ◄─┼──┼─► rqlite   │
   └─────┬──────┘  └────────────┘  └────────────┘
         │ every call carries the leader's term
     workers refuse calls with an older term
```

**One leader.** A row `leader(term, holder, expires)` is the lease. A controller takes it with one guarded write: `UPDATE ... SET term = term + 1 ... WHERE expires < now`. The leader renews it every 3 s for 10 s. If it cannot renew, it stops all work *before* the lease ends, measured on its own monotonic clock from the moment it *sent* the last successful renewal.

**Fencing.** A lease alone is not enough: a process can be paused right after it checked. So every call to a worker carries the `term`. A worker remembers the highest term it has seen, on disk, and refuses anything lower. When a new leader starts, it first announces its term to all workers it can reach. From then on, the old one can neither write nor delete anything there. The same number guards the database: every write by a leader includes `WHERE term = ?`.

**Workers that did not hear about the new term.** They might still obey the old leader. So a new leader treats a worker as unverified until that worker has accepted the term and its chunks were checked. The existing rule already covers the rest: copies on unverified workers serve reads, but do not count when deciding whether another copy may be destroyed.

**What is lost in a takeover.** Uploads and downloads in progress break off. Resumable uploads continue, because finished parts are in the database. Chunks written for unfinished uploads are cleaned up as they are now.

**Keys.** All controllers need the same master key and token secret. They are given as settings, not generated on one machine's disk.

## What has to change

1. `db.py`: 11 transactions read first and then decide what to write. rqlite cannot keep a transaction open between requests, so each one becomes a single batch with its conditions in SQL. This is most of the work.
2. Heartbeats would be a replicated write every 3 s per worker. They move into the leader's memory; only "alive" and "dead" are stored. A new leader waits one heartbeat timeout before it calls anyone dead, as a restarted controller does today.
3. `workers.py` and the worker API: the `term` header, and refusing old terms.
4. A lease task, and background tasks that run only on the leader.
5. Followers pass requests on. Later, they could serve downloads themselves, which would also raise the total speed.

## How to know that it works

Failure tests are the point of this work, not an extra. While clients upload, read, overwrite and delete, and record every answer they got:
- kill the leader, again and again
- pause it with `SIGSTOP` for longer than the lease, then let it continue
- cut it off from the other controllers but not from the workers, and the other way round

Afterwards, every confirmed upload must be readable with the right contents, every confirmed delete must be gone, and every chunk must have its full number of copies.

The interesting measurements are how long service is interrupted and how much slower small uploads become.
