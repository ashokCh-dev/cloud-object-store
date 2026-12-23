# Design

How the object store works and why it was built this way. `README.md` shows how to use it, `CLUSTER.md` how to run it on several machines, and `BENCHMARKS.md` how it performs.

## Overview

```
  osc, browser, aws / boto3 / rclone
              │  native API /api/v1, S3 API
      ┌───────▼────────┐
      │   controller   │  SQLite: objects, chunks, who holds what
      │                │  encryption, placement, repair, scrub, tiering
      └─┬────┬────┬────┘
        │    │    │   ▲   chunks over HTTP(S)          heartbeats
   ┌────▼┐ ┌─▼───┐ ┌──┴──┐
   │ w1  │ │ w2  │ │ w3 …│  each: chunk files with checksums on its own disk
   └─────┘ └─────┘ └─────┘
```

- The **controller** is the only part that knows what an object is. It splits data into 1 MB chunks, encrypts them, decides where they go, and remembers it in SQLite.
- **Workers** store chunks by name. They check, list and delete them, and know nothing about objects, users or keys.
- **Clients** talk only to the controller.

Data passes through the controller. That limits the total speed to what one process can handle, but it keeps keys and access checks in one place, and it lets plain S3 tools work, which could not follow a redirect to several workers.

## Data model

| Table | One row per | Worth knowing |
|---|---|---|
| `objects` | object | status `pending`, `uploading`, `complete` or `deleting`; owner; S3 bucket and key; wrapped data key; storage class; `heat` |
| `parts` | part of a resumable upload | size, sha256, md5 |
| `chunks` | 1 MB chunk or parity chunk | position, **sha256 of the stored bytes**, stripe and shard if erasure coded |
| `replicas` | copy on a worker | state `ok` or `corrupt`, and when it was added |
| `workers` | worker | address, rack, alive or dead, disk size |
| `tombstones` | deleted object | leftover copies on returning workers may be destroyed |
| `users`, `s3_keys`, `buckets`, `events` | | |

The checksum in `chunks` is the authority on whether bytes are right. A worker's own checksum file only lets it notice damage by itself.

A copy counts as **available** when its state is `ok` and its worker is alive. The rows of a dead worker are kept, so if it comes back, its chunks are used again without copying.

SQLite runs in WAL mode with full synchronisation, so an upload that was confirmed survives a power cut. Long scans use their own connection and do not hold up requests.

## Writing

1. Take one of `MAX_TRANSFERS` places. If none is free within 10 s, answer `503 slow_down` with `Retry-After`.
2. Create the object as `pending` and give it a random data key.
3. Read 1 MB at a time. Encrypt each chunk, hash the result, and write it to the chosen workers in parallel, up to 4 chunks at once. A worker checks the hash, writes a temporary file, syncs it and renames it.
4. If a worker fails, use another one, and avoid the failed one for the rest of the upload.
5. When every chunk has its copies, record all of it in one transaction and answer `201`.

If anything goes wrong, the copies already written are deleted and nothing is recorded. After a crash in the middle, the controller finds the `pending` row when it starts again and cleans up.

**Resumable uploads** send parts in any order and may repeat them. The object appears only when `complete` puts the parts together, in one transaction. Unfinished uploads are removed after 24 hours.

## Reading

Before the first byte is sent, every chunk of the requested range must have an available copy; otherwise the answer is `503`. Then the chunks are fetched, a few ahead of what the client has received. Each one is checked against its sha256 and decrypted, and a wrong or missing copy is replaced by the next one. The bad copy is recorded and the repair task is woken.

If every copy of a chunk fails in the middle of a download, the connection is closed early. The client sees fewer bytes than announced. **Wrong bytes are never sent.**

Range requests read only the chunks they need, and `If-Range` stops a continued download from mixing two versions.

## Two ways to be redundant

| | Replicated | Erasure coded (3+2) |
|---|---|---|
| Stored | 2 full copies of each chunk | 3 data chunks and 2 parity chunks, one copy each |
| Survives losing | 1 worker | any 2 workers |
| Disk per byte | 2.0 | 1.67, more for small objects |
| Repairing one lost chunk reads | 1 chunk | 3 chunks |
| Reading | from any copy | directly; decoded only if a data chunk is missing |

**Encoding** is Reed-Solomon over GF(256) with a Cauchy matrix (`erasure.py`). Data chunks are stored unchanged, so a normal read costs the same as for a replicated object. It is written in plain Python without extra packages: multiplying a block by a constant is one `bytes.translate`, and adding blocks is an XOR of big integers. Both run in C, at about 300 MB/s per core.

Every rebuilt chunk is checked against its recorded sha256, so a mistake in decoding cannot go unnoticed.

A write is accepted with `k+1` of the `k+m` blocks: one more can still be lost, and repair adds the rest.

**Storage classes.** `replicated` and `erasure` are the user's choice and never change by themselves. `auto`, the default, starts replicated and then follows use:
- not read for `COLD_AFTER_HOURS` (a week): becomes erasure coded
- read `HOT_READS` times (3) within about a day: becomes replicated again. Each read adds 1 to the object's heat, which halves every day
- objects under 1 MB stay replicated: they would need three blocks for one block of data

Changing the class never rewrites the data chunks. Going cold writes parity and drops the second copies; going hot drops parity and copies the chunks. The object can be read all the time. `BENCHMARKS.md` measures what this saves and costs.

## Placement

For each copy, take the rack that has the fewest copies of this chunk, then the worker with the lowest load, which is its number of chunks divided by its disk size. A disk twice as big gets twice as much. Ties are broken by a position that changes with the chunk number. This mixes the pairs of workers, so after a failure all remaining workers share the copying.

The blocks of a stripe are placed as if they were copies of each other: losing one worker must not cost two blocks.

## Failures

Four tasks run in the background, independently, so that slow work never delays noticing a failure:

| Task | Runs | Does |
|---|---|---|
| liveness | every 2 s | marks workers dead after 10 s without a heartbeat |
| repair | every 2 s, or at once when woken | checks returning workers, removes corrupt copies, restores missing ones, removes extra ones, cleans up after crashes |
| scrub | every 60 s in the demo, daily in a cluster | re-reads and re-hashes every chunk on every worker |
| tiering | every 60 s | changes the storage class of cold and hot objects |

**There is no queue of repair jobs.** Every pass asks the database which chunks have too few or too many copies. A list of jobs could go wrong or get lost; the difference between what is and what should be cannot. For the same reason there is no message broker: the only work that could go into one is already described by the database.

**Repair waits.** Chunks of a worker that just died are left alone for `REPAIR_DELAY` (15 s in the demo, 5 minutes in a cluster), because most machines that disappear are only rebooting. Damaged copies are repaired at once.

**Heartbeats use the monotonic clock,** because the wall clock can jump when a computer wakes up or synchronises its time, and every worker would look dead.

### Rules for destroying data

Most of the care in this system went into deletion. A copy is only destroyed when that is certainly right:

- A **corrupt copy** is deleted only after another copy of the chunk was read and found good. If there is none, it is kept and a `data_lost` event is logged.
- **Extra copies** are not removed while one of their holders has not been checked since it returned.
- A chunk whose object was **deleted** (there is a tombstone) is destroyed.
- A chunk **nobody knows** is moved to quarantine on the worker and kept for 7 days. It is more likely that the controller lost its memory than that the chunk is rubbish. If the chunk turns out to be needed, it is brought back.
- A worker remembers which cluster it belongs to and refuses to join another. A controller that starts with an empty database therefore cannot make the workers throw everything away.
- Copies recorded after a worker made its list are not judged by that list, so a scrub cannot forget an upload that finished meanwhile.

### What happens when

| Event | Result |
|---|---|
| One worker stops | Dead after 10 s, reads continue from other copies, repaired after 15 s more |
| It returns soon | Its chunks are checked and nothing is copied |
| It returns late | Its chunks are checked, extra copies are removed |
| Its disk was replaced | It registers empty, and the missing copies are restored from the others |
| Two workers stop at once | Chunks with both copies there give `503` until one returns. Erasure-coded objects stay readable |
| A copy is damaged | Found by the next read or scrub, replaced within seconds |
| Every copy is damaged | Reads end early or give `503`; what is left is kept |
| The only controller stops | Nothing can be read or written until it is back. No data is lost |
| One of three controllers stops | If it was leading, another takes over in about 5 s |
| The only controller loses its disk | Workers refuse to join the new one. Restore the backup and they return |
| One of three loses its disk | It copies the database from the leader |

## Security

- **Encryption at rest.** Each object has its own AES-256-GCM key, stored encrypted with the master key. The chunk's name is authenticated too, so chunks cannot be swapped. Workers never see plain data. **Losing the master key loses every object**, so `scripts/backup.sh` saves it with the database.
- **In transit.** With certificates set, everything uses TLS, and the controller and workers trust only your own certificate authority.
- **Users.** The controller issues OAuth2 tokens (HS256 JWT, 60 minutes). Roles are read from the database on every request, so removing a user works at once.
- **Ownership.** Someone else's object gives `404`, not `403`, so nobody can find out what exists.
- **Internal calls** need a shared token. Otherwise anyone who can reach a worker could go around the access checks.
- **S3 requests** are checked with AWS Signature Version 4, including the hash of the body and of every part of a chunked upload.

## S3 API

Requests with an AWS signature are answered by `s3.py`, on the same port. Supported: buckets, put, get (with ranges), head, copy, delete, bulk delete, listing (v1 and v2, prefixes, delimiters, pages), multipart uploads, presigned URLs, user metadata and storage classes. Use path-style addressing.

Not supported: versioning, bucket policies and ACLs, lifecycle rules, tagging, and Signature Version 2.

## Behaviour under load

- `MAX_TRANSFERS` (64) limits transfers in progress. Without a limit, each new client takes about 8 MB, until the controller runs out of memory and everybody fails. With it, extra clients wait and then get a clear `503`.
- Calls to workers are limited to 64 in all and 16 per worker. They wait in line before the HTTP client, because its connection pool searches the whole line on every event. With 64 uploads of 3 copies, that alone kept the controller so busy that healthy connections timed out.
- Repair works in batches of 256 and lets requests through in between. `bench/scale.py` runs it on made-up databases of up to a million chunks.

## Limits

- **One controller does all the work.** Standby controllers can take over (`REPLICATED_CONTROLLER.md`), but they do not add speed: all data passes through the leader.
- **Everything has been tested on one computer.** Separate machines were only simulated.
- **Rack labels are trusted.** The system cannot know that two machines share a power strip.
- **No rebalancing.** A new worker fills up with new data; old data does not move to it.
- **Small objects** take a file with its checksum file per copy, however small they are.
- **No limit on login attempts, and no storage quotas per user.**

## Where to find things

| File | Role |
|---|---|
| `controller/app/storage.py` | Write, read, delete; replication and stripes |
| `controller/app/maintenance.py` | Liveness, repair, scrub, tiering |
| `controller/app/placement.py`, `erasure.py`, `crypto.py`, `chunking.py` | Pure functions, tested on their own |
| `controller/app/db.py` | Every SQL statement |
| `controller/app/ha.py`, `raft.py`, `journal.py` | Several controllers: network and takeover, consensus, the log of changes |
| `controller/app/workers.py` | HTTP calls to workers |
| `controller/app/api_public.py`, `api_uploads.py`, `api_cluster.py`, `auth.py` | Native API |
| `controller/app/s3.py`, `s3_auth.py` | S3 API |
| `controller/app/api_internal.py` | Registration and heartbeats |
| `controller/app/static/index.html` | Web console, one file without a build step |
| `worker/app/` | `store.py` files on disk, `main.py` HTTP API, `heartbeat.py` registration, `fence.py` refusing replaced leaders |
| `client/osc.py` | Command-line client |

## Tests

- **Unit tests** run the real storage and maintenance code against workers in memory: crashes, corruption, races, clock jumps, every pair of lost workers.
- **End-to-end tests** run against Docker: failures with `docker stop`, damaged files, the S3 API through `boto3`, resumed uploads.
- `scripts/cluster_sim.sh` uses the multi-machine files with TLS, cuts a network, kills a machine, and destroys and restores the controller.
- `tests/test_raft.py` runs the consensus code through random disasters in simulated time, and `scripts/failover_test.py` breaks real controllers under load.
- `scripts/demo.sh` shows everything step by step and checks each step.
