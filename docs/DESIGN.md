# Design: Mini Distributed Cloud Object Store

This document explains how the system meets the requirements in `docs/SPEC.md` and why it is built this way. For build and usage instructions, see `README.md`.

## Overview

| Component | Count | Role | State |
|---|---|---|---|
| Controller | 1 | Public REST API, metadata, placement, failure detection, repair | SQLite at `/data/meta.db` (named volume) |
| Worker | 4 | Stores chunk files, verifies them on read, sends heartbeats | Chunk files at `/data/chunks` (one named volume each) |
| Client | 1 or more | `osc` command-line tool; talks only to the controller | none |

Stack:
- Python 3.12, FastAPI and uvicorn, httpx, SQLite (stdlib `sqlite3`), Typer, pytest
- Docker Compose for deployment; no Kubernetes, as the spec requires

There is no message queue. All background work runs in one asyncio loop inside the controller, and the database is the queue: each pass recomputes what needs doing from the current state. This keeps the moving parts to the six containers the spec asks for, and there is no separate queue that could lose or duplicate jobs.

## Configuration

Every tunable is an environment variable read by the service's `config.py` and set in `docker-compose.yml`.

| Variable | Value | Used by | Meaning |
|---|---|---|---|
| `CHUNK_SIZE` | 1048576 | controller | 1 MB, fixed by the spec |
| `REPLICATION_FACTOR` | 2 | controller | fixed by the spec |
| `HEARTBEAT_INTERVAL` | 3 s | worker | time between heartbeats |
| `WORKER_TIMEOUT` | 10 s | controller | no heartbeat for this long means the worker is dead |
| `REPAIR_DELAY` | 15 s | controller | grace period before a dead worker's chunks are re-replicated |
| `MAINTENANCE_TICK` | 2 s | controller | time between maintenance passes |
| `SCRUB_INTERVAL` | 60 s | controller | time between full integrity scrubs |
| `WORKER_ID`, `WORKER_URL`, `CONTROLLER_URL`, `DATA_DIR` | per container | worker, client | identity and addresses |

The controller runs as a single uvicorn process, because the maintenance loop and its lock live in that process.

## Database

The controller's metadata is stored in SQLite, in WAL mode with foreign keys enabled. All access goes through one connection guarded by a lock.

| Table | Contents |
|---|---|
| `objects` | id (uuid4), name, size, content_type, checksum (sha256 of the whole object), num_chunks, status (`pending`/`complete`/`deleting`), created_at, modified_at, owner (the uploading user) |
| `custom_metadata` | (object_id, key) → value; deleted along with the object |
| `chunks` | id = `<object_id>-<index:05d>`, object_id, idx, size, checksum (sha256); deleted along with the object |
| `replicas` | (chunk_id, worker_id) → state (`ok`/`corrupt`); deleted along with the chunk |
| `workers` | id, url, status (`alive`/`dead`), last_heartbeat, last reported chunk count and free disk |
| `users` | username, bcrypt password hash, role (`admin`/`user`); written from `AUTH_USERS` at startup |
| `events` | timestamped log of what the system detected and did (shown by `osc events`) |

**The checksum in `chunks` is the authority for integrity.** A copy is good only if its bytes hash to that value. The checksum file stored by the worker exists only so the worker can check itself.

**Available copy:** a replica with state `ok` on a worker whose status is `alive`. Every replication count in the system uses this definition. Replica rows are kept when a worker dies, so its copies count again once it returns and passes reconciliation.

**Object status:**
- `pending` objects are uploads in progress; clients get 404 for them.
- `deleting` objects return 409 for every operation.
- Only `complete` objects are listed or repaired.

## Upload, download and placement

### Upload
`POST /api/v1/objects` runs these steps:
1. Validate the request: `file` is required, and `metadata` must be a flat JSON object.
2. Return 503 if fewer than 2 workers are alive.
3. Insert the object as `pending`.
4. Read the file 1 MB at a time. For each chunk:
   - compute its sha256 and add it to the whole-object hash
   - choose 2 workers
   - write both copies in parallel; each worker checks the bytes against the `X-Chunk-Checksum` header before storing them
5. If a write fails, try another alive worker. If 2 copies cannot be stored, delete everything already written and return 503.
6. Mark the object `complete` and return 201 with its full metadata.

Only one chunk is held in memory at a time.

### Placement
Workers are chosen one copy at a time. Each pick takes the alive worker holding the fewest chunks. Ties are broken by distance from a preferred position in the sorted worker list: the first copy prefers position `index`, and the second is offset by a stride that changes with the chunk index.

The result is balanced, and consecutive chunks use different **pairs** of workers. The 6 chunks of a 5.5 MB file use all 6 possible pairs, so losing any two workers never takes out a long run of chunks, and re-replication after a failure draws on every surviving worker. A simpler single rotation was tried first, but it always paired worker1 with worker2 and worker3 with worker4.

### Download
`GET /api/v1/objects/{id}` runs these steps:
1. Before sending anything, check that every chunk has at least one available copy. If one doesn't, return 503 with a JSON error.
2. Stream the chunks in order with `Content-Type`, `Content-Length`, `Content-Disposition` and `ETag` (the object's sha256) headers.
3. For each chunk, try its available copies in **read order**: sorted by worker id, rotated by the chunk index. This is deterministic, which makes the corruption demo repeatable, and it spreads reads across the two holders. What happens next depends on the copy:

| Copy result | Action |
|---|---|
| Bytes match the checksum | sent to the client |
| Worker reports corrupt (409), or bytes don't match | replica marked `corrupt`, event logged, next copy tried |
| Worker says the chunk is missing (404) | replica row removed, event logged, next copy tried |
| Worker unreachable | next copy tried |

4. If every copy of a chunk fails after streaming has started, the connection is closed early. The client receives fewer bytes than `Content-Length` and knows the download failed. **Corrupt bytes are never sent.**

## Worker

- **Storage:** each chunk is stored as `/data/chunks/<chunk_id>` with its sha256 in `<chunk_id>.sha256`. Both are written atomically (temp file, fsync, rename), checksum file first, so a data file never exists without its checksum.
- **Chunk ids:** must match `<uuid>-<5 digits>`; anything else is rejected with 400, which also blocks path traversal.
- **Endpoints (SPEC §6):**
  - `PUT /internal/chunks/{id}`: checks the body against `X-Chunk-Checksum`
  - `GET /internal/chunks/{id}`: re-hashes the file and returns 409 `corrupt` on a mismatch
  - `DELETE /internal/chunks/{id}`
  - `GET /internal/workers/{id}/chunks`: with `?verify=true`, re-hashes every chunk and reports the actual sha256
- **Startup:** registration runs as a background task, so the HTTP server is already accepting requests when the controller learns about the worker. The worker registers (retrying with backoff), then sends a heartbeat every 3 s. A 404 reply to a heartbeat means the controller does not consider it alive (for example after a controller restart, or after being marked dead), and the worker registers again.

The controller never calls a worker back inside the registration request. Reconciliation is queued for the next maintenance pass instead, which avoids a deadlock at startup.

## Maintenance loop

One asyncio task runs a pass every 2 s, or immediately when woken: a download wakes it after finding a bad copy, and so does a registration. Passes, reconciliation and manual scrubs share one lock, so they never interleave. Each pass:

1. **Liveness.** Mark dead any worker whose last heartbeat is more than 10 s old, and log how many copies became unavailable. For the first 10 s after the controller starts, this step is skipped so workers can send heartbeats first; otherwise a restarted controller would mark everyone dead.
2. **Reconcile** workers that just registered (see Reconciliation).
3. **Corrupt copies.** Delete each corrupt copy from its worker, but only if the chunk still has another available copy. If it doesn't, the corrupt copy is kept and a `data_lost` event is logged.
4. **Re-replication.** For each chunk with fewer than 2 available copies, read a verified copy and write it to an alive worker that doesn't hold it, chosen by the placement rule.
   - **Repair delay:** chunks that lost a copy to a worker dead for less than 15 s wait. A short restart therefore causes no data movement, and the "replication factor not maintained" state stays visible long enough to observe, as SPEC §7 asks. Corrupt or missing copies are repaired immediately.
   - If no worker can take the copy, the status reports the replication factor as not maintained.
5. **Trim.** For each chunk with more than 2 available copies (after a dead worker returns with its data), delete the extra copy from the worker holding the most chunks.
6. **Scrub.** Every 60 s, reconcile every alive worker. `POST /api/v1/admin/scrub` (or `osc scrub`) runs this immediately and then a repair pass.
7. **Cleanup.** Any `pending` or `deleting` object that this controller process is not currently handling is left over from a crash; purge its copies and rows.

Conditions that last, such as unavailable chunks, no target worker, or a repair still waiting, are logged once when they appear or change, not on every pass.

## Reconciliation

Reconciliation is one function, used after registration, by the periodic scrub and by the manual scrub. It asks the worker to re-hash every chunk it holds (`?verify=true`) and compares the result with the database:

| On the worker | In the database | Action |
|---|---|---|
| present, hash matches `chunks.checksum` | replica row exists | count as verified; set state `ok` |
| present, hash matches | chunk exists, no replica row | add replica row `ok` (trim removes it if it is extra) |
| present, hash differs, or its checksum file is damaged | chunk exists | mark replica `corrupt`, log an event |
| present | object or chunk does not exist | orphan from a delete while the worker was down: delete it |
| present | object is `pending` or `deleting` | skip; an upload or delete is in progress |
| absent | replica row exists | delete the row, log an event (re-replication restores the copy) |

Because it uses the actual hashes rather than the worker's stored checksums, reconciliation also catches corruption that happened while a worker was offline.

## Failure scenarios

| Scenario | Behaviour |
|---|---|
| A worker stops (`docker stop worker2`) | Marked dead after about 10 s; replication factor not maintained; downloads use the other copies. After 15 s more, chunks are re-replicated and the replication factor is maintained with 3 workers. |
| The worker restarts (`docker start worker2`) | It registers, its chunks are verified, and copies now beyond 2 are trimmed. If it returns within the repair delay, nothing is copied at all. |
| Two workers holding the same chunk stop | That chunk has no available copy: downloads of its object return 503 until a holder returns. |
| Fewer than 2 workers alive | Uploads return 503. |
| Corruption of the copy read first | Detected on download; the other copy is served; the bad copy is deleted and re-created within seconds. |
| Corruption of a copy downloads don't read | Found by the periodic or manual scrub and repaired the same way. |
| Both copies of a chunk corrupt | The download aborts without sending bad bytes; later downloads return 503; the corrupt copies are kept and a `data_lost` event is logged. |
| Controller restart | Metadata persists on its volume. Workers keep sending heartbeats, and every known worker is reconciled once on startup. Unfinished uploads and deletes are cleaned up. |
| Full `docker compose down` / `up` | All objects persist on named volumes. |

## Web console

The controller serves a single static page at `GET /` (`controller/app/static/index.html`). It is plain HTML, CSS and JavaScript, with no build step and no extra dependencies. It adds no new server logic: it polls the status, objects, metadata and events endpoints every 2 s, and uploads, edits metadata and deletes through the same public API as `osc`. Its chunk map shows each chunk's copies per worker in read order, marked intact, corrupt or offline, so failure and corruption handling can be watched as it happens. Its successful read-only polling requests are left out of the controller's access log.

Stopping workers and corrupting data are deliberately not buttons: the spec asks for `docker stop worker2`, and `scripts/corrupt_chunk.sh` damages files directly on the worker. The console only shows how the system reacts.

## Authentication and access control

Authentication is on by default (`AUTH_ENABLED=true`); turning it off restores the open API exactly as the spec lists it.

**Tokens.** The controller is its own OAuth2 authorization server, so no external identity provider is needed and the project still runs offline. `POST /api/v1/auth/token` takes a form-encoded request with one of two standard grants:
- `password` (username and password): used by people, the web console and `osc login`
- `client_credentials` (client id and secret, as form fields or HTTP Basic): used by programs, and by `osc` when `OSC_USERNAME`/`OSC_PASSWORD` are set

It returns a JWT signed with HMAC-SHA256. Claims: `sub` (user), `role` (`admin` or `user`), `iss`, `iat`, `exp` (60 minutes) and a random `jti`. Every `/api/v1` request must send it as `Authorization: Bearer <token>`. The signature, issuer and expiry are checked on every request, and the user's role is read again from the database, so a token cannot outlive a deleted account or a changed role. Errors use the OAuth2 codes (`invalid_grant`, `invalid_client`, `unsupported_grant_type`); a missing or bad token gets `401` with `WWW-Authenticate: Bearer`.

**Accounts.** `AUTH_USERS` (`name:password:role,...`) is written to a `users` table at startup, with passwords stored as bcrypt hashes. A failed login for an unknown user still runs one bcrypt comparison, so response time does not reveal which user names exist. The signing key comes from `JWT_SECRET`; if that is empty, a random key is generated once and kept on the controller's volume, so tokens survive a restart.

**Ownership.** Each object records the user who uploaded it. Users can list, download, edit and delete only their own objects. Someone else's object returns `404`, the same as an object that does not exist, so users cannot discover what others have stored. Admins see every object. The cluster status, events and scrub endpoints are admin-only (`403` for users), because events name every user's objects.

**Internal API.** User tokens protect only the public API, so the controller and the workers share a second secret, `INTERNAL_TOKEN`, sent as `X-Internal-Token`:
- The controller rejects worker registrations and heartbeats without it, so no one can add a fake worker.
- Every worker rejects `/internal` requests without it. Otherwise any container on the Docker network (a client container, for example) could read or delete chunks directly and bypass ownership.

**Clients.** `osc` keeps its token in a file inside its own container (`/tmp`), so each client container can be signed in as a different user. The web console keeps its token in the tab's `sessionStorage`, so each tab is its own session. It downloads through `fetch`, because a plain link cannot send the `Authorization` header.

**Not covered.** Traffic is plain HTTP, so tokens and passwords are readable on the network. Outside a single machine, a TLS reverse proxy would go in front of port 8000. There is no rate limiting of login attempts, and no way to revoke a single token before it expires other than deleting the account.

## Verification

- `tests/test_chunking.py`, `tests/test_placement.py` and `tests/test_security.py`: unit tests for exact 1 MB chunking (including 0-byte files and short reads), distinct and balanced placement, pair variety, read order, password hashing and JWT creation, expiry and tamper detection.
- `tests/test_e2e.py`: tests against the running stack. They cover:
  - round trips from 0 bytes to 5.5 MB
  - chunk files on disk
  - metadata and error codes
  - delete
  - worker failure and recovery
  - corruption of the first-read copy and of an unread copy
  - both copies corrupt
  - authentication: missing, forged and tampered tokens, both OAuth2 grants, ownership between users, admin-only endpoints and the internal shared secret
- `scripts/demo.sh`: every demonstration in SPEC §10, plus persistence and a security section with two client containers signed in as different users, with each step checked automatically.
