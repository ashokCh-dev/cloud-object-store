# Mini Distributed Cloud Object Store

A distributed object store that runs locally on Docker. It has **1 controller**, **4 storage workers** and **1+ clients**. Each object is split into **1 MB chunks**, and every chunk is stored on **2 different workers**. The system detects failed workers and corrupted data on its own and repairs both.

Requirements: `docs/SPEC.md` (a copy of the project brief). Design and rationale: `docs/DESIGN.md`.

```
                 ┌──────────── client container(s) ────────────┐
                 │  osc upload / download / meta / status ...  │
                 └──────────────────────┬──────────────────────┘
                                        │ REST  /api/v1/...
                         ┌──────────────▼──────────────┐
   host :8000  ─────────►│         controller          │  SQLite metadata (volume)
                         │ API · placement · repair    │  heartbeat monitor
                         └──┬──────┬──────┬──────┬─────┘  maintenance loop
              /internal/... │      │      │      │  ▲ register / heartbeat
                    ┌───────▼┐ ┌───▼────┐ ┌▼──────┐ ┌▼───────┐
                    │worker1 │ │worker2 │ │worker3│ │worker4 │  each: chunk files +
                    │ volume │ │ volume │ │ volume│ │ volume │  sha256 sidecars
                    └────────┘ └────────┘ └───────┘ └────────┘
```

## Quick start

Requires Docker with Compose v2 (`docker compose`). Nothing else is needed on the host.

```bash
export UID GID=$(id -g)               # Linux: lets the client container write ./demo-data as you
docker compose up -d --build          # build and start 1 controller, 4 workers, 1 client
docker compose ps                     # all containers should be Up (healthy)
scripts/demo.sh                       # run every required demonstration, plus security (~2 min)
scripts/demo.sh --pause               # same, but wait for Enter between sections
```

| Task | Command |
|---|---|
| Stop, keeping all data | `docker compose down` |
| Stop and **delete all data** | `docker compose down -v` |
| Logs | `docker compose logs -f controller` (or `worker2`, ...) |
| Web console | <http://localhost:8000/> |
| API docs (Swagger UI) | <http://localhost:8000/docs> |
| More clients | `docker compose up -d --scale client=2` |

## Authentication

Authentication is **on by default**. The controller is its own OAuth2 server: clients get a signed **JWT access token** from `POST /api/v1/auth/token` and send it as `Authorization: Bearer <token>` with every `/api/v1` request. Requests without a valid token get `401`.

| Account (demo) | Password | Role | Can do |
|---|---|---|---|
| `admin` | `admin123` | admin | every object, plus cluster status, events and scrub |
| `alice` | `alice123` | user | only the objects she uploaded |
| `bob` | `bob123` | user | only the objects he uploaded |

- **Ownership:** every object records who uploaded it. A user who asks for someone else's object gets `404`, exactly as if it did not exist, so users cannot even find out what others have stored. Admins see everything.
- **Admin-only endpoints:** `/api/v1/cluster/*` and `/api/v1/admin/scrub` return `403` to normal users, because cluster events mention every user's objects.
- **Grants:** `password` (people, the web console, `osc login`) and `client_credentials` (programs; `osc` uses it when `OSC_USERNAME`/`OSC_PASSWORD` are set). Tokens are HS256-signed, last 60 minutes, and carry the user name and role. Passwords are stored as bcrypt hashes.
- **Internal API:** controller and workers share a secret (`INTERNAL_TOKEN`). Workers reject `/internal` requests without it, so no other container can read or delete chunks directly and bypass ownership. The controller rejects worker registrations without it, so nobody can add a fake worker.
- **Configuration:** accounts come from `AUTH_USERS` (`name:password:role,...`). Set `AUTH_USERS`, `JWT_SECRET` and `INTERNAL_TOKEN` in the environment to replace the demo values. `AUTH_ENABLED=false` turns authentication off and gives the original open API.
- **Not covered:** traffic is plain HTTP. Outside a local machine, put a TLS reverse proxy in front of port 8000 so tokens and passwords are encrypted in transit.

## Web console

Open <http://localhost:8000/> in a browser while the stack is running and sign in (see the accounts above). The console is a single page served by the controller. It uses the same REST API as `osc` and refreshes every 2 seconds. **Each browser tab has its own session**, so two tabs signed in as `alice` and `bob` act as two separate clients. Admins see the whole page; normal users see only the upload box, their own objects and the object details. It shows:

- **Cluster health:** whether the replication factor is maintained, chunk counts, and a countdown while a repair is waiting.
- **Workers:** alive or dead, time since the last heartbeat, chunk copies and free disk.
- **Objects:** upload (with custom metadata), select, download and delete.
- **Object details:** system metadata, custom metadata that you can add to or remove (without re-uploading), and a chunk map showing which workers hold each chunk's two copies. Copies are marked intact, corrupt or offline, in the order a download reads them.
- **Event log:** failures, corruption and repairs as the system detects and handles them.
- **Run integrity scrub:** verifies every stored chunk now, the same as `osc scrub`.

Stopping workers and corrupting data are left to the terminal (`docker stop worker2`, `scripts/corrupt_chunk.sh`), so the console shows the system's reaction live.

## Using the client (`osc`)

The client container has the `osc` command. Its working directory `/work` is the host folder `./demo-data`, so put files there to upload them. `scripts/make_test_files.sh` creates sample files: a 5.5 MB binary, a PNG and a text file.

```bash
alias osc='docker compose exec client osc'      # optional shortcut

osc login -u admin                               # asks for the password; token kept in this client container
osc whoami                                       # admin (admin)
osc upload big.bin --meta owner=ashok --chunks   # upload; prints the object id and chunk locations
osc list                                         # id, size, content type, name
osc download <id> -o copy.bin                    # download; the client verifies the sha256
osc meta <id>                                    # system and custom metadata
osc set-meta <id> project=cloud --remove owner   # change metadata without re-uploading
osc chunks <id>                                  # every chunk and which workers hold its copies
osc delete <id>
osc status                                       # workers, replication state, corrupt copies
osc events                                       # what the system detected and repaired
osc scrub                                        # verify every stored chunk now
osc --json <command>                             # raw JSON output
osc logout
```

Each client container keeps its own login, so several containers can act as different users:

```bash
docker compose up -d --scale client=2
docker compose exec --index 1 client osc login -u alice
docker compose exec --index 2 client osc login -u bob
docker compose exec --index 1 client osc upload notes.txt     # owned by alice
docker compose exec --index 2 client osc list                 # bob does not see it
```

The same operations with `curl` from the host. First get a token:

```bash
TOKEN=$(curl -s -d grant_type=password -d username=admin -d password=admin123 \
        localhost:8000/api/v1/auth/token | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
AUTH="Authorization: Bearer $TOKEN"

curl -H "$AUTH" -F file=@demo-data/big.bin -F 'metadata={"owner":"ashok"}' localhost:8000/api/v1/objects
curl -H "$AUTH" -o copy.bin localhost:8000/api/v1/objects/<id>
curl -H "$AUTH" localhost:8000/api/v1/objects/<id>/metadata
curl -H "$AUTH" -X PATCH -H 'Content-Type: application/json' -d '{"project":"cloud","owner":null}' \
     localhost:8000/api/v1/objects/<id>/metadata
curl -H "$AUTH" -X DELETE localhost:8000/api/v1/objects/<id>
curl -H "$AUTH" 'localhost:8000/api/v1/objects?limit=20&offset=0'
curl -H "$AUTH" localhost:8000/api/v1/cluster/status
```

In Swagger UI (<http://localhost:8000/docs>), click **Authorize** and sign in to try the endpoints.

## REST API

### Client API (spec §5)

| Method | Endpoint | Success | Errors |
|---|---|---|---|
| POST | `/api/v1/objects` (multipart: `file`, optional `metadata` JSON) | 201 | 400 bad input, 503 fewer than 2 workers can store it |
| GET | `/api/v1/objects/{id}` | 200 (binary, original `Content-Type`) | 404, 409 being deleted, 503 a chunk has no intact copy |
| GET | `/api/v1/objects/{id}/metadata` | 200 | 404, 409 |
| PATCH | `/api/v1/objects/{id}/metadata` (JSON object; `null` removes a key) | 200 | 400, 404, 409 |
| DELETE | `/api/v1/objects/{id}` | 204 | 404, 409 |
| GET | `/api/v1/objects?limit=&offset=` | 200 | 400 |

Every endpoint above also returns `401` without a valid bearer token. Objects owned by someone else return `404`.

Every error body is JSON: `{"error": "<code>", "message": "<explanation>"}`.

Metadata contains the following fields:
- `id`, `name`, `size`, `content_type`, `checksum` (sha256), `num_chunks`, `created_at`, `modified_at`, `owner`
- `custom_metadata`: key-value pairs, with values stored as strings
- `chunks`: each chunk's index, id, size, checksum and `replicas` (worker, state, worker status). Replicas are listed in the order a download reads them.

### Authentication API

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/api/v1/auth/token` | OAuth2 token endpoint, form-encoded: `grant_type=password` (`username`, `password`) or `grant_type=client_credentials` (`client_id`, `client_secret`, or HTTP Basic). Returns `{"access_token", "token_type": "bearer", "expires_in", "username", "role"}`; errors use OAuth2 codes (`invalid_grant`, `invalid_client`, `unsupported_grant_type`). |
| GET | `/api/v1/auth/me` | the account the token belongs to |
| GET | `/api/v1/auth/config` | whether authentication is enabled (public) |

### Cluster API (extensions used by the demo; admin only)

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/api/v1/cluster/status` | workers, chunk replication counts, `replication_factor_maintained` |
| GET | `/api/v1/cluster/events?limit=` | log of detected failures, corruption and repairs |
| POST | `/api/v1/admin/scrub` | verify every chunk on every alive worker now, then repair |

### Internal API (spec §6; requires the `X-Internal-Token` shared secret)

| Method | Endpoint | Served by | Purpose |
|---|---|---|---|
| POST | `/internal/workers/register` | controller | a worker announces itself (`worker_id`, `url`) |
| POST | `/internal/workers/heartbeat` | controller | every 3 s; `404` means "register again" |
| PUT | `/internal/chunks/{chunk_id}` | worker | store a chunk; `X-Chunk-Checksum` header required |
| GET | `/internal/chunks/{chunk_id}` | worker | read a chunk; `409` if it fails its checksum |
| DELETE | `/internal/chunks/{chunk_id}` | worker | delete a chunk |
| GET | `/internal/workers/{worker_id}/chunks[?verify=true]` | worker | list stored chunks (and re-hash them) |

## How it works

### Chunking and placement
- **Splitting:** an upload is read 1 MB at a time. Each chunk gets the id `<object_id>-<index>`, and both its sha256 and the whole object's sha256 are recorded.
- **Placing copies:** both copies of a chunk are written in parallel to the 2 alive workers holding the fewest chunks. Ties are broken so that consecutive chunks use different **pairs** of workers. The 6 chunks of a 5.5 MB file use all 6 possible pairs, so no two workers share most of a file.
- **Failed writes:** if a write fails, another worker is tried. If 2 copies cannot be stored, the upload is rolled back and returns 503.
- **Downloads:** chunks are streamed in order. The client never learns where they are stored.

### Worker failure
- **Detection:** workers send a heartbeat every 3 s. A worker silent for **10 s** is marked dead, and its copies stop counting.
- **Serving:** downloads use the remaining copy.
- **Repair:** after a **15 s grace period** (`REPAIR_DELAY`), every chunk left with one copy is copied from its surviving copy to another alive worker, so the replication factor is restored while the worker is still down. The grace period means a quick restart causes no copying at all. It also leaves a visible "replication factor NOT maintained" window for the demo.
- **Return:** a returning worker registers again, and the controller **reconciles** it. The worker re-hashes every chunk it holds and the controller compares the result with its database:
  - intact copies count again
  - corrupt copies are marked
  - chunks of objects deleted while it was away are removed
- **Trimming:** chunks that now have 3 copies are trimmed back to 2.
- **Persistence:** chunk files live on each worker's named volume. Metadata lives in SQLite on the controller's volume.

### Data integrity
- **Source of truth:** the controller's sha256 for each chunk.
- **Checked on every read:** both the worker (against its stored checksum, returning 409 if they differ) and the controller (against its own checksum) check every chunk that is read. A corrupt copy is **never returned**. The download uses the other copy instead.
- **Repair:** a copy found corrupt is marked, deleted and re-created from a good copy within seconds.
- **Scrub:** every 60 s, and on demand with `osc scrub`, every worker re-hashes all its chunks. This finds corruption in copies that downloads never read, including changed bytes, truncated files, deleted files and damaged checksum files.
- **Both copies corrupt:** the corrupt copies are kept and a `data_lost` event is logged. The download aborts instead of returning bad bytes, and later downloads get 503.

## Demonstration (spec §10)

`scripts/demo.sh` runs all of these in order and checks each one. To do them by hand:

| Requirement | How to show it |
|---|---|
| Object storage | `osc upload notes.txt`, `osc download <id> -o out.txt`, then `sha256sum notes.txt out.txt` in the client |
| Chunking and distribution | `osc upload big.bin --chunks`: 6 chunks, the last one 512 KB, spread over all 4 workers |
| Replication | `osc chunks <id>`: 2 workers per chunk, never the same twice; `docker exec worker1 ls /data/chunks` |
| Metadata | `osc upload big.bin --meta owner=ashok`, then `osc meta <id>`, `osc set-meta <id> project=cloud`, `osc meta <id>` (same chunk ids) |
| Worker failure | `osc status`, then `docker stop worker2`, then `osc status` (NOT MAINTAINED), `osc download <id>`, about 15 s later `osc status` (MAINTAINED), then `docker start worker2`, `osc status`, `osc events` |
| Data integrity | `scripts/corrupt_chunk.sh <id> 0 0` (copy read first), then `osc download <id>` (still correct) and `osc events`. Also `scripts/corrupt_chunk.sh <id> 1 1` (the other copy), then `osc scrub` |
| Security and multiple clients (extra) | `docker compose up -d --scale client=2`, log client 1 in as `alice` and client 2 as `bob`; alice uploads, bob's `osc list` is empty and `osc meta <alice's id>` is 404; bob's `osc status` is 403; `curl localhost:8000/api/v1/objects` without a token is 401 |

`scripts/corrupt_chunk.sh <object_id> [chunk] [copy]` overwrites bytes of one chunk file inside a worker container. It leaves the stored checksum unchanged, which is how real silent disk corruption looks.

## Configuration

These are set in `docker-compose.yml`. Chunk size and replication factor are fixed by the spec.

| Variable | Default | Meaning |
|---|---|---|
| `CHUNK_SIZE` | 1048576 | bytes per chunk |
| `REPLICATION_FACTOR` | 2 | copies per chunk |
| `HEARTBEAT_INTERVAL` | 3 | seconds between worker heartbeats |
| `WORKER_TIMEOUT` | 10 | seconds without a heartbeat before a worker is dead |
| `REPAIR_DELAY` | 15 | seconds a dead worker gets to return before its chunks are re-replicated |
| `MAINTENANCE_TICK` | 2 | seconds between maintenance passes |
| `SCRUB_INTERVAL` | 60 | seconds between full integrity scrubs |
| `AUTH_ENABLED` | true | require OAuth2/JWT bearer tokens on `/api/v1` |
| `AUTH_USERS` | demo accounts | `name:password:role,...` (role `admin` or `user`) |
| `JWT_SECRET` | generated | token signing key; if empty, a random key is created and kept on the controller volume |
| `JWT_TTL_MINUTES` | 60 | access-token lifetime |
| `INTERNAL_TOKEN` | demo value | shared secret between the controller and the workers |

## Tests

```bash
python3 -m pytest tests/test_chunking.py tests/test_placement.py tests/test_security.py   # unit tests, no Docker needed
python3 -m pytest tests/test_e2e.py -v                             # against the running stack (needs httpx)
```

The end-to-end tests sign in as `admin`, stop and start worker containers and corrupt chunk files, just as the demo does. They also check authentication: missing, forged and tampered tokens, both OAuth2 grants, ownership between `alice` and `bob`, admin-only endpoints and the internal shared secret. They are skipped automatically if the controller is not reachable on `localhost:8000`.

## Project layout

```
controller/app/   main.py (app, lifespan), auth.py (OAuth2 token endpoint, guards), security.py (JWT, bcrypt),
                  api_public.py (objects API), api_cluster.py (status/events/scrub),
                  api_internal.py (register/heartbeat), maintenance.py (liveness, reconcile, repair, trim, scrub),
                  ops.py (shared read/delete logic), db.py (SQLite), chunking.py, placement.py, workers.py, config.py,
                  static/index.html (web console)
worker/app/       main.py (chunk API), store.py (atomic chunk files + checksums), heartbeat.py
client/osc.py     command-line client
scripts/          demo.sh, corrupt_chunk.sh, make_test_files.sh
tests/            unit tests and end-to-end tests
docs/             SPEC.md (requirements), DESIGN.md (design)
```

## Troubleshooting

- **`osc` says "not logged in":** run `docker compose exec client osc login -u admin`. Each client container keeps its own login (in `/tmp`), so a recreated container needs a new login.
- **The console keeps asking to sign in:** tokens last 60 minutes, and each tab has its own session.
- **`osc` says the controller is unreachable:** run `docker compose ps`. The controller must be healthy before the workers and client start.
- **A worker shows `dead` but its container is running:** it registers again on its next heartbeat. Check `docker compose logs workerN`.
- **Start from a clean slate:** run `docker compose down -v && docker compose up -d --build`.
- **`Permission denied` writing to `/work`:** on Linux the client container runs as `$UID:$GID`, falling back to 1000:1000. Run `export UID GID=$(id -g)`, then `docker compose up -d client`. The scripts in `scripts/` do this themselves.
