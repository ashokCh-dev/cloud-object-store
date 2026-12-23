# Object Store

[![tests](https://github.com/ashokCh-dev/cloud-object-store/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/ashokCh-dev/cloud-object-store/actions/workflows/tests.yml)

A distributed object store, like a small S3. Files are split into 1 MB chunks, encrypted, and spread over several workers with enough redundancy to survive failures. The system notices dead workers and damaged data by itself and repairs both while it keeps serving.

- **Two kinds of redundancy:** full copies, or 3+2 erasure coding that survives two lost workers with less disk. Objects move between them by themselves, depending on how often they are read
- **S3-compatible API:** works with `boto3`, presigned URLs and multipart uploads. There is also a simpler native API
- **Self-repair:** heartbeats, scrubbing, re-replication, and strict rules about when a copy may be deleted
- **No single point of failure:** optionally three controllers that agree through Raft. If the leading one dies, another takes over in about 5 seconds and no confirmed upload is lost
- **Encryption** at rest for every object, and TLS between machines
- **Resumable** uploads and downloads, and range requests
- **Several users** with their own objects, OAuth2 tokens, and S3 keys
- **Web console**, command-line client, Prometheus metrics and a Grafana dashboard

Written in Python (FastAPI, SQLite), with Docker Compose.

## Quick start

You need Docker with Compose v2.

```bash
docker compose up -d --build --wait     # 1 controller, 6 workers in 3 racks, 1 client
scripts/demo.sh                         # shows and checks every feature, about 2 minutes
scripts/demo.sh --pause                 # the same, waiting for Enter between sections
```

Open the **web console** at <http://localhost:8800/>. The API documentation is at <http://localhost:8800/docs>. Set `PORT` to use another port.

| Demo account | Password | Can see |
|---|---|---|
| `admin` | `admin123` | every object, and the state of the cluster |
| `alice` | `alice123` | only objects uploaded as `alice` |
| `bob` | `bob123` | only objects uploaded as `bob` |

`docker compose down` stops everything and keeps the data; `docker compose down -v` also **deletes the data**.

## Command line

The client container works in `./demo-data`, so put files there.

```bash
export UID GID=$(id -g)                         # downloaded files belong to you, not to root
alias osc='docker compose exec client osc'

osc login -u admin
osc upload big.bin --meta project=cloud         # over 16 MB: sent in parts, and continued if interrupted
osc list
osc download <id> -o copy.bin                   # checks the sha256
osc chunks <id>                                 # where every chunk is
osc set-class <id> erasure                      # auto, replicated or erasure
osc set-meta <id> project=v2 --remove draft
osc status                                      # workers and redundancy
osc events                                      # what was detected and repaired
osc scrub                                       # check every stored byte now
```

`osc --help` lists the rest.

## See it repair itself

```bash
docker compose stop worker2          # dead after 10 s, its chunks are restored elsewhere 15 s later
docker compose start worker2         # checked, then extra copies are removed

scripts/corrupt_chunk.sh <id>        # damages one stored copy
osc download <id> -o copy.bin        # still correct; the damaged copy is replaced
```

Watch it in the console, or with `osc events`.

## Three controllers

With one controller, nothing works while it is down. This starts three on ports 8810, 8811 and 8812; clients may use any of them:

```bash
docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d --build --wait
.venv/bin/python scripts/failover_test.py       # breaks the leader in five ways while clients write, then checks everything
docker kill object-store-ha-controller-1        # or do it yourself, and watch http://localhost:8811/
```

The controllers agree on every change with Raft, and workers refuse orders from a leader that has been replaced. [How it works and how it is tested](docs/REPLICATED_CONTROLLER.md).

## S3 tools

Make an access key with `osc s3-key`, then:

```python
import boto3
from botocore.config import Config

s3 = boto3.client("s3", endpoint_url="http://localhost:8800", region_name="us-east-1",
                  aws_access_key_id="...", aws_secret_access_key="...",
                  config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))
s3.create_bucket(Bucket="photos")
s3.upload_file("cat.jpg", "photos", "2026/cat.jpg", ExtraArgs={"StorageClass": "STANDARD_IA"})
print(s3.generate_presigned_url("get_object", Params={"Bucket": "photos", "Key": "2026/cat.jpg"}))
```

`STANDARD` is replicated, `STANDARD_IA` is erasure coded, and without a class the cluster decides.

## Native API

Get a token, then send it with every request:

```bash
TOKEN=$(curl -s -d 'grant_type=password&username=admin&password=admin123' localhost:8800/api/v1/auth/token |
        python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
curl -H "Authorization: Bearer $TOKEN" -F file=@photo.png -F 'metadata={"trip":"goa"}' localhost:8800/api/v1/objects
```

| Request | Does |
|---|---|
| `POST /api/v1/objects` | Upload (form fields `file`, `metadata`, `storage_class`) |
| `GET /api/v1/objects` | List, with `limit` and `offset` |
| `GET /api/v1/objects/{id}` | Download, also with `Range` |
| `GET`, `PATCH /api/v1/objects/{id}/metadata` | Read or change metadata; `null` removes a key |
| `PUT /api/v1/objects/{id}/storage-class` | `auto`, `replicated` or `erasure` |
| `DELETE /api/v1/objects/{id}` | Delete |
| `POST /api/v1/uploads`, `PUT .../{id}/parts/{n}`, `POST .../{id}/complete` | Resumable upload |
| `GET /api/v1/cluster/status`, `/cluster/events` | State and history (administrators) |
| `POST /api/v1/admin/scrub` | Check everything now (administrators) |

Errors are JSON: `{"error": "object_not_found", "message": "..."}`.

## Monitoring

```bash
docker compose --profile monitoring up -d
```

Grafana is at <http://localhost:3300/> and Prometheus at <http://localhost:9390/>, reachable only from this computer. Alert rules are in `monitoring/alerts.yml`.

## Settings

Set these in the environment or in a `.env` file.

| Setting | Default | Meaning |
|---|---|---|
| `REPLICATION_FACTOR` | 2 | Copies of each chunk |
| `ERASURE_CODE` | `3+2` | Data and parity chunks per stripe; empty turns it off |
| `COLD_AFTER_HOURS`, `HOT_READS` | 168, 3 | When `auto` objects change class |
| `REPAIR_DELAY` | 15 | Seconds a dead worker may take to return |
| `SCRUB_INTERVAL` | 60 | Seconds between checks of all data |
| `MAX_TRANSFERS` | 64 | Uploads and downloads at the same time |
| `AUTH_USERS` | demo accounts | `name:password:role,...` |
| `MASTER_KEY`, `JWT_SECRET` | generated | Kept on the controller's volume if not set |
| `CONTROLLERS`, `CONTROLLER_ID` | empty | All controllers, `c1=http://host:8000,c2=...`, and which one this is |
| `INTERNAL_TOKEN` | demo value | Shared by the controller and the workers |

**For anything but a demo,** set your own `AUTH_USERS` and `INTERNAL_TOKEN`, and back up the controller with `scripts/backup.sh`. Without its key, the stored data cannot be read.

## Several machines

`deploy/` has one Compose file for the controller machine and one for each worker machine, with TLS. See [docs/CLUSTER.md](docs/CLUSTER.md). `scripts/cluster_sim.sh` tries this out on one computer. It has not yet been run on real separate machines. [docs/TWO_MACHINES.md](docs/TWO_MACHINES.md) has the steps for trying it on two.

## Tests

```bash
python3 -m venv .venv && .venv/bin/pip install -r controller/requirements.txt -r tests/requirements.txt
.venv/bin/python -m pytest -m "not e2e"      # seconds, no Docker
.venv/bin/python -m pytest                   # everything; needs the running stack, about 2 minutes
scripts/cluster_sim.sh                       # separate machines, simulated
.venv/bin/python scripts/failover_test.py    # three controllers, see above
```

## Documents

- [docs/DESIGN.md](docs/DESIGN.md): how it works, why, and its limits
- [docs/BENCHMARKS.md](docs/BENCHMARKS.md): speed, cost of failures, and a study of the automatic storage class
- [docs/CLUSTER.md](docs/CLUSTER.md): running it on several machines
- [docs/TWO_MACHINES.md](docs/TWO_MACHINES.md): a test on two computers, step by step
- [docs/REPLICATED_CONTROLLER.md](docs/REPLICATED_CONTROLLER.md): three controllers instead of one: options, design, tests, limits

The first version of this project was made for a Cloud Computing course. It is on the `submission` branch.
