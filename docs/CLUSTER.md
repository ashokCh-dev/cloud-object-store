# Running on several machines

`docker-compose.yml` runs everything on one computer. The files in `deploy/` run one part per machine: one controller machine and any number of worker machines, connected over TLS.

> **What has been tested.** This setup has only been run as a simulation on a single computer (`scripts/cluster_sim.sh`): five separate Compose projects on separate Docker networks, talking through the computer's own IP address over TLS. It has not yet been run on physically separate machines. The simulation cannot show the effect of real network speed and delays, clocks that disagree, or several computers losing power together.

## What you need

- 3 or more machines with Docker and Compose v2, in one network. The controller can share a machine with a worker.
- At least as many workers as copies. For erasure coding `k+m`, at least `k+m` workers, and one more if lost blocks should be rebuilt while a worker is still down: `4+2` needs 7.
- Open ports: 8800 on the controller, for clients and workers; 9000 on each worker, for the controller only.
- The repository on every machine.

## 1. Certificates and secrets

On one computer, make a private certificate authority and one certificate per machine, with the addresses the other machines use:

```bash
scripts/make_certs.sh certs controller=192.168.1.10 worker1=192.168.1.11 worker2=192.168.1.12 worker3=192.168.1.13
openssl rand -hex 32        # INTERNAL_TOKEN, the same on every machine
```

Copy `ca.crt` and the machine's own `.crt` and `.key` to `deploy/certs/` on that machine. Keep `ca.key` off the cluster: whoever has it can impersonate any machine. To add a machine later, run the script again with the same folder; it reuses the authority.

## 2. The controller

```bash
cp deploy/controller.env.example deploy/controller.env      # set INTERNAL_TOKEN and AUTH_USERS
docker compose -f deploy/controller.yml --env-file deploy/controller.env up -d --build
```

| Setting | Default here | Meaning |
|---|---|---|
| `REPLICATION_FACTOR` | 2 | Copies of each chunk. 3 survives two losses at once |
| `ERASURE_CODE` | off | For example `4+2`. Lets cold or chosen objects be erasure coded |
| `REPAIR_DELAY` | 300 s | How long a dead worker may be away before its chunks are copied elsewhere. Long enough for a reboot |
| `WORKER_TIMEOUT` | 15 s | No heartbeat for this long means dead |
| `SCRUB_INTERVAL` | 86400 s | How often every block on every disk is read and checked |
| `COLD_AFTER_HOURS` | 168 | Unread for this long means cold |

## 3. Each worker

```bash
cp deploy/worker.env.example deploy/worker.env              # WORKER_ID, ADDRESS, CONTROLLER_URL, INTERNAL_TOKEN, RACK
docker compose -f deploy/worker.yml --env-file deploy/worker.env up -d --build
```

- `WORKER_ID` must be unique, and the certificate files carry the same name.
- `ADDRESS` is this machine as the controller reaches it. It must be in the certificate.
- `RACK` names what fails together: a room, a switch, a power strip. Copies of a chunk go to different racks when there are enough of them.
- `DATA_DIR` puts the chunks on a particular disk, and `CAPACITY_BYTES` limits how much is used. Workers with more free space receive more chunks.

## 4. Check it

```bash
pip install -r client/requirements.txt
export OSC_CA=certs/ca.crt CONTROLLER_URL=https://192.168.1.10:8800
python client/osc.py login -u admin
python client/osc.py status
```

The console is at `https://192.168.1.10:8800/`. The browser warns about the certificate until `ca.crt` is imported.

Then pull a network cable or switch off a worker, and watch `osc status` and `osc events`.

## Backups: the controller is the one part that must not be lost

The controller's database says which chunks make up which object, and its key file decrypts them. The chunks on the workers are useless without both. Back them up often, to another machine:

```bash
export COMPOSE="docker compose -f deploy/controller.yml --env-file deploy/controller.env"
scripts/backup.sh save /mnt/other-machine/objstore-$(date +%F)
scripts/backup.sh restore /mnt/other-machine/objstore-2026-12-22
```

- A backup contains the encryption key, so store it as carefully as the data.
- Objects uploaded after the backup was made are missing after a restore. Their chunks are not deleted at once: workers move chunks the database does not know to a quarantine folder and keep them for 7 days.
- If the controller comes back with an empty disk, the workers notice that it is a different cluster and refuse to join it. Nothing is deleted. Restore the backup and they return by themselves.

While the only controller is down, nothing can be read or written. The next section removes this single point of failure.

## Three controllers

Run `deploy/controller.yml` on three machines. In each `controller.env`, set the same `INTERNAL_TOKEN`, `AUTH_USERS`, `MASTER_KEY` (`openssl rand -base64 32`) and `JWT_SECRET` (`openssl rand -hex 32`), and:

```bash
CONTROLLERS=c1=https://192.168.1.10:8800,c2=https://192.168.1.14:8800,c3=https://192.168.1.15:8800
CONTROLLER_ID=c1        # c2 and c3 on the others
```

One certificate with all three addresses is enough: `controller=192.168.1.10,192.168.1.14,192.168.1.15`. Give workers and clients all addresses: `CONTROLLER_URL=https://192.168.1.10:8800,https://192.168.1.14:8800,https://192.168.1.15:8800`.

- Two of the three must be alive. Put them on machines that do not fail together.
- S3 tools know only one address. Put a load balancer or a DNS name in front; any controller passes requests on to the leader.
- **From one controller to three:** stop it, copy its `/data/meta.db` to the volumes of all three, and use its `master.key` as `MASTER_KEY`. Starting with the copy on only one of them does not work. Restoring a backup is the same.
- Backups are still needed: a mistake is copied to all three as reliably as everything else.

[REPLICATED_CONTROLLER.md](REPLICATED_CONTROLLER.md) explains how it works. [TWO_MACHINES.md](TWO_MACHINES.md) is a small test with three controllers on two computers.

## Adding, removing and replacing workers

- **Add:** start it. New chunks go to it because it has the most free space. Existing chunks are not moved.
- **Take one out for good:** stop it, wait until `osc status` shows full replication, then `osc forget-worker worker3`.
- **Replace a broken disk:** start the worker with an empty disk and the same `WORKER_ID`. The controller sees that the chunks are gone and restores them from the other copies.

## Monitoring

`docker compose --profile monitoring up -d` starts Prometheus and Grafana for the single-computer setup. For a cluster, point your own Prometheus at `https://<controller>:8800/metrics`, and at `/metrics/targets` for automatic discovery of the workers. `monitoring/prometheus.yml` shows how, and `monitoring/alerts.yml` has the alert rules. Set `METRICS_TOKEN` to require a token.

## Security

- All traffic is encrypted, and the controller and workers check each other's certificates against your own authority.
- Workers accept only requests that carry `INTERNAL_TOKEN`. Still, allow port 9000 only from the controller in the firewall.
- Chunks are encrypted on the workers' disks (AES-256-GCM, one key per object). Someone who takes a worker's disk cannot read it.
- Change the passwords in `AUTH_USERS`. The demo accounts exist only in the single-computer setup.
