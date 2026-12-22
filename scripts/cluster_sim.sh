#!/usr/bin/env bash
# Simulate a cluster of 5 machines on one computer, using the real files from deploy/.
#
# Every "machine" is its own Compose project with its own Docker network. They cannot see each
# other's containers: all traffic goes through this computer's IP address and published ports, over
# TLS, as it would between real machines. What this cannot show: real network speed and latency,
# clocks that disagree, and several computers losing power.
#
#   scripts/cluster_sim.sh          run the test (about 1.5 minutes) and clean up
#   scripts/cluster_sim.sh --keep   leave the cluster running afterwards
#   scripts/cluster_sim.sh --down   remove a cluster left running
set -euo pipefail
cd "$(dirname "$0")/.."
DIR=$PWD/.sim
IP=${HOST_IP:-$(ip -4 route get 1.1.1.1 | sed -n 's/.* src \([0-9.]*\).*/\1/p')}
CPORT=18800
WORKERS="1 2 3 4"
export AUTH_USERS=admin:sim-admin-pw:admin INTERNAL_TOKEN=sim-only-token CERT_DIR=$DIR/certs
export REPAIR_DELAY=3 WORKER_TIMEOUT=8 SCRUB_INTERVAL=60 CONTROLLER_URL=https://$IP:$CPORT ADDRESS=$IP

controller() { PROJECT=sim-controller PORT=$CPORT docker compose -f deploy/controller.yml "$@"; }
worker() { local n=$1; shift; PROJECT=sim-machine$n PORT=$((19000 + n)) WORKER_ID=worker$n RACK=machine$n docker compose -f deploy/worker.yml "$@"; }
backup() { COMPOSE="docker compose -f deploy/controller.yml" PROJECT=sim-controller PORT=$CPORT scripts/backup.sh "$@"; }
down() {
  controller down -v 2>/dev/null || true
  for n in $WORKERS; do worker "$n" down -v 2>/dev/null & done
  wait
}
say() { printf '\n\033[1m%s\033[0m\n' "$*"; }
ok() { printf '  \033[32mok\033[0m  %s\n' "$*"; }
die() { printf '  \033[31mFAILED\033[0m  %s\n' "$*"; controller logs --tail 20 || true; exit 1; }
api() { curl -sS --fail-with-body --cacert "$DIR/certs/ca.crt" -H "Authorization: Bearer $TOKEN" "$@"; }
status() { api "$CONTROLLER_URL/api/v1/cluster/status" | python3 -c "import json,sys; s=json.load(sys.stdin); print($1)"; }
until_true() { # expression, seconds, description
  local end=$((SECONDS + $2))
  until [ "$(status "$1" 2>/dev/null)" = True ]; do
    [ $SECONDS -lt $end ] || die "$3"
    sleep 0.5
  done
  ok "$3"
}
login() {
  local answer
  answer=$(curl -sS --cacert "$DIR/certs/ca.crt" -d 'grant_type=password&username=admin&password=sim-admin-pw' "$CONTROLLER_URL/api/v1/auth/token") || return 1
  TOKEN=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["access_token"])' "$answer")
}
same() { { api -o "$DIR/copy" "$CONTROLLER_URL/api/v1/objects/$ID" && cmp -s "$DIR/copy" "$DIR/file"; } || die "$1"; ok "$1"; }
HEALTHY="s['workers_alive']==4 and s['replication_factor_maintained'] and s['chunks']['over_replicated']==0 and s['chunks']['total']>0"

if [ "${1:-}" = --down ]; then down; echo removed; exit; fi
down
[ "${1:-}" = --keep ] || trap down EXIT

say "1. Five machines at $IP, each with its own network"
mkdir -p "$DIR"
scripts/make_certs.sh "$DIR/certs" controller="$IP" worker1="$IP" worker2="$IP" worker3="$IP" worker4="$IP" > /dev/null
controller up -d --build --wait > "$DIR/up.log" 2>&1 || { cat "$DIR/up.log"; exit 1; }
for n in $WORKERS; do worker "$n" up -d --build >> "$DIR/up.log" 2>&1 || { cat "$DIR/up.log"; exit 1; }; done
login
until_true "s['workers_alive']==4" 40 "4 workers registered over TLS"

say "2. TLS"
if curl -sS "$CONTROLLER_URL/health" > /dev/null 2>&1; then die "a client that does not know the CA trusted the controller"; fi
ok "clients that do not know the CA refuse to connect"
if curl -s --max-time 3 "http://$IP:$CPORT/health" > /dev/null; then die "plain HTTP was answered"; fi
ok "plain HTTP is not answered"
[ "$(curl -s -o /dev/null -w '%{http_code}' --cacert "$DIR/certs/ca.crt" "https://$IP:19001/internal/workers/worker1/chunks")" = 401 ] ||
  die "a worker answered without the token"
ok "workers refuse requests without the internal token"

say "3. Store a 20 MB object"
head -c 20971520 /dev/urandom > "$DIR/file"
ID=$(api -F "file=@$DIR/file" "$CONTROLLER_URL/api/v1/objects" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
same "the download is identical"

say "4. One machine loses its network (its worker keeps running)"
docker network disconnect sim-machine2_default sim-machine2-worker-1
until_true "s['workers_alive']==3" 20 "the machine is considered dead"
same "the object is still readable"
until_true "s['replication_factor_maintained']" 30 "its chunks were copied to other machines"
docker network connect sim-machine2_default sim-machine2-worker-1
until_true "$HEALTHY" 40 "the machine came back, was checked, and the extra copies were removed"

say "5. One machine is switched off without warning"
docker kill sim-machine3-worker-1 > /dev/null
until_true "s['workers_alive']==3" 20 "the machine is considered dead"
until_true "s['replication_factor_maintained']" 40 "its chunks were copied to other machines"
worker 3 up -d 2>/dev/null
until_true "$HEALTHY" 40 "the machine returned"

say "6. The controller machine loses its disk"
backup save "$DIR/backup" > /dev/null
controller down -v 2>/dev/null
controller up -d --wait 2>/dev/null
login
sleep 8
[ "$(status "s['workers_alive']")" = 0 ] || die "a new, empty controller took over the workers"
ok "the workers refuse to join a new, empty controller, so no chunk is deleted"
backup restore "$DIR/backup" > /dev/null 2>&1
for _ in $(seq 40); do login 2>/dev/null && break; sleep 0.5; done
until_true "$HEALTHY" 40 "after restoring the backup, all workers returned"
same "the object is intact"

say "Every check passed."
if [ "${1:-}" = --keep ]; then
  echo "Still running at $CONTROLLER_URL (admin / sim-admin-pw, CA $DIR/certs/ca.crt). Remove with: $0 --down"
fi
