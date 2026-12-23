#!/usr/bin/env bash
# The whole cluster on two computers in the same network. Steps and what to try: docs/TWO_MACHINES.md
#
#   scripts/two_machines.sh prepare <address of A> <address of B>   on A: certificates, secrets, bundle for B
#   scripts/two_machines.sh up a|b        start this computer's part
#   scripts/two_machines.sh windows a|b   WSL2 only: print the commands that open the ports in Windows
#   scripts/two_machines.sh reach         can this computer reach every part?
#   scripts/two_machines.sh watch         write and read all the time and show interruptions; Ctrl+C checks everything
#   scripts/two_machines.sh osc ...       the command-line client, signed in as admin; files are in ./demo-data
#   scripts/two_machines.sh down a|b      stop this computer's part ("down a -v" also deletes its data)
#
# A runs controller c1 and workers 1 and 2. B runs controllers c2 and c3 and workers 3 and 4.
set -euo pipefail
cd "$(dirname "$0")/.."
DIR=$PWD/.two

parts() {
  case ${1:-} in
    a) CONTROLLER_PARTS="1"; WORKER_PARTS="1 2" ;;
    b) CONTROLLER_PARTS="2 3"; WORKER_PARTS="3 4" ;;
    *) echo "which computer is this, a or b?" >&2; exit 2 ;;
  esac
}
settings() {
  [ -f "$DIR/settings" ] || { echo "run 'prepare' on A first, and unpack two.tar.gz here on B" >&2; exit 1; }
  set -a; . "$DIR/settings"; set +a
  export CERT_DIR=$DIR/certs CONTROLLER_URL=https://$A:8801,https://$B:8802,https://$B:8803
  export CONTROLLERS=c1=https://$A:8801,c2=https://$B:8802,c3=https://$B:8803
  export REPAIR_DELAY=${REPAIR_DELAY:-30} WORKER_TIMEOUT=${WORKER_TIMEOUT:-10}
}
controller() { local n=$1; shift; PROJECT=two-controller$n PORT=880$n CONTROLLER_ID=c$n docker compose -f deploy/controller.yml "$@"; }
worker() {
  local n=$1 address=$A rack=a; shift
  if [ "$n" -gt 2 ]; then address=$B rack=b; fi
  PROJECT=two-worker$n PORT=900$n WORKER_ID=worker$n ADDRESS=$address RACK=computer-$rack docker compose -f deploy/worker.yml "$@"
}

case ${1:-} in
  prepare)
    [ $# -eq 3 ] || { echo "usage: $0 prepare <address of A> <address of B>" >&2; exit 2; }
    [ ! -e "$DIR/settings" ] || { echo ".two/settings exists. A new one would lock you out of the data stored with it; move .two away first" >&2; exit 1; }
    umask 077; mkdir -p "$DIR"
    scripts/make_certs.sh "$DIR/certs" controller="$2,$3" worker1="$2" worker2="$2" worker3="$3" worker4="$3" > /dev/null
    printf '%s\n' "A=$2" "B=$3" "INTERNAL_TOKEN=$(openssl rand -hex 32)" "JWT_SECRET=$(openssl rand -hex 32)" \
      "MASTER_KEY=$(openssl rand -base64 32)" "ADMIN_PASSWORD=$(openssl rand -hex 8)" 'AUTH_USERS=admin:$ADMIN_PASSWORD:admin' > "$DIR/settings"
    tar -czf two.tar.gz --exclude ca.key .two
    echo "Copy two.tar.gz to the project folder on B and run there: tar -xzf two.tar.gz"
    echo "It contains the keys of the cluster: use a USB stick or scp, and delete it afterwards." ;;
  up)
    parts "${2:-}"; settings
    for n in $CONTROLLER_PARTS; do controller "$n" up -d --build --wait; done
    for n in $WORKER_PARTS; do worker "$n" up -d --build --wait; done ;;
  down)
    parts "${2:-}"; settings
    for n in $WORKER_PARTS; do worker "$n" down "${@:3}"; done
    for n in $CONTROLLER_PARTS; do controller "$n" down "${@:3}"; done ;;
  windows)
    parts "${2:-}"
    ip=$(ip -4 route get 1.1.1.1 | sed -n 's/.* src \([0-9.]*\).*/\1/p')
    ports=(); for n in $CONTROLLER_PARTS; do ports+=("880$n"); done; for n in $WORKER_PARTS; do ports+=("900$n"); done
    list=$(IFS=,; echo "${ports[*]}")
    echo "# PowerShell as administrator. Again after a restart, because the address of WSL ($ip) changes."
    for p in "${ports[@]}"; do echo "netsh interface portproxy add v4tov4 listenaddress=0.0.0.0 listenport=$p connectaddress=$ip connectport=$p"; done
    echo "New-NetFirewallRule -DisplayName object-store-test -Direction Inbound -Action Allow -Protocol TCP -LocalPort $list -RemoteAddress LocalSubnet"
    echo "# Undo:"
    for p in "${ports[@]}"; do echo "netsh interface portproxy delete v4tov4 listenaddress=0.0.0.0 listenport=$p"; done
    echo "Remove-NetFirewallRule -DisplayName object-store-test" ;;
  reach)
    settings
    for u in "$A:8801" "$A:9001" "$A:9002" "$B:8802" "$B:8803" "$B:9003" "$B:9004"; do
      if curl -s -m 3 --cacert "$CERT_DIR/ca.crt" -o /dev/null "https://$u/health"; then echo "ok           $u"; else echo "NOT REACHED  $u"; fi
    done ;;
  watch)
    settings
    exec python3 scripts/watch.py --ca "$CERT_DIR/ca.crt" ;;
  osc)
    settings; shift
    [ -n "$(docker images -q object-store-client)" ] || docker build -q -t object-store-client client > /dev/null
    mkdir -p demo-data
    exec docker run --rm -u "$(id -u):$(id -g)" -v "$PWD/demo-data:/work" -v "$CERT_DIR/ca.crt:/ca.crt:ro" -e OSC_CA=/ca.crt -e CONTROLLER_URL \
      -e OSC_USERNAME=admin -e OSC_PASSWORD="$ADMIN_PASSWORD" object-store-client osc "$@" ;;
  *) sed -n '2,13p' "$0" | cut -c3-; exit 2 ;;
esac
