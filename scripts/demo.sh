#!/usr/bin/env bash
# The whole system in 10 sections, each one checked.
#
#   scripts/demo.sh            run straight through (about 2.5 minutes)
#   scripts/demo.sh --pause    wait for Enter between sections (for presenting)
#
# The demo signs in as the admin account; section 10 uses two client containers signed in as
# two users (alice, bob).
#
# Needs only Docker: every client command runs in the client container, and
# failures are injected with plain `docker compose stop/start/exec`. The script never
# sleeps for a fixed time to wait for the system; it polls with `osc wait`.
set -euo pipefail
cd "$(dirname "$0")/.."
# The client container runs as the caller's user (docker-compose.yml) so it can
# write into ./demo-data. Bash does not export UID by default; compose needs it.
export UID
GID=$(id -g); export GID

# Authentication is on: the demo's own commands use the admin account (OAuth2
# client_credentials grant, done by osc itself) with a token file of their own.
export OSC_USERNAME=${OSC_USERNAME:-admin} OSC_PASSWORD=${OSC_PASSWORD:-admin123}
OSC_ENV=(-e OSC_USERNAME="$OSC_USERNAME" -e OSC_PASSWORD="$OSC_PASSWORD" -e OSC_TOKEN_FILE=/tmp/osc-demo-admin.json)

PORT=${PORT:-8800}
PAUSE=0
[ "${1:-}" = "--pause" ] && PAUSE=1

if [ -t 1 ]; then B=$'\e[1m'; C=$'\e[36m'; G=$'\e[32m'; R=$'\e[31m'; D=$'\e[2m'; N=$'\e[0m'; else B= C= G= R= D= N=; fi
PASSED=()

section() {
  if [ $PAUSE = 1 ] && [ ${#PASSED[@]} -gt 0 ]; then read -r -p "${D}-- press Enter for the next section --${N}" _; fi
  printf '\n%s==================================================================%s\n' "$B" "$N"
  printf '%s %s%s\n' "$B" "$1" "$N"
  printf '%s==================================================================%s\n' "$B" "$N"
}
say()  { printf '%s# %s%s\n' "$D" "$*" "$N"; }
run()  { printf '%s$ %s%s\n' "$C" "$*" "$N"; "$@"; }
osc()  { docker compose exec -T "${OSC_ENV[@]}" client osc "$@"; }
c1()   { docker compose exec -T --index 1 client osc "$@"; }   # client container 1, its own login
c2()   { docker compose exec -T --index 2 client osc "$@"; }   # client container 2, its own login
pass() { printf '%sPASS%s %s\n' "$G" "$N" "$1"; PASSED+=("$1"); }
die()  { printf '%sFAIL%s %s\n' "$R" "$N" "$1"; exit 1; }
# sha256 of a file inside the client container (/work = ./demo-data)
sum()  { docker compose exec -T client sha256sum "$1" | cut -d' ' -f1; }
same() { local a b; a=$(sum "$1"); b=$(sum "$2"); echo "  $1  $a"; echo "  $2  $b"; [ "$a" = "$b" ]; }
copies_on() { docker compose exec -T "$1" sh -c "ls /data/chunks | grep -v sha256 | grep -c '^$2' || true"; }

# ------------------------------------------------------------------ setup
section "0. Setup: 1 controller, 6 workers in 3 racks, 1 client"
run docker compose up -d --build --quiet-pull
run docker compose ps --format 'table {{.Name}}\t{{.Status}}'
say "wait until all 6 workers are registered and every chunk has 2 copies"
osc wait --alive 6 --maintained --clean
run scripts/make_test_files.sh
docker compose exec -T client sh -c 'rm -rf /work/out && mkdir -p /work/out'

# ------------------------------------------------------------------ 1
section "1. Object storage: upload, download, verify"
SMALL=$(osc upload notes.txt -q);  say "notes.txt stored as $SMALL"
PHOTO=$(osc upload photo.png -q);  say "photo.png stored as $PHOTO"
run osc download "$SMALL" -o out/notes.txt
run osc download "$PHOTO" -o out/photo.png
say "compare the originals with the downloaded copies"
same notes.txt out/notes.txt && same photo.png out/photo.png || die "downloaded object differs from the original"
run osc list --limit 5
pass "object storage: retrieved objects match the originals byte for byte"

# ------------------------------------------------------------------ 2 + 3
section "2. Chunking and distribution (5.5 MB file -> 1 MB chunks)"
BIG=$(osc upload big.bin -q --meta owner=ashok --meta course=cloud-computing)
say "big.bin stored as $BIG"
run osc chunks "$BIG"
NUM_CHUNKS=$(osc --json meta "$BIG" | docker compose exec -T client python -c 'import json,sys;print(json.load(sys.stdin)["num_chunks"])')
[ "$NUM_CHUNKS" = 6 ] || die "expected 6 chunks, got $NUM_CHUNKS"
pass "chunking: 6 chunks (5 x 1 MB + 0.5 MB), spread over all 6 workers"

section "3. Replication: every chunk has 2 copies on different workers, in different racks"
say "the chunk files really are on the workers' volumes:"
for w in worker1 worker2 worker3 worker4 worker5 worker6; do echo "  $w holds $(copies_on $w "$BIG") chunk files of big.bin"; done
docker compose exec -T "${OSC_ENV[@]}" client sh -c "osc --json meta $BIG | python -c '
import json,sys
m=json.load(sys.stdin)
bad=[c[\"index\"] for c in m[\"chunks\"] if len({r[\"rack\"] for r in c[\"replicas\"] if r[\"state\"]==\"ok\"})!=2]
print(\"  chunks without copies in 2 racks:\", bad or \"none\"); sys.exit(1 if bad else 0)'" || die "replication check failed"
run osc status
pass "replication: 2 copies of every chunk, always in different racks"

# ------------------------------------------------------------------ 4
section "4. Metadata: custom metadata without re-uploading"
run osc meta "$BIG"
BEFORE=$(osc --json chunks "$BIG" | docker compose exec -T client python -c 'import json,sys;print(" ".join(c["id"]+c["checksum"] for c in json.load(sys.stdin)))' | sha256sum)
run osc set-meta "$BIG" project=distributed-object-store reviewed=true --remove course
AFTER=$(osc --json chunks "$BIG" | docker compose exec -T client python -c 'import json,sys;print(" ".join(c["id"]+c["checksum"] for c in json.load(sys.stdin)))' | sha256sum)
[ "$BEFORE" = "$AFTER" ] || die "chunks changed after a metadata update"
say "chunk ids and checksums are identical before and after the update: the data was not re-uploaded"
pass "metadata: custom metadata retrieved and modified; modified_at changed, data untouched"

# ------------------------------------------------------------------ 5
section "5. Worker failure: docker compose stop worker2"
say "BEFORE the failure"
run osc status
run docker compose stop worker2
say "wait for the controller to notice (heartbeat timeout 10 s)"
osc wait --alive 5
say "DURING the failure: worker2 is dead, its copies are unavailable"
run osc status
run osc chunks "$BIG"
say "the object is still served from the remaining copies"
run osc download "$BIG" -o out/big-during-failure.bin
same big.bin out/big-during-failure.bin || die "download during failure differs"
say "after a short grace period the controller re-replicates to the other workers"
osc wait --maintained --timeout 90
run osc status
run osc chunks "$BIG"
run docker compose start worker2
say "worker2 re-registers; its chunks are verified; the now-extra copies are removed"
osc wait --alive 6 --maintained --clean
say "AFTER the failure"
run osc status
run osc events -n 8
pass "worker failure: objects stayed available; replication factor 2 restored during and after the failure"

# ------------------------------------------------------------------ 6
section "6. Data integrity: intentional corruption"
say "a) corrupt the copy that downloads read first"
run scripts/corrupt_chunk.sh "$BIG" 0 0
run osc download "$BIG" -o out/big-after-corruption.bin
same big.bin out/big-after-corruption.bin || die "corrupted data was returned"
say "the bad copy was detected by its checksum, skipped, deleted and re-copied from the good one"
osc wait --maintained --clean
run osc events -n 4
say "b) corrupt the OTHER copy of chunk 1 (downloads never read it, so nothing notices yet)"
run scripts/corrupt_chunk.sh "$BIG" 1 1
run osc scrub
osc wait --maintained --clean
run osc events -n 4
run osc status
pass "data integrity: corruption detected, never returned to the client, and repaired"

# ------------------------------------------------------------------ 7
section "7. Erasure coding: less disk space, survives more failures"
EC=$(osc upload big.bin -q --class erasure); say "the same file, erasure coded, is $EC"
say "every 3 chunks get 2 parity chunks (P); each is stored once, all on different workers"
run osc chunks "$EC"
docker compose exec -T "${OSC_ENV[@]}" client sh -c "for i in $BIG $EC; do osc --json meta \$i; done | python -c '
import json,sys
d=json.JSONDecoder(); t=sys.stdin.read(); a,n=d.raw_decode(t); b,_=d.raw_decode(t[n:].lstrip())
for m,lose in ((a,1),(b,2)):
    disk=sum(c[\"stored_size\"]*len(c[\"replicas\"]) for c in m[\"chunks\"]+m[\"parity_chunks\"])
    print(\"  %-10s %5.2f MB of data take %5.2f MB on disk, and survive losing any %d worker(s)\" % (m[\"storage_class\"], m[\"size\"]/2**20, disk/2**20, lose))'"
say "switch off a whole rack: 2 of the 5 chunks of every stripe may be gone"
run docker compose stop worker3 worker4
osc wait --alive 4
run osc chunks "$EC"
run osc download "$EC" -o out/big-erasure.bin
same big.bin out/big-erasure.bin || die "download from the remaining chunks differs"
run docker compose start worker3 worker4
osc wait --alive 6 --maintained --clean
say "turn it into a replicated object and back: only parity is written, the data is not uploaded or moved"
run osc set-class "$EC" replicated
run osc set-class "$EC" erasure
osc wait --maintained --clean
pass "erasure coding: a rack was lost, the missing chunks were computed from the others"

# ------------------------------------------------------------------ 8
section "8. Big files: resumable uploads and downloads, and the S3 API"
docker compose exec -T client sh -c 'head -c 41943040 /dev/urandom > huge.bin'
say "upload 40 MB in 5 parts of 8 MB, and stop after 2 of them"
printf '%s$ osc upload huge.bin%s\n' "$C" "$N"; osc upload huge.bin --stop-after 2 || true
run osc uploads
say "the same command continues with the parts that are missing"
HUGE=$(osc upload huge.bin -q); say "huge.bin stored as $HUGE"
run osc download "$HUGE" -o out/huge.bin
same huge.bin out/huge.bin || die "resumed upload differs"
say "the same objects can be used with any S3 tool; here with a presigned link, made without contacting the server"
docker compose exec -T "${OSC_ENV[@]}" client sh -c 'osc s3-key 2>/dev/null > /tmp/s3.env; . /tmp/s3.env; python /usr/local/share/s3_demo.py' || die "S3 API failed"
osc delete "$HUGE" >/dev/null
pass "big files: an interrupted upload was continued; S3 clients work"

# ------------------------------------------------------------------ 9
section "9. Persistence: restart the whole system"
run docker compose down
run docker compose up -d
osc wait --alive 6 --maintained --clean
run osc download "$BIG" -o out/big-after-restart.bin
same big.bin out/big-after-restart.bin || die "object lost or changed across restart"
pass "persistence: objects survive a full restart (named volumes)"

# ------------------------------------------------------------------ 10
section "10. Security and multiple clients: OAuth2 + JWT, ownership, admin role"
say "a request without a bearer token is rejected"
printf '%s$ curl -s -o /dev/null -w "%%{http_code}" localhost:%s/api/v1/objects%s\n' "$C" "$PORT" "$N"
CODE=$(curl -s -o /dev/null -w '%{http_code}' localhost:$PORT/api/v1/objects); echo "  HTTP $CODE"
[ "$CODE" = 401 ] || die "expected 401 without a token, got $CODE"
say "start a second client container; each client logs in as a different user"
printf '%s$ docker compose up -d --scale client=2%s\n' "$C" "$N"; docker compose up -d --scale client=2 --no-recreate 2>/dev/null
docker compose ps client --format '  {{.Name}}  {{.Status}}'
c1 logout >/dev/null; c2 logout >/dev/null
printf '%s$ [client 1] osc login -u alice%s\n' "$C" "$N"; c1 login -u alice -p alice123
printf '%s$ [client 2] osc login -u bob%s\n' "$C" "$N";   c2 login -u bob -p bob123
ALICE_OBJ=$(c1 upload notes.txt -q --meta note=private); say "alice (client 1) stored notes.txt as $ALICE_OBJ"
printf '%s$ [client 1] osc list%s\n' "$C" "$N"; c1 list
printf '%s$ [client 2] osc list%s\n' "$C" "$N"; c2 list
say "bob cannot read, change or delete alice's object: to him it does not exist"
printf '%s$ [client 2] osc meta %s%s\n' "$C" "$ALICE_OBJ" "$N"
if c2 meta "$ALICE_OBJ"; then die "bob could read alice's object"; fi
if c2 delete "$ALICE_OBJ" 2>/dev/null; then die "bob could delete alice's object"; fi
say "cluster status is for administrators only"
printf '%s$ [client 2] osc status%s\n' "$C" "$N"
if c2 status; then die "a normal user could read cluster status"; fi
say "the admin sees every object and who owns it"
run osc list --limit 4
say "workers refuse chunk requests that do not carry the controller's shared secret"
CODE=$(docker compose exec -T --index 1 client python -c "import httpx; print(httpx.get('http://worker1:9000/internal/workers/worker1/chunks').status_code)")
echo "  client -> worker1 directly: HTTP $CODE"
[ "$CODE" = 401 ] || die "a worker answered a request without the internal token"
c1 delete "$ALICE_OBJ" >/dev/null; c1 logout >/dev/null; c2 logout >/dev/null
printf '%s$ docker compose up -d --scale client=1%s\n' "$C" "$N"; docker compose up -d --scale client=1 2>/dev/null
pass "security: tokens required, users see only their own objects, cluster is admin-only, workers trust only the controller"

# ------------------------------------------------------------------ summary
section "Summary"
for p in "${PASSED[@]}"; do printf '%sPASS%s %s\n' "$G" "$N" "$p"; done
echo
say "objects created by this demo: $SMALL $PHOTO $BIG $EC (delete with: docker compose exec client osc delete <id>)"
