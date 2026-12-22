#!/usr/bin/env bash
# Intentionally corrupt one stored copy of a chunk (what a failing disk does).
#
#   scripts/corrupt_chunk.sh <object_id> [chunk_index=0] [copy=0]
#
# copy 0 is the copy a download reads first, so the next download detects it.
# copy 1 is the other copy: downloads do not touch it, so only a scrub finds it.
# The chunk file is overwritten in place on the worker's volume; its stored
# checksum is left alone, exactly like silent disk corruption.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ $# -lt 1 ]; then
  echo "usage: $0 <object_id> [chunk_index=0] [copy=0]" >&2
  exit 2
fi
OBJECT_ID=$1
INDEX=${2:-0}
COPY=${3:-0}

# osc uses the client container's own login, or OSC_USERNAME/OSC_PASSWORD if they are set here.
ENV=()
[ -n "${OSC_USERNAME:-}" ] && ENV=(-e OSC_USERNAME="$OSC_USERNAME" -e OSC_PASSWORD="${OSC_PASSWORD:-}" -e OSC_TOKEN_FILE=/tmp/osc-demo-admin.json)
read -r WORKER CHUNK_ID < <(docker compose exec -T "${ENV[@]}" client osc locate "$OBJECT_ID" --index "$INDEX" --position "$COPY")
FILE=/data/chunks/$CHUNK_ID

before=$(docker compose exec -T "$WORKER" sha256sum "$FILE" | cut -c1-16)
docker compose exec -T "$WORKER" sh -c "printf 'CORRUPTED-BY-DEMO' | dd of=$FILE bs=1 seek=0 conv=notrunc 2>/dev/null"
after=$(docker compose exec -T "$WORKER" sha256sum "$FILE" | cut -c1-16)

echo "corrupted copy $COPY of chunk $INDEX on $WORKER"
echo "  file    $WORKER:$FILE"
echo "  sha256  $before...  ->  $after..."
