#!/usr/bin/env bash
# Back up the controller's database and keys while it runs, or restore them.
#
#   scripts/backup.sh save <folder>        makes <folder>/{meta.db,master.key,jwt_secret}
#   scripts/backup.sh restore <folder>     stops the controller, replaces its database and keys, starts it
#
# For deploy/controller.yml, set COMPOSE="docker compose -f deploy/controller.yml --env-file deploy/controller.env".
# The keys in a backup decrypt every object: store it somewhere safe.
set -euo pipefail
cd "$(dirname "$0")/.."
read -ra C <<< "${COMPOSE:-docker compose}"
[ $# -eq 2 ] || { sed -n '2,9p' "$0" | cut -c3-; exit 2; }
case $1 in
  save)
    umask 077; mkdir -p "$2"
    # SQLite's backup API gives a consistent copy even while the controller is writing.
    "${C[@]}" exec -T controller python -c "
import os, sqlite3, sys, tarfile, tempfile
with tempfile.TemporaryDirectory() as d:
    copy = os.path.join(d, 'meta.db')
    a, b = sqlite3.connect('/data/meta.db'), sqlite3.connect(copy)
    a.backup(b); b.close()
    with tarfile.open(fileobj=sys.stdout.buffer, mode='w|') as t:
        t.add(copy, 'meta.db')
        for f in ('master.key', 'jwt_secret'):
            if os.path.exists('/data/' + f): t.add('/data/' + f, f)" | tar -x --no-same-owner -C "$2"
    ls -l "$2" ;;
  restore)
    [ -s "$2/meta.db" ] || { echo "no meta.db in $2" >&2; exit 1; }
    "${C[@]}" stop controller
    # The old files are kept next to the new ones, in case this was the wrong backup.
    (cd "$2" && tar -c $(ls meta.db master.key jwt_secret 2>/dev/null)) | "${C[@]}" run --rm --no-deps -T controller sh -c '
      set -e; old=/data/before-restore-$(date +%s); mkdir "$old"
      for f in meta.db meta.db-wal meta.db-shm master.key jwt_secret; do [ ! -e "/data/$f" ] || mv "/data/$f" "$old/"; done
      tar -x --no-same-owner -C /data; echo "old files moved to $old"'
    "${C[@]}" up -d controller ;;
  *) echo "save or restore?" >&2; exit 2 ;;
esac
