#!/usr/bin/env bash
# Create demo files in ./demo-data (mounted at /work in the client container).
#   big.bin    5.5 MB of random bytes  -> 6 chunks, the last one 0.5 MB
#   photo.png  ~1.4 MB PNG image       -> 2 chunks, content type image/png
#   notes.txt  small text file         -> 1 chunk
set -euo pipefail
cd "$(dirname "$0")/.."
export UID
GID=$(id -g); export GID
mkdir -p demo-data

head -c $((5 * 1024 * 1024 + 512 * 1024)) /dev/urandom > demo-data/big.bin

cat > demo-data/notes.txt <<'EOF'
Mini Distributed Cloud Object Store - demo notes.
Objects are split into 1 MB chunks and every chunk is stored on 2 different workers.
EOF

# A real PNG (random noise, so it barely compresses and spans 2 chunks).
# Generated inside the client container so the host needs nothing but Docker.
docker compose exec -T client python - <<'EOF'
import os, struct, zlib
w, h = 800, 600
raw = b"".join(b"\x00" + os.urandom(w * 3) for _ in range(h))
def chunk(tag, data):
    return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)
png = b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)) \
      + chunk(b"IDAT", zlib.compress(raw, 1)) + chunk(b"IEND", b"")
open("/work/photo.png", "wb").write(png)
EOF

ls -l demo-data/big.bin demo-data/photo.png demo-data/notes.txt
