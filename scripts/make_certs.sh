#!/usr/bin/env bash
# Make a private certificate authority and one certificate per machine.
#
#   scripts/make_certs.sh <out_dir> <name>=<address>[,<address>...] ...
#   scripts/make_certs.sh certs controller=192.168.1.10 worker1=192.168.1.11 worker2=192.168.1.12
#
# Addresses are IPs or host names, as the other machines use them. An existing CA in <out_dir> is
# reused, so machines can be added later. Copy ca.crt and the machine's own .crt and .key to each
# machine. Keep ca.key private: whoever has it can impersonate any machine.
set -euo pipefail
[ $# -ge 2 ] || { sed -n '2,10p' "$0" | cut -c3-; exit 2; }
OUT=$1; shift
DAYS=${DAYS:-825}
umask 077
mkdir -p "$OUT"
if [ ! -f "$OUT/ca.key" ]; then
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3650 -subj "/CN=Object Store CA" \
    -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -keyout "$OUT/ca.key" -out "$OUT/ca.crt" 2>/dev/null
  echo "new certificate authority: $OUT/ca.crt"
fi
for spec in "$@"; do
  name=${spec%%=*}; san="DNS:$name,DNS:localhost,IP:127.0.0.1"
  [ "$name" != "$spec" ] || { echo "expected name=address, got '$spec'" >&2; exit 2; }
  IFS=, read -ra addresses <<< "${spec#*=}"
  for a in "${addresses[@]}"; do
    if [[ $a =~ ^[0-9.]+$ || $a == *:* ]]; then san+=",IP:$a"; else san+=",DNS:$a"; fi
  done
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$name" -keyout "$OUT/$name.key" 2>/dev/null |
    openssl x509 -req -CA "$OUT/ca.crt" -CAkey "$OUT/ca.key" -set_serial "0x$(openssl rand -hex 16)" -days "$DAYS" \
      -extfile <(printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth\nbasicConstraints=CA:FALSE' "$san") \
      -out "$OUT/$name.crt" 2>/dev/null
  echo "$OUT/$name.crt  ($san)"
done
chmod 644 "$OUT"/*.crt
