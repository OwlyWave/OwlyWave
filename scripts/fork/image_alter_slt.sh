#!/usr/bin/env bash
# The SLT of the in-place alterations that need no failure injection, on a release binary.
#
# Usage: image_alter_slt.sh <risingwave binary> <new or empty output dir>
# Needs psql, curl and python3. Uses `sqllogictest` if it is installed, otherwise downloads it.
set -uo pipefail

BIN=$1
OUT=$2
cd "$(dirname "$0")/../.." || exit 1
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
VERSION=0.29.1
if ! command -v sqllogictest > /dev/null; then
  mkdir -p "$OUT/bin"
  curl -sSfL --retry 5 "https://github.com/risinglightdb/sqllogictest-rs/releases/download/v$VERSION/sqllogictest-bin-v$VERSION-$(uname -m)-unknown-linux-musl.tar.gz" \
    | tar xz -C "$OUT/bin" || exit 1
  SLT=$(find "$OUT/bin" -name sqllogictest -type f | head -1)
  PATH="$(dirname "$SLT"):$PATH"
fi
export PATH="$PWD/e2e_test/commands:$PATH" SLT_HOST=localhost SLT_PORT=4566 SLT_DB=dev

"$BIN" single-node --store-directory "$OUT/store" > "$OUT/node.log" 2>&1 &
NODE=$!
trap 'kill -9 "$NODE" 2>/dev/null' EXIT
ready() { psql -h localhost -p 4566 -d dev -U root -X -q -c flush > /dev/null 2>&1; }
for _ in $(seq 1 180); do ready && break; sleep 1; done
ready || { tail -50 "$OUT/node.log"; exit 1; }

FAILED=()
for file in e2e_test/streaming/alter_in_place/*.slt; do
  if grep -q 'alter_in_place_test_failure\|alter_in_place_keep_shadow\|DEBUG BUILD ONLY' "$file"; then
    echo "LEFT OUT (needs a debug build): $file"
    continue
  fi
  log="$OUT/$(basename "$file" .slt).log"
  if timeout 1500 sqllogictest -p 4566 -d dev "$file" > "$log" 2>&1; then
    echo "OK $file"
  else
    echo "FAILED $file"
    tail -40 "$log"
    FAILED+=("$file")
  fi
  kill -0 "$NODE" 2>/dev/null || { echo "FAILED: the node has ended"; exit 1; }
done
grep -a -A2 'panicked at' "$OUT/node.log" && FAILED+=("panic of the node")
echo "${#FAILED[@]} failed: ${FAILED[*]:-}"
[ ${#FAILED[@]} = 0 ]
