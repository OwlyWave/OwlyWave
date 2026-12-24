#!/usr/bin/env bash
# Upgrade of a single node in place with two release binaries, then in-place alterations.
#
# The former version creates views, indexes, Postgres CDC tables of both engines and a JDBC sink
# (scripts/selective_barriers/upgrade_views.py, alter_after_upgrade.py). The new version must hold
# the same rows, follow what changed upstream while it was stopped, and alter the views in place.
# Everything is compared again after a RECOVER and after a restart.
#
# Usage: image_upgrade_e2e.sh <former binary> <new binary> <selective barriers: true|false> <output dir>
# Needs docker, psql, python3 and Java. Each binary uses the connector node next to it
# (<dir>/connector-node/libs), as in an image.
set -uo pipefail

FORMER=$1
NEW=$2
SELECTIVE=$3
OUT=$4
HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
export OUT
[ -z "$(ls -A "$OUT")" ] || { echo "the output directory $OUT is not empty" >&2; exit 1; }
PG=image-upgrade-e2e-pg
NODE=
FAILED=()
cleanup() {
  [ -n "$NODE" ] && kill -9 "$NODE" 2>/dev/null
  docker logs "$PG" > "$OUT/postgres.log" 2>&1
  docker rm -f "$PG" > /dev/null 2>&1
  true
}
trap cleanup EXIT
export PGHOST=localhost PGPORT=15433 PGUSER=postgres PGDATABASE=postgres
export RW_SECRET_STORE_PRIVATE_KEY_HEX=0123456789abcdef0123456789abcdef
q() { psql -h localhost -p 4566 -d dev -U root -X -q -At -v ON_ERROR_STOP=1 -c "$1"; }
wait_ready() {
  for _ in $(seq 1 180); do
    [ "$(q 'select rw_recovery_status()' 2>/dev/null)" = RUNNING ] && q flush > /dev/null 2>&1 && return 0
    kill -0 "$NODE" 2>/dev/null || break
    sleep 1
  done
  tail -50 "$OUT/$1.log" >&2
  echo "FAILED: node $1 did not start" >&2
  exit 1
}
start() {
  # <binary> <log name>
  CONNECTOR_LIBS_PATH="$(dirname "$1")/connector-node/libs" \
    "$1" single-node --store-directory "$OUT/store" --config-path "$OUT/risingwave.toml" > "$OUT/$2.log" 2>&1 &
  NODE=$!
  wait_ready "$2"
  echo "started $2: $(q 'select version()')"
}
stop() {
  # <log name>
  kill "$NODE"
  wait "$NODE"
  local code=$?
  NODE=
  case $code in 0 | 143) ;; *) FAILED+=("$1 ended with code $code") ;; esac
  grep -a -A2 'panicked at' "$OUT/$1.log" && FAILED+=("panic in $1")
  true
}
run() {
  echo "### $*"
  "$@" || FAILED+=("$*")
}
views() { timeout 2400 python3 -I -B "$HERE/../selective_barriers/upgrade_views.py" --port 4566 "$@"; }
alterations() { timeout 1800 python3 -I -B "$HERE/alter_after_upgrade.py" --port 4566 "$@"; }

printf '[meta.developer]\nenable_selective_barrier = %s\n' "$SELECTIVE" > "$OUT/risingwave.toml"
docker run -d --name "$PG" -p 15433:5432 -e POSTGRES_HOST_AUTH_METHOD=trust postgres:15 \
  -c wal_level=logical > /dev/null || exit 1
for _ in $(seq 1 60); do psql -X -c 'select 1' > /dev/null 2>&1 && break; sleep 1; done

start "$FORMER" former
run views create
run alterations create
run views dump "$OUT/former.json"
stop former

start "$NEW" new1
run views compare "$OUT/former.json"
stop new1
run views while-stopped
start "$NEW" new2
grep -aq "enable_selective_barrier: $SELECTIVE" "$OUT/new2.log" \
  || FAILED+=("selective barriers are not $SELECTIVE")
run views check
run views alter
run alterations alter
run views dump "$OUT/altered.json"
run q recover
wait_ready new2
run views compare "$OUT/altered.json"
run views check
run alterations check
run views dump "$OUT/recovered.json"
stop new2

start "$NEW" new3
run views compare "$OUT/recovered.json"
run views check
run alterations check
stop new3
printf 'FAILED: %s\n' "${FAILED[@]:-nothing}"
[ ${#FAILED[@]} = 0 ]
