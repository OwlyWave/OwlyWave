#!/usr/bin/env bash
# A Kafka source whose reader is replaced while it waits for its broker does not crash the node.
# See docs/fork/corrections/kafka-reader-dropped-during-build.md.
#
# The broker is stopped, so that each new reader waits for its watermarks, and `RECOVER` replaces
# these readers. Then the broker comes back, and the source goes on. The memory that such a reader
# used wrongly after it was freed showed up later, up to the end of the node: its exit is checked.
#
# Usage: kafka_reader_rebuild_e2e.sh <risingwave binary> <new or empty output dir>
# Needs docker and psql.
set -uo pipefail

BIN=$1
OUT=$2
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
[ -z "$(ls -A "$OUT")" ] || { echo "the output directory $OUT is not empty" >&2; exit 1; }
BROKER=kafka-reader-rebuild-e2e
NODE=
cleanup() {
  [ -n "$NODE" ] && kill "$NODE" 2>/dev/null && sleep 5
  [ -n "$NODE" ] && kill -9 "$NODE" 2>/dev/null
  docker logs "$BROKER" > "$OUT/kafka.log" 2>&1
  docker rm -f "$BROKER" > /dev/null 2>&1
  true
}
trap cleanup EXIT
PSQL=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q -t -A)
log() { echo "$(date +%s) $*" | tee -a "$OUT/events.log"; }
fail() { log "FAILED: $*"; exit 1; }
q() { "${PSQL[@]}" -c "$1"; }
wait_for() {
  # <description> <timeout s> <command...>: until the command succeeds
  local what=$1 timeout=$2
  shift 2
  for _ in $(seq 1 "$timeout"); do
    "$@" > /dev/null 2>&1 && return 0
    sleep 1
  done
  fail "timeout waiting for $what"
}
equals() {
  # <expected> <command...>
  local expected=$1
  shift
  [ "$("$@" 2>/dev/null)" = "$expected" ]
}
alive() {
  # <step>
  kill -0 "$NODE" 2>/dev/null && return 0
  wait "$NODE"
  fail "the node ended with code $? ($1)"
}
rpk() { docker exec -i "$BROKER" rpk -X brokers=localhost:19192 "$@"; }

docker run -d --name "$BROKER" -p 19192:19192 "${REDPANDA_IMAGE:-redpandadata/redpanda:latest}" \
  redpanda start --mode dev-container --smp 1 --memory 700M --overprovisioned \
  --kafka-addr 0.0.0.0:19192 --advertise-kafka-addr localhost:19192 > /dev/null || fail "start the broker"
wait_for "the broker" 90 rpk cluster info
rpk topic create events -p 4 > "$OUT/topic.log" 2>&1 || fail "topic"
echo '{"id":1}' | rpk topic produce events > "$OUT/produce.log" 2>&1 || fail "produce"

# The line counted below has the level `debug`, which a release build does not write by default.
RUST_LOG=${RUST_LOG:-info,risingwave_connector::source::base=debug} \
  "$BIN" single-node --store-directory "$OUT/store" > "$OUT/node.log" 2>&1 &
NODE=$!
wait_for "the node" 180 q flush
q "create source events (id int) with (connector = 'kafka', properties.bootstrap.server = 'localhost:19192',
  topic = 'events', scan.startup.mode = 'earliest') format plain encode json" || fail "source"
q "create materialized view m as select count(*) as c from events" || fail "view"
wait_for "the first message" 120 equals 1 q "select c from m"

docker kill "$BROKER" > /dev/null || fail "stop the broker"
# Without a broker, `ALTER SOURCE` is refused by the meta node: a recovery replaces the readers.
for i in $(seq 1 "${RECOVERIES:-30}"); do
  timeout 60 "${PSQL[@]}" -c recover >> "$OUT/recover.log" 2>&1
  alive "RECOVER number $i"
  # Any moment of the build of the new readers.
  sleep "$((i % 3)).$((i * 3 % 10))"
  alive "after RECOVER number $i"
done
READERS=$(grep -c 'spawning connector split reader' "$OUT/node.log")
log "$READERS readers built"
[ "$READERS" -ge 50 ] || fail "too few readers were built: nothing is checked"
docker start "$BROKER" > /dev/null || fail "start the broker again"
wait_for "the broker" 90 rpk cluster info
echo '{"id":2}' | rpk topic produce events >> "$OUT/produce.log" 2>&1 || fail "produce"
wait_for "the message written after the return of the broker" 180 equals 2 q "select c from m"
for i in 1 2 3; do
  q "alter source events connector with (properties.client.id = 'client$i')" || fail "ALTER SOURCE"
  alive "ALTER SOURCE number $i"
done
wait_for "the source after ALTER SOURCE" 120 equals 2 q "select c from m"
kill "$NODE"
wait "$NODE"
CODE=$?
NODE=
case $CODE in 0 | 143) ;; *) fail "the node ended with code $CODE when it was stopped" ;; esac
log "PASSED"
