#!/usr/bin/env bash
# Diagnostic: where do the sinks and the sources of a clone go when their WITH options come from a
# CONNECTION object? Every step is observed and logged (`OBS`), nothing is asserted.
#
# Two brokers (Redpanda) and two Postgres databases: `parent` and `clone`. The addresses of the
# parent go through a proxy that logs each connection, so an attempt is seen even if it writes
# nothing.
#
# Usage: clone_connection_objects_e2e.sh <risingwave binary> <new or empty output dir>
set -uo pipefail

BIN=$1
OUT=$2
HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
P="$OUT/parent"
C="$OUT/clone"
mkdir -p "$P"
PG=clone-connection-e2e-pg
NODE=
PIDS=()
cleanup() {
  [ -n "$NODE" ] && kill -9 "$NODE" 2>/dev/null
  for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null; done
  for env in parent clone; do docker rm -f "clone-connection-e2e-$env" > /dev/null 2>&1; done
  docker logs "$PG" > "$OUT/postgres.log" 2>&1
  docker rm -f "$PG" > /dev/null 2>&1
  true
}
trap cleanup EXIT
export RW_META_ADDR=http://127.0.0.1:5690
export RW_SECRET_STORE_PRIVATE_KEY_HEX=0123456789abcdef0123456789abcdef
PSQL=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q)
log() { echo "$(date +%s) $*" | tee -a "$OUT/events.log"; }
fail() { log "FAILED: $*"; exit 1; }
q() { "${PSQL[@]}" -t -A -c "$1"; }
wait_for() {
  local what=$1 timeout=$2
  shift 2
  for _ in $(seq 1 "$timeout"); do "$@" > /dev/null 2>&1 && return 0; sleep 1; done
  fail "timeout waiting for $what"
}
start_node() {
  "$BIN" single-node --store-directory "$1" > "$OUT/$2.log" 2>&1 &
  NODE=$!
  for _ in $(seq 1 180); do
    "${PSQL[@]}" -c 'flush' > /dev/null 2>&1 && return 0
    kill -0 "$NODE" 2>/dev/null || break
    sleep 1
  done
  tail -30 "$OUT/$2.log"
  fail "node $2 did not start"
}
stop_node() {
  kill "$NODE" 2>/dev/null
  for _ in $(seq 1 60); do kill -0 "$NODE" 2>/dev/null || break; sleep 1; done
  kill -9 "$NODE" 2>/dev/null
  wait "$NODE" 2>/dev/null
  NODE=
}
port_of() { [ "$1" = parent ] && echo 19192 || echo 19292; }
rpk() { local env=$1; shift; docker exec -i "clone-connection-e2e-$env" rpk -X "brokers=localhost:$(port_of "$env")" "$@"; }
pg() { docker exec "$PG" psql -U postgres -d "$1" -X -q -t -A -c "$2"; }
# Latest value per key of a topic, and number of records.
topic() {
  timeout 30 docker exec "clone-connection-e2e-$1" rpk -X "brokers=localhost:$(port_of "$1")" \
    topic consume "$2" -o :end -f '%v\n' 2>/dev/null | python3 -I -c '
import json, sys
rows = {}
n = 0
for line in sys.stdin:
    if line.strip():
        n += 1
        r = json.loads(line)
        rows[r["id"]] = r["name"]
print(" ".join(f"{k}:{v}" for k, v in sorted(rows.items())), f"({n} records)")'
}
table() { pg "$1" "select coalesce(string_agg(id || ':' || name, ' ' order by id), '') from $2"; }
connections() { wc -l < "$OUT/connections-$1.log"; }
targets() {
  # <environment>: the content of every target
  echo "topics: out_mv=$(topic "$1" out_mv) out_view=$(topic "$1" out_view) new_topic=$(topic "$1" new_topic)"
  echo "tables: out_mv=$(table "$1" out_mv) out_view=$(table "$1" out_view) log entries=$(pg "$1" 'select count(*) from entries')"
}
snapshot_parent() { targets parent > "$OUT/parent-before.txt"; K=$(connections kafka); G=$(connections postgres); }
observe() {
  # <step> <key of a new row>: writes a row, then shows what changed on each side
  q "insert into t values ($2, 'n$2')" > /dev/null || log "OBS [$1] INSERT FAILED"
  q flush > /dev/null || log "OBS [$1] FLUSH FAILED"
  sleep 12
  log "OBS [$1] clone:"
  targets clone | tee -a "$OUT/events.log"
  targets parent > "$OUT/parent-now.txt"
  if diff "$OUT/parent-before.txt" "$OUT/parent-now.txt" > "$OUT/parent.diff"; then
    log "OBS [$1] parent targets: unchanged; new connections: kafka $(($(connections kafka) - K)), postgres $(($(connections postgres) - G))"
  else
    log "OBS [$1] !!! PARENT TARGETS CHANGED; new connections: kafka $(($(connections kafka) - K)), postgres $(($(connections postgres) - G))"
    tee -a "$OUT/events.log" < "$OUT/parent.diff"
  fi
}
try() {
  # <description> <sql...>: a statement whose result is observed
  local what=$1 result
  shift
  result=$("${PSQL[@]}" -t -A 2>&1 <<< "$*") && log "OBS ($what) accepted" \
    || log "OBS ($what) refused: $(tr '\n' ' ' <<< "$result" | cut -c1-500)"
}
definitions() {
  for s in k_mv k_view p_mv p_view; do log "DEF $s: $(q "select definition from rw_sinks where name = '$s'")"; done
}

# 1. Both environments.
start_proxy() { touch "$3"; python3 -I "$HERE/tcp_log_proxy.py" "$1" "$2" "$3" & PIDS+=($!); }
start_proxy 19192 19191 "$OUT/connections-kafka.log"
start_proxy 15432 15433 "$OUT/connections-postgres.log"
docker run -d --name "$PG" -p 15433:5432 -e POSTGRES_HOST_AUTH_METHOD=trust postgres:15 > /dev/null || fail "postgres"
for env in parent clone; do
  port=$(port_of $env)
  outside=$port
  [ $env = parent ] && outside=19191
  docker run -d --name "clone-connection-e2e-$env" -p "$outside:$port" "${REDPANDA_IMAGE:-redpandadata/redpanda:latest}" \
    redpanda start --mode dev-container --smp 1 --memory 700M --overprovisioned \
    --kafka-addr "0.0.0.0:$port" --advertise-kafka-addr "localhost:$port" > /dev/null || fail "broker $env"
done
for env in parent clone; do
  wait_for "broker $env" 90 rpk $env cluster info
  rpk $env topic create in out_mv out_view new_topic -p 1 > /dev/null 2>&1 || fail "topics $env"
done
wait_for "postgres" 60 docker exec "$PG" psql -h 127.0.0.1 -U postgres -c 'select 1'
for env in parent clone; do
  pg postgres "create database $env" || fail "database"
  pg $env "create table out_mv (id int primary key, name varchar); create table out_view (id int primary key, name varchar);
    create table new_table (id int primary key, name varchar); create table entries (severity text, content text);
    create function sink_log(severity text, content text) returns void language sql as 'insert into entries values (severity, content)'" \
    || fail "tables $env"
done
printf '{"id":1,"name":"%s1"}\n' p | rpk parent topic produce in > /dev/null || fail "produce"
printf '{"id":1,"name":"%s1"}\n' c | rpk clone topic produce in > /dev/null || fail "produce"

# 2. The parent: every external address comes from a CONNECTION.
start_node "$P" parent
sinks() {
  # <kind: mv or view> <relation>
  echo "create sink k_$1 from $2 with (connector = 'kafka', connection = kafka_conn, topic = 'out_$1', primary_key = 'id')
    format upsert encode json;
  create sink p_$1 from $2 with (connector = 'postgres', connection = pg_conn, table = 'out_$1', type = 'upsert', primary_key = 'id');"
}
"${PSQL[@]}" > "$OUT/parent-ddl.log" 2>&1 <<SQL || { cat "$OUT/parent-ddl.log"; fail "parent setup"; }
create secret pg_password with (backend = 'meta') as 'parent-password';
create connection kafka_conn with (type = 'kafka', properties.bootstrap.server = 'localhost:19192');
create connection pg_conn with (type = 'postgres', host = 'localhost', port = '15432', user = 'postgres',
  password = secret pg_password, database = 'parent', log_function = 'sink_log');
create table t (id int primary key, name varchar);
create materialized view m as select id, name from t;
create view w as select id, name from t;
set sink_decouple = true;
$(sinks mv m)
$(sinks view w)
insert into t values (1, 'n1');
flush;
SQL
sleep 12
log "parent after its first row:"
targets parent | tee -a "$OUT/events.log"
definitions
backup() { "$BIN" risectl meta backup-meta --protect-for "$1" 2> "$OUT/backup-$1.log" | tail -n 1; }
q flush
SINKS_ONLY=$(backup sinks)
"${PSQL[@]}" > "$OUT/parent-ddl2.log" 2>&1 <<SQL || { cat "$OUT/parent-ddl2.log"; fail "parent sources"; }
create source src (id int, name varchar) with (connector = 'kafka', connection = kafka_conn, topic = 'in', scan.startup.mode = 'earliest')
  format plain encode json;
create materialized view src_mv as select id, name from src;
create table tk (id int, name varchar) with (connector = 'kafka', connection = kafka_conn, topic = 'in', scan.startup.mode = 'earliest')
  format plain encode json;
flush;
SQL
sleep 5
WITH_SOURCES=$(backup sources)
[ -n "$SINKS_ONLY" ] && [ -n "$WITH_SOURCES" ] || fail "backups"
stop_node
log "backups $SINKS_ONLY and $WITH_SOURCES"

CLONE_DB="$C/meta_store/single_node.db"
new_clone() {
  rm -rf "$C"
  mkdir -p "$C/meta_store" "$C/state_store"
  "$BIN" risectl meta create-meta-store-schema --meta-store-type sqlite --sql-endpoint "$CLONE_DB" > "$OUT/create-schema.log" 2>&1 || fail "schema"
  python3 -I - "$CLONE_DB" <<'PY' || fail "empty the meta store"
import sqlite3, sys
con = sqlite3.connect(sys.argv[1])
con.execute("PRAGMA foreign_keys = OFF")
for (name,) in con.execute("select name from sqlite_master where type = 'table' and name not like 'sqlite_%'").fetchall():
    con.execute(f'delete from "{name}"')
con.commit()
PY
}
PARENT_SEQ=$(python3 -I -c '
import sqlite3, sys
print(sqlite3.connect(sys.argv[1]).execute("select seq from hummock_sequence where name = ?", ("sstable_object",)).fetchone()[0])
' "$P/meta_store/single_node.db")
restore() {
  # <snapshot> <log> <overrides>
  echo "$3" > "$OUT/$2.json"
  "$BIN" risectl meta restore-meta --meta-store-type sqlite --sql-endpoint "$CLONE_DB" --meta-snapshot-id "$1" \
    --backup-storage-url "fs://$P/state_store" --backup-storage-directory hummock_001/backup \
    --hummock-storage-url "fs://$C/state_store" --hummock-storage-directory hummock_001 \
    --overwrite-hummock-storage-endpoint --overwrite-backup-storage-url "fs://$C/state_store" \
    --overwrite-backup-storage-directory hummock_001/backup --as-clone --clone-base-object-id-floor "$PARENT_SEQ" \
    --clone-base-scan-object-ids --clone-overrides "$OUT/$2.json" > "$OUT/$2.log" 2>&1
  local rc=$?
  log "RESTORE $2: exit $rc"
  grep -E '^clone override:' "$OUT/$2.log" | tee -a "$OUT/events.log"
  [ $rc = 0 ] || grep -vE '^ *[0-9]+:|^ +at ' "$OUT/$2.log" | tail -8 | cut -c1-600 | tee -a "$OUT/events.log"
  return $rc
}

# 3. The sinks are redirected.
KAFKA='"properties.bootstrap.server": "localhost:19292"'
POSTGRES='"port": "15433", "database": "clone", "password": "clone-password"'
new_clone
snapshot_parent
restore "$SINKS_ONLY" redirected-sinks "{\"sinks\": {
  \"public.k_mv\": {\"properties\": {$KAFKA}}, \"public.k_view\": {\"properties\": {$KAFKA}},
  \"public.p_mv\": {\"properties\": {$POSTGRES}}, \"public.p_view\": {\"properties\": {$POSTGRES}}}}" || fail "restore"
start_node "$C" clone1
definitions
observe "first start" 2
q recover; wait_for "recovery" 120 q flush
observe "RECOVER" 3
for s in k_mv k_view p_mv p_view; do try "parallelism of $s" "alter sink $s set parallelism = 2"; done
observe "SET PARALLELISM" 4
stop_node; start_node "$C" clone2
observe "restart" 5
for s in k_mv k_view; do try "ALTER SINK $s, own option" "alter sink $s connector with (properties.client.id = 'clone')"; done
for s in k_mv k_view; do try "ALTER SINK $s, address" "alter sink $s connector with (properties.bootstrap.server = 'localhost:19292')"; done
for s in p_mv p_view; do try "ALTER SINK $s, address" "alter sink $s connector with (port = '15433')"; done
definitions
observe "ALTER SINK" 6
BEFORE=$(connections kafka)
try "ALTER CONNECTION kafka_conn" "alter connection kafka_conn connector with (properties.ssl.endpoint.identification.algorithm = 'none')"
log "OBS (ALTER CONNECTION kafka_conn) connections to the broker of the parent: $(($(connections kafka) - BEFORE))"
BEFORE=$(connections postgres)
try "ALTER CONNECTION pg_conn" "alter connection pg_conn connector with (password = 'other')"
log "OBS (ALTER CONNECTION pg_conn) connections to the Postgres of the parent: $(($(connections postgres) - BEFORE))"
observe "ALTER CONNECTION" 7
q recover; wait_for "recovery" 120 q flush
observe "RECOVER after ALTER CONNECTION" 8
try "in-place ALTER of m" "set alter_in_place = true; alter materialized view m as select id, name || '!' as name from t;"
observe "in-place ALTER of the materialized view" 9
try "in-place ALTER of w" "set alter_in_place = true; alter view w as select id, name || '?' as name from t;"
observe "in-place ALTER of the view" 10
q recover; wait_for "recovery" 120 q flush
observe "RECOVER after the in-place alterations" 11
snapshot_parent
try "new Kafka sink on the connection" "create sink k_new from t with (connector = 'kafka', connection = kafka_conn, topic = 'new_topic', primary_key = 'id') format upsert encode json"
try "new Postgres sink on the connection" "create sink p_new from t with (connector = 'postgres', connection = pg_conn, table = 'new_table', type = 'upsert', primary_key = 'id')"
observe "NEW sinks created on the connections of the parent" 12
log "OBS new_table of the parent: $(table parent new_table)"
stop_node

# 4. Sources and tables on a CONNECTION.
new_clone
restore "$WITH_SOURCES" redirected-source "{\"sources\": {\"public.src\": {$KAFKA}}, \"pause_unlisted_sinks\": true}"
new_clone
restore "$WITH_SOURCES" redirected-table "{\"sources\": {\"public.tk\": {$KAFKA}}, \"pause_unlisted_sinks\": true}"
log "OBS storage files after the refusal: $(find "$C/state_store" -type f | wc -l)"

# 5. Nothing is redirected: paused, then left alone.
new_clone
snapshot_parent
restore "$WITH_SOURCES" unlisted-paused '{"pause_unlisted_sinks": true}' && {
  start_node "$C" clone3
  observe "unlisted, pause_unlisted_sinks" 20
  q recover; wait_for "recovery" 120 q flush
  observe "unlisted, pause_unlisted_sinks, RECOVER" 21
  log "OBS src_mv: $(table_of=$(q "select string_agg(id || ':' || name, ' ') from src_mv"); echo "$table_of")"
  stop_node
}
new_clone
snapshot_parent
restore "$WITH_SOURCES" unlisted-kept '{}' && {
  start_node "$C" clone4
  observe "unlisted, not paused" 30
  stop_node
}
log "DIAGNOSTIC FINISHED"
