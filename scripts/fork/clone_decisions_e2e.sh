#!/usr/bin/env bash
# End-to-end check of the decisions of a clone: what it does with each external system of its
# parent is decided before its first start, and it touches nothing of the parent outside of it.
#
# Two brokers (Redpanda) and two Postgres databases: `parent` and `clone`. The addresses of the
# parent go through proxies that log each connection, so that an attempt is seen even if it writes
# nothing. What the clone keeps on the parent has other addresses than what it redirects.
#
# 1. The parent: two sinks on a Kafka CONNECTION and two on a Postgres CONNECTION (of each pair,
#    one reads a materialized view and one a plain view), a source and a table on the Kafka
#    CONNECTION, two other Kafka sources and a JDBC sink with their own addresses. These three have
#    options in secrets, one as a file, which a restore cannot read.
# 2. A restore without decisions lists every object at once and writes nothing. The template is
#    filled in and used for the restore.
# 3. The clone: both connections are redirected, one source is kept, one is redirected, the JDBC
#    sink is paused on the parent, one sink of a redirected connection is paused. Checked at the
#    first start, after RECOVER, SET PARALLELISM and a restart: everything arrives in the targets
#    of the clone, the parent receives nothing, and nothing connects to its redirected addresses.
# 4. The saved offset of the kept source has left the topic, and that of the redirected source is
#    after the end of its shorter topic: an error, never a jump. Then the ways out.
# 5. New sinks on the redirected connections, and in-place alterations of both views: in the clone.
# 6. The paused sinks are resumed, the JDBC one after its redirection: what they held goes to the
#    clone.
#
# The clusters run one after the other (single nodes use fixed ports).
#
# Usage: clone_decisions_e2e.sh <risingwave binary> <new or empty output dir>
# Needs docker, psql, python3 and Java, and the connector node in CONNECTOR_LIBS_PATH.
set -uo pipefail

BIN=$1
OUT=$2
HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
[ -z "$(ls -A "$OUT")" ] || { echo "the output directory $OUT is not empty" >&2; exit 1; }
P="$OUT/parent"
C="$OUT/clone"
mkdir -p "$P"
PG=clone-decisions-e2e-pg
IMAGE=${REDPANDA_IMAGE:-redpandadata/redpanda:latest}
NODE=
PIDS=()
cleanup() {
  [ -n "$NODE" ] && kill -9 "$NODE" 2>/dev/null
  for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null; done
  for env in parent clone; do
    docker logs "clone-decisions-e2e-$env" > "$OUT/kafka-$env.log" 2>&1
    docker rm -f "clone-decisions-e2e-$env" > /dev/null 2>&1
  done
  docker logs "$PG" > "$OUT/postgres.log" 2>&1
  docker rm -f "$PG" > /dev/null 2>&1
  true
}

export RW_META_ADDR=http://127.0.0.1:5690
export RW_SECRET_STORE_PRIVATE_KEY_HEX=0123456789abcdef0123456789abcdef
PSQL=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q)
log() { echo "$(date +%s) $*" | tee -a "$OUT/events.log"; }
fail() { log "FAILED: $*"; exit 1; }
q() { "${PSQL[@]}" -t -A -c "$1"; }
equals() {
  # <expected> <command...>
  local expected=$1
  shift
  [ "$("$@" 2>/dev/null)" = "$expected" ]
}
wait_for() {
  # <description> <timeout s> <command...>: until the command succeeds
  local what=$1 timeout=$2
  shift 2
  for _ in $(seq 1 "$timeout"); do
    "$@" > /dev/null 2>&1 && return 0
    sleep 1
  done
  # `equals` prints nothing: show the result that it compares.
  local expected=
  [ "$1" = equals ] && { expected=" (expected: $2)"; shift 2; }
  fail "timeout waiting for $what; last result: $("$@" 2>&1 | tail -5)$expected"
}
start_node() {
  # <store dir> <log name>
  "$BIN" single-node --store-directory "$1" > "$OUT/$2.log" 2>&1 &
  NODE=$!
  for _ in $(seq 1 180); do
    # Batch reads work before the recovery ends: wait for a barrier.
    "${PSQL[@]}" -c 'flush' > /dev/null 2>&1 && return 0
    kill -0 "$NODE" 2>/dev/null || break
    sleep 1
  done
  tail -50 "$OUT/$2.log" >&2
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
rpk() {
  # <environment> <rpk arguments...>
  local env=$1
  shift
  docker exec -i "clone-decisions-e2e-$env" rpk -X "brokers=localhost:$(port_of "$env")" "$@"
}
produce() {
  # <environment> <topic> <row>...: a row is `<id>:<name>`
  local env=$1 topic=$2 row
  shift 2
  for row in "$@"; do echo "{\"id\":${row%%:*},\"name\":\"${row#*:}\"}"; done \
    | rpk "$env" topic produce "$topic" >> "$OUT/produce.log" 2>&1 || fail "produce into $topic of $env"
}
pg() { docker exec "$PG" psql -U postgres -d "$1" -X -q -t -A -c "$2"; }
topic() {
  # <environment> <topic>: the latest row of each key
  timeout 30 docker exec "clone-decisions-e2e-$1" rpk -X "brokers=localhost:$(port_of "$1")" \
    topic consume "$2" -o :end -f '%v\n' 2>/dev/null | python3 -I -c '
import json, sys
rows = {}
for line in sys.stdin:
    if line.strip():
        row = json.loads(line)
        rows[row["id"]] = row["name"]
print(" ".join(f"{k}:{v}" for k, v in sorted(rows.items())))'
}
records() {
  timeout 30 docker exec "clone-decisions-e2e-parent" rpk -X brokers=localhost:19192 \
    topic consume "$1" -o :end -f '%o %v\n' 2>/dev/null
}
table() { pg "$1" "select coalesce(string_agg(id || ':' || name, ' ' order by id), '') from $2"; }
rows() { q "select string_agg(id || ':' || name, ' ' order by id) from $1"; }
connections() { wc -l < "$OUT/connections-$1.log"; }

# 1. Both environments, and the parent.
trap cleanup EXIT
start_proxy() {
  # <port> <target port> <name>
  touch "$OUT/connections-$3.log"
  python3 -I "$HERE/tcp_log_proxy.py" "$1" "$2" "$OUT/connections-$3.log" 2> "$OUT/proxy-$3.log" &
  PIDS+=($!)
}
start_proxy 19192 19191 kafka
start_proxy 19194 19193 kafka-kept
start_proxy 15432 15433 postgres
start_proxy 15434 15433 postgres-paused
docker run -d --name "$PG" -p 15433:5432 -e POSTGRES_HOST_AUTH_METHOD=trust postgres:15 > /dev/null \
  || fail "start Postgres"
start_broker() {
  # <environment> <docker port mappings> <listeners> <advertised listeners>
  # shellcheck disable=SC2086
  docker run -d --name "clone-decisions-e2e-$1" $2 "$IMAGE" redpanda start --mode dev-container \
    --smp 1 --memory 700M --overprovisioned --kafka-addr "$3" --advertise-kafka-addr "$4" > /dev/null \
    || fail "start the broker of $1"
}
start_broker parent "-p 19191:19192 -p 19193:19194" \
  "MOVED://0.0.0.0:19192,KEPT://0.0.0.0:19194" "MOVED://localhost:19192,KEPT://localhost:19194"
start_broker clone "-p 19292:19292" "0.0.0.0:19292" "localhost:19292"
for env in parent clone; do
  wait_for "the broker of $env" 90 rpk $env cluster info
  rpk $env topic create on_conn kept shorter out_mv out_view out_new -p 1 > "$OUT/topics-$env.log" 2>&1 \
    || fail "topics of $env"
done
wait_for "Postgres" 60 docker exec "$PG" psql -h 127.0.0.1 -U postgres -c 'select 1'
for env in parent clone; do
  pg postgres "create database $env" || fail "database of $env"
  for name in out_mv out_view out_new out_jdbc; do
    pg $env "create table $name (id int primary key, name varchar)" || fail "tables of $env"
  done
done
produce parent on_conn 1:a 2:b
produce parent kept 1:a 2:b 3:c
produce parent shorter 1:a 2:b 3:c
# A copy of the topic for the source on the connection; the other one is shorter.
produce clone on_conn 1:a 2:b
produce clone shorter 1:a

start_node "$P" parent
KAFKA_KEPT="connector = 'kafka', properties.bootstrap.server = 'localhost:19194', scan.startup.mode = 'earliest'"
KAFKA_MOVED="connector = 'kafka', properties.bootstrap.server = 'localhost:19192', scan.startup.mode = 'earliest'"
"${PSQL[@]}" > "$OUT/parent-ddl.log" 2>&1 <<SQL || { cat "$OUT/parent-ddl.log"; fail "parent setup"; }
create secret pg_password with (backend = 'meta') as 'parent-password';
create secret kafka_client with (backend = 'meta') as 'parent-client';
create secret kafka_ca with (backend = 'meta') as 'parent-ca';
create connection kafka_conn with (type = 'kafka', properties.bootstrap.server = 'localhost:19192');
create connection pg_conn with (type = 'postgres', host = 'localhost', port = '15432', user = 'postgres',
  password = secret pg_password, database = 'parent');
create source on_conn (id int, name varchar) with (connector = 'kafka', connection = kafka_conn,
  topic = 'on_conn', scan.startup.mode = 'earliest') format plain encode json;
create materialized view on_conn_mv as select id, name from on_conn;
create table on_conn_table (id int, name varchar) with (connector = 'kafka', connection = kafka_conn,
  topic = 'on_conn', scan.startup.mode = 'earliest') format plain encode json;
create source kept (id int, name varchar) with ($KAFKA_KEPT, properties.client.id = secret kafka_client,
  properties.ssl.ca.location = secret kafka_ca as file, topic = 'kept') format plain encode json;
create materialized view kept_mv as select id, name from kept;
create source shorter (id int, name varchar) with ($KAFKA_MOVED, properties.client.id = secret kafka_client,
  topic = 'shorter') format plain encode json;
create materialized view shorter_mv as select id, name from shorter;
create table t (id int primary key, name varchar);
create materialized view m as select id, name from t;
create view w as select id, name from t;
set sink_decouple = true;
create sink k_mv from m with (connector = 'kafka', connection = kafka_conn, topic = 'out_mv', primary_key = 'id')
  format upsert encode json;
create sink k_view from w with (connector = 'kafka', connection = kafka_conn, topic = 'out_view', primary_key = 'id')
  format upsert encode json;
create sink p_mv from m with (connector = 'postgres', connection = pg_conn, table = 'out_mv', type = 'upsert', primary_key = 'id');
create sink p_view from w with (connector = 'postgres', connection = pg_conn, table = 'out_view', type = 'upsert', primary_key = 'id');
create sink j_paused from m with (connector = 'jdbc', table.name = 'out_jdbc', type = 'upsert', primary_key = 'id',
  jdbc.url = 'jdbc:postgresql://localhost:15434/parent?user=postgres', password = secret pg_password);
insert into t values (1, 'n1');
flush;
SQL
for name in out_mv out_view; do
  wait_for "$name of the parent (Kafka)" 120 equals 1:n1 topic parent $name
  wait_for "$name of the parent (Postgres)" 120 equals 1:n1 table parent $name
done
wait_for "out_jdbc of the parent" 120 equals 1:n1 table parent out_jdbc
wait_for "on_conn of the parent" 120 equals "1:a 2:b" rows on_conn_mv
wait_for "on_conn_table of the parent" 120 equals "1:a 2:b" rows on_conn_table
wait_for "kept of the parent" 120 equals "1:a 2:b 3:c" rows kept_mv
wait_for "shorter of the parent" 120 equals "1:a 2:b 3:c" rows shorter_mv
q flush || fail "flush"
SNAPSHOT=$("$BIN" risectl meta backup-meta --protect-for decisions-e2e-clone 2> "$OUT/backup.log" | tail -n 1)
[ -n "$SNAPSHOT" ] || { cat "$OUT/backup.log"; fail "no backup id"; }
stop_node
log "backup $SNAPSHOT taken"

# From here, records every change that the tables of the parent receive.
pg parent "create table audit (n serial, target text);
  create function audit() returns trigger language plpgsql as
    'begin insert into audit (target) values (TG_TABLE_NAME); return null; end'" || fail "audit"
for name in out_mv out_view out_new out_jdbc; do
  pg parent "create trigger audit after insert or update or delete or truncate on $name
    for each statement execute function audit()" || fail "audit trigger"
done
for name in out_mv out_view out_new; do records $name > "$OUT/parent-$name.before"; done
KAFKA_BEFORE=$(connections kafka)
KEPT_BEFORE=$(connections kafka-kept)
POSTGRES_BEFORE=$(connections postgres)
PAUSED_BEFORE=$(connections postgres-paused)
[ "$KAFKA_BEFORE" -gt 0 ] && [ "$KEPT_BEFORE" -gt 0 ] && [ "$POSTGRES_BEFORE" -gt 0 ] && [ "$PAUSED_BEFORE" -gt 0 ] \
  || fail "the proxies did not see the connections of the parent"
check_parent() {
  # <step>: the parent has received nothing, and nothing connects to its redirected addresses
  local name
  for name in out_mv out_view out_new; do
    records $name > "$OUT/parent-$name.now"
    cmp -s "$OUT/parent-$name.before" "$OUT/parent-$name.now" \
      || { diff "$OUT/parent-$name.before" "$OUT/parent-$name.now"; fail "the clone wrote into the topic $name of the parent ($1)"; }
  done
  [ "$(pg parent 'select count(*) from audit')" = 0 ] \
    || fail "the clone wrote into the database of the parent ($1): $(pg parent 'select string_agg(target, chr(32)) from audit')"
  [ "$(connections kafka)" = "$KAFKA_BEFORE" ] || fail "a connection to the redirected broker of the parent ($1)"
  [ "$(connections postgres)" = "$POSTGRES_BEFORE" ] || fail "a connection to the redirected database of the parent ($1)"
}

# 2. The restores.
CLONE_DB="$C/meta_store/single_node.db"
new_clone() {
  rm -rf "$C"
  mkdir -p "$C/meta_store" "$C/state_store"
  "$BIN" risectl meta create-meta-store-schema --meta-store-type sqlite --sql-endpoint "$CLONE_DB" \
    > "$OUT/create-schema.log" 2>&1 || fail "create meta store schema"
  python3 -I - "$CLONE_DB" <<'EOF' || fail "empty the meta store"
import sqlite3, sys
con = sqlite3.connect(sys.argv[1])
con.execute("PRAGMA foreign_keys = OFF")
for (name,) in con.execute("select name from sqlite_master where type = 'table' and name not like 'sqlite_%'").fetchall():
    con.execute(f'delete from "{name}"')
con.commit()
EOF
}
filled_tables() {
  python3 -I - "$CLONE_DB" <<'EOF'
import sqlite3, sys
con = sqlite3.connect(sys.argv[1])
tables = [n for (n,) in con.execute("select name from sqlite_master where type = 'table' and name not like 'sqlite_%'")]
print(" ".join(t for t in tables if con.execute(f'select count(*) from "{t}"').fetchone()[0]))
EOF
}
PARENT_SEQ=$(python3 -I -c '
import sqlite3, sys
print(sqlite3.connect(sys.argv[1]).execute("select seq from hummock_sequence where name = ?", ("sstable_object",)).fetchone()[0])
' "$P/meta_store/single_node.db")
STORES="--meta-store-type sqlite --sql-endpoint $CLONE_DB \
  --backup-storage-url fs://$P/state_store --backup-storage-directory hummock_001/backup \
  --hummock-storage-url fs://$C/state_store --hummock-storage-directory hummock_001"
restore() {
  # <log> [options...]
  local name=$1
  shift
  # shellcheck disable=SC2086
  "$BIN" risectl meta restore-meta $STORES --meta-snapshot-id "$SNAPSHOT" \
    --overwrite-hummock-storage-endpoint --overwrite-backup-storage-url "fs://$C/state_store" \
    --overwrite-backup-storage-directory hummock_001/backup \
    --as-clone --clone-base-object-id-floor "$PARENT_SEQ" --clone-base-scan-object-ids \
    "$@" > "$OUT/$name.log" 2>&1
}
nothing_written() {
  [ -z "$(filled_tables)" ] || fail "$1 wrote into the meta store: $(filled_tables)"
  [ -z "$(find "$C/state_store" -type f)" ] || fail "$1 wrote into the storage"
}
OBJECTS="connection public.kafka_conn
connection public.pg_conn
source public.on_conn
source public.on_conn_table
source public.kept
source public.shorter
sink public.k_mv
sink public.k_view
sink public.p_mv
sink public.p_view
sink public.j_paused"
new_clone
restore refused && fail "a restore without decisions succeeded"
while read -r object; do
  grep -qF "$object (" "$OUT/refused.log" || { tail -40 "$OUT/refused.log"; fail "$object is not in the refusal"; }
done <<< "$OBJECTS"
nothing_written "the refused restore"
python3 "$HERE/clone_env.py" template --backup-id "$SNAPSHOT" --risectl "$BIN risectl" \
  --restore-args "--backup-storage-url fs://$P/state_store --backup-storage-directory hummock_001/backup --hummock-storage-url memory" \
  > "$OUT/template.json" 2> "$OUT/template.log" || { cat "$OUT/template.log"; fail "template"; }
grep -l "parent-password" "$OUT/refused.log" "$OUT/template.json" && fail "credentials of the parent are shown"
restore refused-template --clone-overrides "$OUT/template.json" && fail "an empty template is accepted"
nothing_written "the restore with an empty template"
python3 -I - "$OUT" "$OBJECTS" <<'EOF' || fail "fill in the template"
import json, sys
out, objects = sys.argv[1], sys.argv[2].splitlines()
with open(f"{out}/template.json") as f:
    template = json.load(f)
listed = {f"{kind[:-1]} {name}" for kind in ("sources", "sinks", "connections") for name in template[kind]}
assert listed == set(objects) == set(template["objects_of_the_parent"]), template
broker = {"properties.bootstrap.server": "localhost:19292"}
template["connections"]["public.kafka_conn"] = broker
template["connections"]["public.pg_conn"] = {"port": "15433", "database": "clone", "password": "clone-password"}
template["sources"]["public.shorter"] = broker
template["sources"]["public.kept"] = "keep"
template["sinks"]["public.j_paused"] = "pause"
template["sinks"]["public.p_view"] = "pause"
# The other objects follow their connection.
with open(f"{out}/overrides.json", "w") as f:
    json.dump(template, f, indent=2)
EOF
restore restore --clone-overrides "$OUT/overrides.json" || { tail -40 "$OUT/restore.log"; fail "restore as clone"; }
grep "^clone override:" "$OUT/restore.log" | tee -a "$OUT/events.log"
grep -qE "(parent|clone)-password" "$OUT/restore.log" && fail "the report shows credentials"
check_parent "restore"
[ "$(connections kafka-kept)" = "$KEPT_BEFORE" ] && [ "$(connections postgres-paused)" = "$PAUSED_BEFORE" ] \
  || fail "the restore connects to the parent"

# 3. The clone. Meanwhile the parent has written: the message after the saved offset has already
# left the topic `kept`, and the message of `on_conn` must not be read.
produce parent kept 4:lost 5:later
rpk parent topic trim-prefix kept --offset 4 --no-confirm > "$OUT/trim.log" 2>&1 || { cat "$OUT/trim.log"; fail "trim"; }
produce parent on_conn 3:parent
produce clone on_conn 3:clone
WRITTEN=
check_clone() {
  # <step> <key of a new row>
  q "insert into t values ($2, 'n$2')" || fail "insert ($1)"
  q flush || fail "flush ($1)"
  WRITTEN="${WRITTEN:+$WRITTEN }$2:n$2"
  wait_for "k_mv ($1)" 120 equals "$WRITTEN" topic clone out_mv
  wait_for "k_view ($1)" 120 equals "$WRITTEN" topic clone out_view
  wait_for "p_mv ($1)" 120 equals "$WRITTEN" table clone out_mv
  # Time for a mistake to show.
  sleep 5
  [ -z "$(table clone out_view)$(table clone out_jdbc)" ] || fail "a paused sink has written ($1)"
  [ "$(q "select string_agg(s.name || '=' || r.rate_limit, ' ' order by s.name) from rw_rate_limit r join rw_sinks s on r.table_id::int = s.id::int")" = "j_paused=0 p_view=0" ] \
    || fail "the sinks are no longer paused ($1)"
  check_parent "$1"
  log "clone checked: $1"
}
start_node "$C" clone1
check_clone "first start" 2
wait_for "the redirected source" 120 equals "1:a 2:b 3:clone" rows on_conn_mv
wait_for "the redirected table" 120 equals "1:a 2:b 3:clone" rows on_conn_table
[ "$(connections kafka-kept)" -gt "$KEPT_BEFORE" ] || fail "the kept source did not connect to the parent"

# 4. The positions.
wait_for "the error of the kept source" 60 \
  grep -q 'cannot resume topic `kept` partition 0 at the saved offset 3: .*the messages in between are lost' "$OUT/clone1.log"
wait_for "the error of the redirected source" 60 \
  grep -q 'cannot resume topic `shorter` partition 0 at the saved offset 3: .*the partition is shorter' "$OUT/clone1.log"
q recover || fail "recover"
wait_for "the recovery" 120 q flush
check_clone "RECOVER" 3
[ "$(rows kept_mv)" = "1:a 2:b 3:c" ] || fail "the kept source jumped over the lost message: $(rows kept_mv)"
[ "$(rows shorter_mv)" = "1:a 2:b 3:c" ] || fail "the redirected source started again: $(rows shorter_mv)"
# The ways out: accept the loss, or complete the topic.
q "alter source kept connector with (scan.resume.require.saved.offset = 'false')" || fail "accept the loss"
wait_for "the kept source after its confirmation" 120 equals "1:a 2:b 3:c 5:later" rows kept_mv
produce clone shorter 2:b 3:c 4:d
wait_for "the redirected source on a complete topic" 120 equals "1:a 2:b 3:c 4:d" rows shorter_mv
# The address of a Kafka source does not change after the start.
q "alter source shorter connector with (properties.bootstrap.server = 'localhost:19192')" \
  > "$OUT/alter-source.log" 2>&1 && fail "the address of a source changed after the start"
grep -q "not allowed to be altered" "$OUT/alter-source.log" || { cat "$OUT/alter-source.log"; fail "unexpected error of ALTER SOURCE"; }

for name in k_mv k_view p_mv p_view j_paused; do
  q "alter sink $name set parallelism = 2" || fail "set the parallelism of $name"
done
check_clone "SET PARALLELISM" 4
stop_node
start_node "$C" clone2
check_clone "restart" 5

# 5. New objects on the connections, and alterations that plan the sinks again.
"${PSQL[@]}" > "$OUT/new-sinks.log" 2>&1 <<SQL || { cat "$OUT/new-sinks.log"; fail "new sinks"; }
create sink k_new from t with (connector = 'kafka', connection = kafka_conn, topic = 'out_new', primary_key = 'id')
  format upsert encode json;
create sink p_new from t with (connector = 'postgres', connection = pg_conn, table = 'out_new', type = 'upsert', primary_key = 'id');
SQL
wait_for "the new Kafka sink" 120 equals "1:n1 $WRITTEN" topic clone out_new
wait_for "the new Postgres sink" 120 equals "1:n1 $WRITTEN" table clone out_new
check_parent "new sinks"
"${PSQL[@]}" -c "set alter_in_place = true" -c "alter materialized view m as select id, name || '!' as name from t" \
  || fail "in-place ALTER of the materialized view"
"${PSQL[@]}" -c "set alter_in_place = true" -c "alter view w as select id, name || '!' as name from t" \
  || fail "in-place ALTER of the plain view"
WRITTEN="1:n1! 2:n2! 3:n3! 4:n4! 5:n5!"
wait_for "k_mv after the alteration" 120 equals "$WRITTEN" topic clone out_mv
wait_for "p_mv after the alteration" 120 equals "$WRITTEN" table clone out_mv
wait_for "k_view after the alteration" 120 equals "$WRITTEN" topic clone out_view
[ -z "$(table clone out_view)$(table clone out_jdbc)" ] || fail "a paused sink has written after the alterations"
check_parent "in-place alterations"
q recover || fail "recover"
wait_for "the recovery" 120 q flush

# 6. The paused sinks.
q "alter sink j_paused connector with (jdbc.url = 'jdbc:postgresql://localhost:15433/clone?user=postgres&password=clone-password')" \
  || fail "redirect the paused sink"
[ -z "$(table clone out_jdbc)" ] || fail "the redirection resumed the sink"
PAUSED_AFTER=$(connections postgres-paused)
for name in j_paused p_view; do
  q "alter sink $name set sink_rate_limit = default" || fail "resume $name"
done
wait_for "the output held by j_paused" 120 equals "$WRITTEN" table clone out_jdbc
wait_for "the output held by p_view" 120 equals "$WRITTEN" table clone out_view
q "insert into t values (6, 'n6')" && q flush || fail "insert"
WRITTEN="$WRITTEN 6:n6!"
for name in out_mv out_view out_jdbc; do
  wait_for "the last row in $name" 120 equals "$WRITTEN" table clone $name
done
[ "$(connections postgres-paused)" = "$PAUSED_AFTER" ] || fail "the redirected sink still connects to the parent"
check_parent "resumed sinks"
stop_node
grep -l "clone-password" "$OUT/clone1.log" && fail "the log of the clone shows credentials"
log "PASSED: connections of the clone to the parent: 0 to what it redirects, $(($(connections kafka-kept) - KEPT_BEFORE)) for the kept source, $((PAUSED_AFTER - PAUSED_BEFORE)) of the paused sink, which wrote nothing"
