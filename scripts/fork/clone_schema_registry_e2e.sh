#!/usr/bin/env bash
# End-to-end check of the schema registries of a clone (`format_encode` in the overrides file).
#
# Two environments, each with its Kafka broker (Redpanda) and its schema registry: `parent` and
# `clone`. The registries are read-only servers that log every request, ask for different
# credentials and give different ids to the same schemas (from 1, from 101).
#
# 1. The parent cluster reads Avro topics: a shared source `moved` (registry password in a secret),
#    a table on the same topic (registry given by a CONNECTION), a shared source `kept`; an Avro
#    sink writes into the topic `out`. A backup is taken, and the parent stops.
# 2. A restore that redirects the first three without a registry is refused: it lists them all, with
#    the address of their registry and no credentials, and nothing is written.
# 3. The backup is restored as a clone. Everything but `kept` goes to the broker and the registry of
#    the clone. Checks: the redirected source and table decode messages that only the registry of
#    the clone knows, the sink writes with its ids, `kept` still works; the same after RECOVER,
#    SET PARALLELISM, REFRESH SCHEMA with a schema that only the clone has, and a restart; the
#    secret and the connection of the parent are no longer used; from the restore on, the registry
#    of the parent only receives reads of the schemas of `kept`.
#
# The two clusters run one after the other (single nodes use fixed ports).
#
# Usage: clone_schema_registry_e2e.sh <risingwave binary> <new or empty output dir>
# Needs docker, psql and python3.
set -uo pipefail

BIN=$1
OUT=$2
HERE=$(cd "$(dirname "$0")" && pwd)
REGISTRY=(python3 -I "$HERE/mock_schema_registry.py")
IMAGE=${REDPANDA_IMAGE:-redpandadata/redpanda:latest}
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
[ -z "$(ls -A "$OUT")" ] || { echo "the output directory $OUT is not empty" >&2; exit 1; }
P="$OUT/parent"
C="$OUT/clone"
mkdir -p "$P"

NODE=
REGISTRY_PIDS=()
cleanup() {
  [ -n "$NODE" ] && kill -9 "$NODE" 2>/dev/null
  for pid in "${REGISTRY_PIDS[@]}"; do kill "$pid" 2>/dev/null; done
  for env in parent clone; do
    docker logs "clone-registry-e2e-$env" > "$OUT/kafka-$env.log" 2>&1
    docker rm -f "clone-registry-e2e-$env" > /dev/null 2>&1
  done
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
  docker exec -i "clone-registry-e2e-$env" rpk -X "brokers=localhost:$(port_of "$env")" "$@"
}
produce() {
  # <environment> <topic> <arguments of `encode`...>
  local env=$1 topic=$2
  shift 2
  "${REGISTRY[@]}" encode "$@" | rpk "$env" topic produce "$topic" -f '%v{hex}\n' >> "$OUT/produce.log" 2>&1 \
    || { tail -5 "$OUT/produce.log"; fail "produce into $topic of $env"; }
}
# The records of the topic `out`, one line per distinct record: `<count> <schema id of the key>,<id>=
# <schema id of the value>,<id>,<name>`. The raw records stay in the output directory.
out_records() {
  timeout 30 docker exec "clone-registry-e2e-$1" rpk -X "brokers=localhost:$(port_of "$1")" \
    topic consume out -o :end -f '%k{hex} %v{hex}\n' > "$OUT/out-$1.txt" 2> "$OUT/out-$1.err" \
    || { cat "$OUT/out-$1.err"; return 1; }
  "${REGISTRY[@]}" count < "$OUT/out-$1.txt" 2>&1
}
# The sink may deliver a record again after a recovery: the distinct records are compared, and
# `check_out` logs how many times each one is there.
distinct_out() { out_records "$1" | cut -d' ' -f2- | paste -sd' '; }
check_out() {
  # <step> <expected distinct records>: nothing missing, nothing else
  local counts
  wait_for "the redirected sink ($1)" 120 equals "$2" distinct_out clone
  counts=$(out_records clone)
  log "records of the sink ($1), with their count: $(paste -sd';' <<< "$counts")"
}
rows() { q "select string_agg(id || ':' || name, ' ' order by id) from $1"; }

# 1. The two environments.
trap cleanup EXIT
write_schemas() {
  # <environment> <first id> [with the second version of `moved`]
  python3 -I - "$OUT/schemas-$1.json" "$2" "${3:-}" <<'EOF'
import json, sys
path, first, evolved = sys.argv[1], int(sys.argv[2]), sys.argv[3]
record = lambda *fields: {"type": "record", "name": "r", "fields": list(fields)}
field = lambda name, kind, **more: {"name": name, "type": kind, **more}
row = record(field("id", "int"), field("name", "string"))
schemas = {
    "moved-value": [{"id": first, "schema": row}],
    "kept-value": [{"id": first + 1, "schema": row}],
    "out-key": [{"id": first + 2, "schema": record(field("id", ["null", "int"]))}],
    "out-value": [{"id": first + 3, "schema": record(field("id", ["null", "int"]), field("name", ["null", "string"]))}],
}
if evolved:
    extra = field("extra", ["null", "string"], default=None)
    schemas["moved-value"].append({"id": first + 10, "schema": record(*row["fields"], extra)})
with open(path, "w") as f:
    json.dump(schemas, f)
EOF
}
write_schemas parent 1 || fail "schemas"
write_schemas clone 101 || fail "schemas"
start_registry() {
  # <environment> <port>
  touch "$OUT/requests-$1.log"
  "${REGISTRY[@]}" serve "$2" "$OUT/schemas-$1.json" "$1-user" "$1-password" "$OUT/requests-$1.log" \
    > "$OUT/registry-$1.log" 2>&1 &
  REGISTRY_PIDS+=($!)
}
start_registry parent 18181
start_registry clone 18281
for env in parent clone; do
  port=$(port_of "$env")
  docker run -d --name "clone-registry-e2e-$env" -p "$port:$port" "$IMAGE" redpanda start \
    --mode dev-container --smp 1 --memory 700M --overprovisioned \
    --kafka-addr "0.0.0.0:$port" --advertise-kafka-addr "localhost:$port" > /dev/null \
    || fail "start the broker of $env"
done
for env in parent clone; do
  wait_for "the broker of $env" 90 rpk "$env" cluster info
  rpk "$env" topic create moved kept out -p 1 > "$OUT/topics-$env.log" 2>&1 || fail "topics of $env"
done
# The topics of the clone hold the same messages, with the ids of its own registry.
for i in 1 2 3; do
  produce parent moved 1 "$i" "m$i"
  produce parent kept 2 "$i" "k$i"
  produce clone moved 101 "$i" "m$i"
done

start_node "$P" parent
PARENT_KAFKA="connector = 'kafka', properties.bootstrap.server = 'localhost:19192'"
"${PSQL[@]}" > "$OUT/parent-ddl.log" 2>&1 <<EOF || { cat "$OUT/parent-ddl.log"; fail "parent setup"; }
create secret moved_password with (backend = 'meta') as 'parent-password';
create connection registry with (type = 'schema_registry', schema.registry = 'http://localhost:18181',
  schema.registry.username = 'parent-user', schema.registry.password = 'parent-password');
create source moved with ($PARENT_KAFKA, topic = 'moved', scan.startup.mode = 'earliest')
  format plain encode avro (schema.registry = 'http://localhost:18181',
    schema.registry.username = 'parent-user', schema.registry.password = secret moved_password);
create materialized view moved_mv as select id, name from moved;
create table moved_table with ($PARENT_KAFKA, topic = 'moved', scan.startup.mode = 'earliest')
  format plain encode avro (connection = registry);
create source kept with ($PARENT_KAFKA, topic = 'kept', scan.startup.mode = 'earliest')
  format plain encode avro (schema.registry = 'http://localhost:18181',
    schema.registry.username = 'parent-user', schema.registry.password = 'parent-password');
create materialized view kept_mv as select id, name from kept;
create table t (id int primary key, name varchar);
create sink out_sink from t with ($PARENT_KAFKA, topic = 'out', primary_key = 'id')
  format upsert encode avro (schema.registry = 'http://localhost:18181',
    schema.registry.username = 'parent-user', schema.registry.password = 'parent-password');
insert into t values (1, 'a');
flush;
EOF
wait_for "the source of the parent" 120 equals "1:m1 2:m2 3:m3" rows moved_mv
wait_for "the table of the parent" 120 equals "1:m1 2:m2 3:m3" rows moved_table
wait_for "the other source of the parent" 120 equals "1:k1 2:k2 3:k3" rows kept_mv
wait_for "the sink of the parent" 120 equals "1 3,1=4,1,a" out_records parent
q flush || fail "flush"
SNAPSHOT=$("$BIN" risectl meta backup-meta --protect-for registry-e2e-clone 2> "$OUT/backup.log" | tail -n 1)
[ -n "$SNAPSHOT" ] || { cat "$OUT/backup.log"; fail "no backup id"; }
stop_node
log "backup $SNAPSHOT taken"
grep -v '^GET ' "$OUT/requests-parent.log" && fail "the parent did more than read its registry"
PARENT_REQUESTS=$(wc -l < "$OUT/requests-parent.log")

# 2. and 3. The restores.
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
restore() {
  # <overrides file> <log>
  "$BIN" risectl meta restore-meta \
    --meta-store-type sqlite --sql-endpoint "$CLONE_DB" --meta-snapshot-id "$SNAPSHOT" \
    --backup-storage-url "fs://$P/state_store" --backup-storage-directory hummock_001/backup \
    --hummock-storage-url "fs://$C/state_store" --hummock-storage-directory hummock_001 \
    --overwrite-hummock-storage-endpoint --overwrite-backup-storage-url "fs://$C/state_store" \
    --overwrite-backup-storage-directory hummock_001/backup \
    --as-clone --clone-base-object-id-floor "$PARENT_SEQ" --clone-base-scan-object-ids \
    --clone-overrides "$1" > "$OUT/$2.log" 2>&1
}
python3 -I - "$OUT" <<'EOF' || fail "write the overrides"
import json, sys
broker = {"properties.bootstrap.server": "localhost:19292"}
registry = {
    "schema.registry": "http://localhost:18281",
    "schema.registry.username": "clone-user",
    "schema.registry.password": "clone-password",
}
def write(name, format_encode):
    source = {**broker, **format_encode}
    overrides = {
        "sources": {"public.moved": source, "public.moved_table": source},
        "sinks": {"public.out_sink": {"properties": broker, **format_encode}},
    }
    with open(f"{sys.argv[1]}/{name}.json", "w") as f:
        json.dump(overrides, f)
write("overrides-without-registry", {})
write("overrides", {"format_encode": registry})
EOF
new_clone
restore "$OUT/overrides-without-registry.json" restore-refused \
  && fail "a restore that leaves redirected objects on the registry of the parent succeeded"
for object in "source public.moved" "source public.moved_table" "sink public.out_sink"; do
  grep -qF "$object: schema.registry = http://localhost:18181 (redirected by properties.bootstrap.server)" \
    "$OUT/restore-refused.log" || { tail -30 "$OUT/restore-refused.log"; fail "$object is not in the refusal"; }
done
grep -q "public.kept" "$OUT/restore-refused.log" && fail "the refusal lists a source that is not redirected"
grep -qE "parent-(user|password)" "$OUT/restore-refused.log" && fail "the refusal shows credentials"
[ -z "$(filled_tables)" ] || fail "the refused restore wrote into the meta store: $(filled_tables)"
[ -z "$(find "$C/state_store" -type f)" ] || fail "the refused restore wrote into the storage"
log "restore without registries refused, nothing written"

new_clone
restore "$OUT/overrides.json" restore || { tail -30 "$OUT/restore.log"; fail "restore as clone"; }
grep "^clone override:" "$OUT/restore.log" | tee -a "$OUT/events.log"
grep -q "clone override: source public.kept .*not redirected; reads the schema registry of the parent (schema.registry = http://localhost:18181)" \
  "$OUT/restore.log" || fail "the report does not name the source that reads the registry of the parent"
grep "^clone override:" "$OUT/restore.log" | grep -E "(parent|clone)-(user|password)" && fail "the report shows credentials"

check_clone() {
  # <step> <key of the new rows> <schema id of `moved`> [extra]
  produce clone moved "$3" "$2" "m$2" "${@:4}"
  produce parent kept 2 "$2" "k$2"
  q "insert into t values ($2, 'c$2')" || fail "insert in the clone ($1)"
  q flush || fail "flush ($1)"
  MOVED="$MOVED $2:m$2"
  KEPT="$KEPT $2:k$2"
  WRITTEN="$WRITTEN 103,$2=104,$2,c$2"
  wait_for "the redirected source ($1)" 120 equals "$MOVED" rows moved_mv
  wait_for "the redirected table ($1)" 120 equals "$MOVED" rows moved_table
  wait_for "the source kept as is ($1)" 120 equals "$KEPT" rows kept_mv
  check_out "$1" "${WRITTEN# }"
  log "clone checked: $1"
}
MOVED="1:m1 2:m2 3:m3"
KEPT="1:k1 2:k2 3:k3"
WRITTEN=
start_node "$C" clone1
check_clone "first start" 4 101
q recover || fail "recover"
wait_for "the recovery" 120 q flush
check_clone "after RECOVER" 5 101
for alter in "materialized view moved_mv" "table moved_table" "source moved" "sink out_sink" "materialized view kept_mv"; do
  q "alter $alter set parallelism = 2" || fail "set the parallelism of $alter"
done
check_clone "after SET PARALLELISM" 6 101
# A schema that only the registry of the clone has.
write_schemas clone 101 evolved || fail "schemas"
q "alter source moved refresh schema" || fail "refresh the source"
q "alter table moved_table refresh schema" || fail "refresh the table"
check_clone "after REFRESH SCHEMA" 7 111 x7
[ "$(q "select extra from moved_table where id = 7")" = x7 ] || fail "the table did not take the schema of the clone"
q "create materialized view moved_extra as select id, extra from moved" || fail "view on the new column"
wait_for "the new column of the source" 120 equals x7 q "select extra from moved_extra where id = 7"
# The definitions no longer name the registry, the secret and the connection of the parent.
for object in "source moved" "table moved_table" "sink out_sink"; do
  definition=$(q "show create $object") || fail "definition of $object"
  case "$definition" in
    *18281*) ;;
    *) fail "the definition of $object does not have the registry of the clone" ;;
  esac
  grep -qiE "18181|parent-|moved_password|connection *=" <<< "$definition" && fail "the definition of $object still names the registry of the parent"
done
q "drop secret moved_password" || fail "the secret of the parent is still used"
q "drop connection registry" || fail "the connection of the parent is still used"
stop_node
start_node "$C" clone2
check_clone "after a restart" 8 111 x8
stop_node

check_out "clone stopped" "${WRITTEN# }"
# Exactly the record of the parent, once: the clone did not even deliver it again.
PARENT_OUT=$(out_records parent)
log "records in the topic of the parent, with their count: $PARENT_OUT"
[ "$PARENT_OUT" = "1 3,1=4,1,a" ] || fail "the clone wrote into the topic of the parent"
grep -v '^GET ' "$OUT/requests-parent.log" "$OUT/requests-clone.log" && fail "a registry received something else than a read"
tail -n "+$((PARENT_REQUESTS + 1))" "$OUT/requests-parent.log" > "$OUT/requests-parent-after-restore.log"
[ -s "$OUT/requests-parent-after-restore.log" ] || fail "the source kept as is did not read the registry of the parent"
grep -vE '^GET /(subjects/kept-value/|schemas/ids/2 )' "$OUT/requests-parent-after-restore.log" \
  && fail "the clone read the registry of the parent for a redirected object"
log "PASSED: $(wc -l < "$OUT/requests-parent-after-restore.log") requests of the clone to the registry of the parent, all for the source kept as is; $(wc -l < "$OUT/requests-clone.log") to its own"

# Temporary: does a recovery repeat a delivered record, or lose one? 8 recoveries right after the
# delivery (before the next checkpoint), then 8 after more checkpoints, on the clone and on the parent
# (an ordinary cluster).
delivered() { out_records "$1" | grep -q "=[0-9]*,$2,d$2\$"; }
recover_rounds() {
  # <environment> <delay before RECOVER> <first key> <schema id of the key> <of the value>
  local env=$1 delay=$2 first=$3 id expected= got repeated i
  for id in $(seq "$first" $((first + 7))); do
    q "insert into t values ($id, 'd$id')" || fail "insert ($env)"
    q flush || fail "flush ($env)"
    for i in $(seq 1 100); do delivered "$env" "$id" && break; done
    delivered "$env" "$id" || fail "DIAG $env: record $id not delivered before the recovery"
    sleep "$delay"
    q recover || fail "recover ($env)"
    wait_for "the recovery ($env)" 120 q flush
    expected="$expected $4,$id=$5,$id,d$id"
  done
  sleep 5
  got=$(out_records "$env" | grep ',d[0-9]*$')
  repeated=$(grep -vc '^1 ' <<< "$got")
  log "DIAG $env, RECOVER $delay s after the delivery: $repeated of 8 records repeated: $(paste -sd';' <<< "$got")"
  [ "$(cut -d' ' -f2- <<< "$got" | grep -E ",($(seq -s'|' "$first" $((first + 7)))),d" | paste -sd' ')" = "${expected# }" ] \
    || fail "DIAG $env: a record is missing or unexpected; expected:$expected"
}
# Checkpoints only on request: the `flush` of a round is the last one before its RECOVER.
start_node "$C" clone-diag
q "alter system set checkpoint_frequency = 1000" || fail "checkpoint_frequency"
recover_rounds clone 0 100 103 104
q "alter system set checkpoint_frequency = 1" || fail "checkpoint_frequency"
recover_rounds clone 3 200 103 104
stop_node
start_node "$P" parent-diag
q "alter system set checkpoint_frequency = 1000" || fail "checkpoint_frequency"
recover_rounds parent 0 100 3 4
q "alter system set checkpoint_frequency = 1" || fail "checkpoint_frequency"
recover_rounds parent 3 200 3 4
stop_node
log "DIAG finished: no record missing"
