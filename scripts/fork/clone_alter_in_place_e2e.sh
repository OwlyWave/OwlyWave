#!/usr/bin/env bash
# End-to-end check of the clone of an environment together with in-place alterations
# (`alter_in_place`).
#
# 1. A parent cluster (single node, local storage) has a simple view read by two decoupled
#    Postgres sinks that write into the database `production`.
# 2. `ALTER VIEW` switches both sinks and hangs after its two barriers, before its catalog commit
#    (`alter_in_place_test_failure`, debug builds). A backup is taken there, and the parent stops.
# 3. The backup is restored as a clone whose overrides send one sink to the database `branch`
#    (with another user, and a password instead of a secret) and pause the sinks that are not listed. The first recovery of the clone finishes the
#    alteration from its persisted intent. Checks: the clone has the new definition; the redirected
#    sink writes the new result, then later changes, into `branch`; the other sink stays paused;
#    `production` receives nothing.
# 4. The parent restarts, finishes the same alteration, and writes into `production`.
# 5. The clone starts again and copies its base layer into its own directory, slowly. While the
#    job runs, a view and a materialized view are altered in place. Checks: right results during
#    the job, after the switch to no-base mode, and after a restart without the parent's directory;
#    the sink planned again by the alteration keeps the overridden target, in its definition too.
#
# The two clusters run one after the other (single nodes use fixed ports).
#
# Usage: clone_alter_in_place_e2e.sh <risingwave debug binary> <new or empty output dir>
# Needs docker, psql and python3. PG_HOST: address of the published Postgres port as seen from
# this machine (default localhost).
set -uo pipefail

BIN=$1
OUT=$2
ROWS=${ROWS:-20000}
PG_HOST=${PG_HOST:-localhost}
PG_PORT=${PG_PORT:-5443}
PG=clone-alter-e2e-pg
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
[ -z "$(ls -A "$OUT")" ] || { echo "the output directory $OUT is not empty" >&2; exit 1; }
P="$OUT/parent"
C="$OUT/clone"
mkdir -p "$P" "$C/meta_store" "$C/state_store"

NODE=
ALTER=
cleanup() {
  [ -n "$ALTER" ] && kill "$ALTER" 2>/dev/null
  [ -n "$NODE" ] && kill -9 "$NODE" 2>/dev/null
  docker logs "$PG" > "$OUT/postgres.log" 2>&1
  docker rm -f "$PG" > /dev/null 2>&1
  true
}

export RW_META_ADDR=http://127.0.0.1:5690
# For the password of the sinks, held as a secret.
export RW_SECRET_STORE_PRIVATE_KEY_HEX=0123456789abcdef0123456789abcdef
PSQL=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q)
log() { echo "$(date +%s) $*" | tee -a "$OUT/events.log"; }
fail() { log "FAILED: $*"; exit 1; }
q() { "${PSQL[@]}" -t -A -c "$1"; }
pg() { psql -X -q -t -A -v ON_ERROR_STOP=1 -d "host=$PG_HOST port=$PG_PORT user=postgres dbname=$1" -c "$2"; }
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
  fail "timeout waiting for $what"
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
# Rows, sum of the keys and sum of the values: of a target, and of the view for a definition.
target() { pg "$1" "select count(*) || ',' || coalesce(sum(id), 0) || ',' || coalesce(sum(c), 0) from $2"; }
expected() { q "select count(*) || ',' || sum(id) || ',' || sum($1)::bigint from t where $2"; }
view() { q "select count(*) || ',' || sum(id) || ',' || sum(c)::bigint from v"; }

# 1. Postgres and the parent.
docker run -d --name "$PG" -p "$PG_PORT:5432" -e POSTGRES_HOST_AUTH_METHOD=trust postgres:15 \
  > /dev/null || fail "start Postgres (is a container $PG left by another run?)"
trap cleanup EXIT
wait_for "Postgres" 60 pg postgres 'select 1'
pg postgres 'create role branch_writer superuser login' || fail "create the user of the branch"
pg postgres 'create database production' || fail "create the production database"
pg production 'create table redirected (id int primary key, c bigint)' || fail "target table"
pg production 'create table paused (id int primary key, c bigint)' || fail "target table"
start_node "$P" parent1
sink_ddl() {
  # <sink> <target table>
  echo "create sink $1 from v with (connector = 'postgres', host = '$PG_HOST', port = '$PG_PORT',
    user = 'postgres', password = secret sink_password, database = 'production', table = '$2', type = 'upsert',
    primary_key = 'id');"
}
"${PSQL[@]}" > "$OUT/parent-ddl.log" 2>&1 <<EOF || { cat "$OUT/parent-ddl.log"; fail "parent setup"; }
create table t (id int primary key, a int);
insert into t select g, g from generate_series(1, $ROWS) g;
flush;
create view v as select id, (a * 2)::bigint as c from t where a > 100;
create materialized view m as select id % 10 as k, sum(a)::bigint as s from t group by id % 10;
create secret sink_password with (backend = 'meta') as 'production-password';
set sink_decouple = true;
$(sink_ddl s_redirected redirected)
$(sink_ddl s_paused paused)
EOF
OLD=$(expected 'a * 2' 'a > 100')
wait_for "the first load of the redirected target" 120 equals "$OLD" target production redirected
wait_for "the first load of the other target" 120 equals "$OLD" target production paused

# 2. The alteration hangs before its catalog commit.
"${PSQL[@]}" > "$OUT/alter-hang.log" 2>&1 <<EOF &
set alter_in_place = true;
set alter_in_place_test_failure = 'hang_before_catalog_commit';
alter view v as select id, (a * 3)::bigint as c from t where a > 50;
EOF
ALTER=$!
wait_for "the alteration to hang before its catalog commit" 180 \
  grep -q "simulated hang before the catalog commit of a switch-over" "$OUT/parent1.log"
SNAPSHOT=$("$BIN" risectl meta backup-meta --protect-for alter-e2e-clone 2> "$OUT/backup.log" | tail -n 1)
[ -n "$SNAPSHOT" ] || { cat "$OUT/backup.log"; fail "no backup id"; }
kill -0 "$ALTER" 2>/dev/null || { cat "$OUT/alter-hang.log"; fail "the alteration ended"; }
log "backup $SNAPSHOT taken during the alteration"
stop_node
kill "$ALTER" 2>/dev/null
wait "$ALTER" 2>/dev/null
ALTER=
pg postgres 'create database branch template production' || fail "create the branch"
BRANCH_PAUSED=$(target branch paused)
# From here, records every change that the production targets receive.
pg production 'create table audit (n serial, target text)' || fail "audit table"
pg production "create function audit() returns trigger language plpgsql as
  'begin insert into audit (target) values (TG_TABLE_NAME); return null; end'" || fail "audit function"
for table in redirected paused; do
  pg production "create trigger audit after insert or update or delete on $table
    for each row execute function audit()" || fail "audit trigger"
done

# 3. The clone.
CLONE_DB="$C/meta_store/single_node.db"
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
cat > "$OUT/overrides.json" <<'EOF'
{"sinks": {"public.s_redirected": {"properties": {"database": "branch", "user": "branch_writer", "password": "branch-password"}}}, "pause_unlisted_sinks": true}
EOF
PARENT_SEQ=$(python3 -I -c '
import sqlite3, sys
print(sqlite3.connect(sys.argv[1]).execute("select seq from hummock_sequence where name = ?", ("sstable_object",)).fetchone()[0])
' "$P/meta_store/single_node.db")
"$BIN" risectl meta restore-meta \
  --meta-store-type sqlite --sql-endpoint "$CLONE_DB" --meta-snapshot-id "$SNAPSHOT" \
  --backup-storage-url "fs://$P/state_store" --backup-storage-directory hummock_001/backup \
  --hummock-storage-url "fs://$C/state_store" --hummock-storage-directory hummock_001 \
  --overwrite-hummock-storage-endpoint --overwrite-backup-storage-url "fs://$C/state_store" \
  --overwrite-backup-storage-directory hummock_001/backup \
  --as-clone --clone-base-object-id-floor "$PARENT_SEQ" --clone-base-scan-object-ids \
  --clone-overrides "$OUT/overrides.json" --validate-integrity \
  > "$OUT/restore.log" 2>&1 || { tail -30 "$OUT/restore.log"; fail "restore as clone"; }
start_node "$C" clone1
grep -q "resolve the switch-over of an in-place alteration interrupted by a" "$OUT/clone1.log" \
  || fail "the clone found no alteration in progress: the backup was not taken where expected"
NEW=$(expected 'a * 3' 'a > 50')
[ "$(view)" = "$NEW" ] || fail "the clone does not have the new definition of the view"
wait_for "the new result in the branch" 180 equals "$NEW" target branch redirected
q "insert into t select g, g from generate_series($ROWS + 1, $ROWS + 500) g" || fail "write in the clone"
q "flush" || fail "flush"
NEW_CLONE=$(expected 'a * 3' 'a > 50')
wait_for "the writes of the clone in the branch" 120 equals "$NEW_CLONE" target branch redirected
[ "$(q "select string_agg(s.name || '=' || r.rate_limit, ',' order by s.name) from rw_rate_limit r join rw_sinks s on r.table_id::int = s.id::int")" = "s_paused=0" ] \
  || fail "the sink that is not listed is not paused"
sleep 10
[ "$(pg production 'select count(*) from audit')" = 0 ] || fail "the clone wrote into production"
[ "$(target branch paused)" = "$BRANCH_PAUSED" ] || fail "the paused sink wrote into the branch"
stop_node
log "clone checked after an alteration in progress: $NEW_CLONE in the branch, nothing in production"

# 4. The parent finishes the same alteration.
start_node "$P" parent2
[ "$(view)" = "$NEW" ] || fail "the parent does not have the new definition of the view"
wait_for "the new result in production" 180 equals "$NEW" target production redirected
wait_for "the new result in the other target" 180 equals "$NEW" target production paused
[ "$(target branch redirected)" = "$NEW_CLONE" ] || fail "the parent wrote into the branch"
stop_node
log "parent checked: $NEW in production"
pg production 'delete from audit' || fail "empty the audit"

# 5. Alterations during the repatriation of the clone.
field() { grep -oE "$1: [0-9a-z]+" "$2" | head -n 1 | sed 's/.*: //'; }
state() { q "select state || ',' || has_base_layer from rw_catalog.rw_clone_base_repatriation_status"; }
start_node "$C" clone2
"$BIN" risectl hummock repatriate-clone-base --dry-run > "$OUT/repatriate-dry-run.log" 2>&1 \
  || { cat "$OUT/repatriate-dry-run.log"; fail "repatriation dry run"; }
TOTAL_BYTES=$(field total_bytes "$OUT/repatriate-dry-run.log")
[ "${TOTAL_BYTES:-0}" -gt 0 ] || { cat "$OUT/repatriate-dry-run.log"; fail "nothing to repatriate"; }
# Slow enough to outlast the alterations (about 10 minutes); resumed at full speed afterwards.
"$BIN" risectl hummock repatriate-clone-base --background --concurrency 1 \
  --max-bytes-per-second $((TOTAL_BYTES / 600 + 1)) > "$OUT/repatriate-start.log" 2>&1 \
  || { cat "$OUT/repatriate-start.log"; fail "start the repatriation job"; }
wait_for "the repatriation job" 60 equals running,true state
"${PSQL[@]}" > "$OUT/alter-clone.log" 2>&1 <<EOF || { cat "$OUT/alter-clone.log"; fail "alteration in the clone"; }
set alter_in_place = true;
alter view v as select id, (a * 5)::bigint as c from t where a > 70;
alter materialized view m as select id % 10 as k, sum(a)::bigint as s from t where a > 200 group by id % 10;
EOF
[ "$(state)" = running,true ] || fail "the repatriation ended before the alterations: $(state)"
check_clone() {
  # <when>
  local of_view of_mv definition option
  of_view=$(expected 'a * 5' 'a > 70')
  of_mv=$(q "select count(distinct id % 10) || ',' || sum(a)::bigint from t where a > 200")
  [ "$(view)" = "$of_view" ] || fail "wrong view $1"
  [ "$(q "select count(*) || ',' || sum(s)::bigint from m")" = "$of_mv" ] || fail "wrong materialized view $1"
  wait_for "the result of the view in the branch $1" 120 equals "$of_view" target branch redirected
  [ "$(target branch paused)" = "$BRANCH_PAUSED" ] || fail "the paused sink wrote into the branch $1"
  [ "$(pg production 'select count(*) from audit')" = 0 ] || fail "the clone wrote into production $1"
  # The definition from which the next alteration plans the sink: each overridden option once.
  definition=$(q "select definition from rw_sinks where name = 's_redirected'" | tr -d '"')
  for option in "database = 'branch'" "user = 'branch_writer'" "password = 'branch-password'"; do
    grep -qF "$option" <<< "$definition" || fail "no $option in the definition of the sink $1: $definition"
    [ "$(grep -oE "\b${option%% *} = " <<< "$definition" | wc -l)" = 1 ] \
      || fail "option ${option%% *} duplicated in the definition of the sink $1: $definition"
  done
}
check_clone "during the repatriation"
q "insert into t select g, g from generate_series($ROWS + 501, $ROWS + 1000) g" || fail "write in the clone"
q "flush" || fail "flush"
check_clone "after writes during the repatriation"
# The altered jobs recover from both layers, then the copy resumes.
stop_node
start_node "$C" clone3
check_clone "after a restart with the base layer"
"$BIN" risectl hummock repatriate-clone-base --background --concurrency 4 > "$OUT/repatriate-resume.log" 2>&1 \
  || { cat "$OUT/repatriate-resume.log"; fail "resume the repatriation"; }
"$BIN" risectl hummock clone-base-repatriation-status --wait > "$OUT/repatriate.log" 2>&1 \
  || { cat "$OUT/repatriate.log"; fail "repatriation"; }
"$BIN" risectl hummock detach-clone-base > "$OUT/detach.log" 2>&1 || { cat "$OUT/detach.log"; fail "detach"; }
stop_node
# Out of reach of the clone.
mv "$P" "$OUT/parent-moved" || fail "move the directory of the parent"
start_node "$C" clone4
grep -q "from the clone base layer" "$OUT/clone4.log" && fail "the clone still has a base layer"
q "delete from t where id % 3 = 0" || fail "write in the detached clone"
q "flush" || fail "flush"
check_clone "without the parent"
[ "$(pg production 'select count(*) from audit')" = 0 ] || fail "the clone wrote into production"
log "PASSED: backup $SNAPSHOT, view altered in the backup and during the repatriation"
