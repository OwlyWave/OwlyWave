#!/usr/bin/env bash
# End-to-end check of the clone of an environment: the cut on production
# (scripts/fork/clone_cut.py), then the clone tool (scripts/fork/clone_env.py) in follower mode.
#
# Production: a Postgres (container, WAL archived) and a RisingWave cluster with a native
# Postgres CDC source, an MV, a read sink (upsert into the production database) and a fact sink.
# A writer commits one row per transaction during the whole test.
#
# The Neon branch at the cut L is simulated by a point-in-time recovery: a base backup of the
# production Postgres taken before the cut, replayed in a second container up to L
# (`recovery_target_lsn = L`, not inclusive) and promoted. Like a Neon branch, it holds exactly
# the WAL before L, has the publications of production and no replication slot, and its WAL goes
# on after L. The test never calls Neon.
#
# The meta node of the clone restores the backup itself on its empty meta store (bootstrap mode,
# `--bootstrap-restore-*`), then starts. A meta node alone checks the restore-only mode, the exit
# codes and the completion marker on a second meta store.
#
# Checks:
# - the clone restore refuses overrides that leave a Postgres CDC source on production (risectl
#   and bootstrap, exit code 78, meta store left empty and restorable);
# - bootstrap: restore-only exits 0 and is idempotent; a meta node refuses to start on a restore
#   in progress, or to bootstrap on a filled meta store without completed restore (exit code 78);
#   the clone reports its restore in `rw_catalog.rw_clone_bootstrap_status`, without secrets;
# - the restored clone holds exactly the transactions committed before L (same rows as the branch
#   before it follows production), its CDC source holds on the slot `rw_clone` of the branch;
# - the cut carries deadlines (`--deadline-seconds`): production keeps none after the thaw, and the
#   clone inherits none, so it still holds at the cut once they passed;
# - after `finish --follow`: the clone receives the production writes after L through the branch
#   (exactly once), and the writes made directly on the branch; its read sink writes into the
#   branch; its fact sink stays paused and nothing of the clone reaches production;
# - production is unaffected: its sinks are resumed, its source keeps the slot `rw_prod` and
#   ingests every write, its read table only has its own results.
#
# Both clusters run at the same time (`risingwave standalone` with distinct ports). With
# SEQUENTIAL=1 production is stopped before the clone starts and restarted for the final checks
# (for machines that cannot run two clusters).
#
# Usage: clone_env_e2e.sh <risingwave binary> <output dir>
# Needs docker, psql and python3. PG_HOST: address of the published Postgres ports as seen from
# this machine (default localhost).
set -uo pipefail

BIN=$1
OUT=$2
ROWS=${ROWS:-4000}
PG_HOST=${PG_HOST:-localhost}
PROD_PG_PORT=${PROD_PG_PORT:-5441}
BRANCH_PG_PORT=${BRANCH_PG_PORT:-5442}
SEQUENTIAL=${SEQUENTIAL:-0}
# The deadline of the pauses and the fence of the cut: long enough for the cut, short enough to
# pass while the clone still holds at the cut (it must not inherit them).
CUT_DEADLINE_SECONDS=${CUT_DEADLINE_SECONDS:-120}
HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
P="$OUT/prod"
C="$OUT/clone"
rm -rf "$P" "$C" "$OUT"/*.json "$OUT"/*.log
# The meta stores of the refused restore and of the restore-only checks.
rm -rf "${OUT:?}/refused" "${OUT:?}/bootstrap-only"
mkdir -p "$P" "$C"
NET=clone-e2e-net
VOL=clone-e2e-share
PROD_PG=clone-e2e-prod
BRANCH_PG=clone-e2e-branch

PROD_NODE=
CLONE_NODE=
cleanup() {
  [ -n "$PROD_NODE" ] && kill -9 "$PROD_NODE" 2>/dev/null
  [ -n "$CLONE_NODE" ] && kill -9 "$CLONE_NODE" 2>/dev/null
  [ -n "${WRITER:-}" ] && kill "$WRITER" 2>/dev/null
  docker logs "$PROD_PG" > "$OUT/prod-pg.log" 2>&1
  docker logs "$BRANCH_PG" > "$OUT/branch-pg.log" 2>&1
  docker rm -f "$PROD_PG" "$BRANCH_PG" > /dev/null 2>&1
  docker volume rm "$VOL" > /dev/null 2>&1
  docker network rm "$NET" > /dev/null 2>&1
  true
}
trap cleanup EXIT

log() { echo "$(date +%s) $*" | tee -a "$OUT/events.log"; }
fail() { log "FAILED: $*"; exit 1; }
PROD_DSN="host=$PG_HOST port=$PROD_PG_PORT user=postgres dbname=app"
# The branch accepts any password (trust): this one must never appear in the outputs of the tools.
BRANCH_SECRET=clone-e2e-branch-secret
BRANCH_DSN="host=$PG_HOST port=$BRANCH_PG_PORT user=postgres password=$BRANCH_SECRET dbname=app"
prod_pg() { psql -X -q -t -A -v ON_ERROR_STOP=1 -d "$PROD_DSN" -c "$1"; }
branch_pg() { psql -X -q -t -A -v ON_ERROR_STOP=1 -d "$BRANCH_DSN" -c "$1"; }
rw() {
  # <frontend port> <sql>
  psql -X -q -t -A -v ON_ERROR_STOP=1 -h localhost -p "$1" -U root -d dev -c "$2"
}
prod_rw() { rw 4566 "$1"; }
clone_rw() { rw 4666 "$1"; }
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

meta_store_opts() {
  # <store dir>: meta store and storage options of a meta node
  echo "--backend sqlite --sql-endpoint $1/meta_store/single_node.db \
    --state-store hummock+fs://$1/state_store --data-directory hummock_001 \
    --backup-storage-url fs://$1/state_store --backup-storage-directory hummock_001/backup"
}
start_cluster() {
  # <store dir> <port offset> <log name> [extra meta options]: prints the pid
  local dir=$1 o=$2 name=$3 extra=${4:-}
  mkdir -p "$dir/meta_store" "$dir/state_store"
  local meta="127.0.0.1:$((5690 + o))"
  "$BIN" standalone \
    --prometheus-listener-addr "127.0.0.1:$((1250 + o))" \
    --meta-opts="--listen-addr $meta --advertise-addr $meta \
      --dashboard-host 127.0.0.1:$((5691 + o)) $(meta_store_opts "$dir") $extra" \
    --compute-opts="--listen-addr 127.0.0.1:$((5688 + o)) --advertise-addr 127.0.0.1:$((5688 + o)) \
      --meta-address http://$meta --role both --parallelism 2 \
      --total-memory-bytes 3221225472" \
    --frontend-opts="--listen-addr 0.0.0.0:$((4566 + o)) --advertise-addr 127.0.0.1:$((4566 + o)) \
      --meta-addr http://$meta --health-check-listener-addr 127.0.0.1:$((6786 + o)) \
      --webhook-listen-addr 127.0.0.1:$((4560 + o)) --frontend-total-memory-bytes 1073741824" \
    --compactor-opts="--listen-addr 127.0.0.1:$((6660 + o)) --advertise-addr 127.0.0.1:$((6660 + o)) \
      --meta-address http://$meta --compactor-total-memory-bytes 1073741824" \
    > "$OUT/$name.log" 2>&1 &
  echo $!
}
wait_cluster() {
  # <frontend port> <pid> <log name>
  for _ in $(seq 1 180); do
    rw "$1" 'select 1' > /dev/null 2>&1 && return 0
    kill -0 "$2" 2>/dev/null || break
    sleep 1
  done
  tail -50 "$OUT/$3.log" >&2
  fail "cluster $3 did not start"
}
stop_cluster() {
  kill "$1" 2>/dev/null
  for _ in $(seq 1 60); do kill -0 "$1" 2>/dev/null || break; sleep 1; done
  kill -9 "$1" 2>/dev/null
  wait "$1" 2>/dev/null
}

# 1. Production Postgres, its WAL archived into a volume shared with the branch.
docker rm -f "$PROD_PG" "$BRANCH_PG" > /dev/null 2>&1
docker volume rm "$VOL" > /dev/null 2>&1
docker network rm "$NET" > /dev/null 2>&1
docker network create "$NET" > /dev/null || fail "docker network"
docker volume create "$VOL" > /dev/null || fail "docker volume"
docker run --rm -v "$VOL:/share" postgres:15 sh -c 'mkdir -p /share/wal && chown -R postgres /share' \
  || fail "prepare the volume"
docker run -d --name "$PROD_PG" --network "$NET" --network-alias prodpg -p "$PROD_PG_PORT:5432" \
  -v "$VOL:/share" -e POSTGRES_HOST_AUTH_METHOD=trust postgres:15 \
  -c wal_level=logical -c max_replication_slots=20 -c max_wal_senders=20 \
  -c archive_mode=on -c "archive_command=test ! -f /share/wal/%f && cp %p /share/wal/%f" \
  > /dev/null || fail "start the production Postgres"
wait_for "the production Postgres" 60 psql -X -d "host=$PG_HOST port=$PROD_PG_PORT user=postgres dbname=postgres" -c 'select 1'
psql -X -q -d "host=$PG_HOST port=$PROD_PG_PORT user=postgres dbname=postgres" -c 'create database app' \
  || fail "create database"
prod_pg "
CREATE TABLE events (id int PRIMARY KEY, v int);
CREATE TABLE notes (id int PRIMARY KEY, txt text);
CREATE TABLE read_counts (name text PRIMARY KEY, cnt bigint, total bigint);
CREATE TABLE fact_notes (id int PRIMARY KEY, txt text);
INSERT INTO notes SELECT g, 'prod-' || g FROM generate_series(1, 5) g;
CREATE PUBLICATION rw_pub FOR TABLE events, notes;
CREATE PROCEDURE writer(first int, n int) LANGUAGE plpgsql AS
  'BEGIN FOR i IN first..first + n - 1 LOOP INSERT INTO events VALUES (i, i % 7); COMMIT; PERFORM pg_sleep(0.01); END LOOP; END';
" > /dev/null || fail "production schema"

# The publication of the follower mode exists before the cut. `notes` is written on the branch
# too, so it does not follow production.
python3 "$HERE/clone_env.py" prepare-feed --state "$OUT/clone.json" --prod-dsn "$PROD_DSN" \
  --exclude-tables public.read_counts,public.fact_notes,public.notes > "$OUT/prepare-feed.log" 2>&1 \
  || { cat "$OUT/prepare-feed.log"; fail "prepare-feed"; }
[ "$(prod_pg "select string_agg(tablename, ',' order by tablename) from pg_publication_tables where pubname = 'clone_feed'")" = events ] \
  || fail "the feed publication must hold only events"

# Base backup for the branch, before the cut.
docker exec -u postgres "$PROD_PG" pg_basebackup -D /share/base -X stream -c fast \
  > "$OUT/basebackup.log" 2>&1 || { cat "$OUT/basebackup.log"; fail "base backup"; }

# 2. Production RisingWave.
PROD_NODE=$(start_cluster "$P" 0 prod1)
wait_cluster 4566 "$PROD_NODE" prod1
prod_rw "
create source pg_src with (
    connector = 'postgres-cdc', hostname = '$PG_HOST', port = '$PROD_PG_PORT',
    username = 'postgres', password = '', database.name = 'app', schema.name = 'public',
    publication.name = 'rw_pub', publication.create.enable = 'false', slot.name = 'rw_prod',
    cdc.engine = 'native');
create table events_rw (*) from pg_src table 'public.events';
create table notes_rw (*) from pg_src table 'public.notes';
create materialized view counts as
  select 'events' as name, count(*) as cnt, sum(v)::bigint as total from events_rw
  union all
  select 'notes' as name, count(*) as cnt, sum(id)::bigint as total from notes_rw;
set sink_decouple = true;
create sink read_sink from counts with (
    connector = 'postgres', host = '$PG_HOST', port = '$PROD_PG_PORT', user = 'postgres',
    password = '', database = 'app', table = 'read_counts', type = 'upsert', primary_key = 'name');
create sink fact_sink from notes_rw with (
    connector = 'postgres', host = '$PG_HOST', port = '$PROD_PG_PORT', user = 'postgres',
    password = '', database = 'app', table = 'fact_notes', type = 'upsert', primary_key = 'id');
" > "$OUT/prod-ddl.log" 2>&1 || { cat "$OUT/prod-ddl.log"; fail "production objects"; }
wait_for "the production fact sink" 120 equals 5 prod_pg "select count(*) from fact_notes"

# 3. Writes, and the cut in the middle of them.
psql -X -q -d "$PROD_DSN" -c "CALL writer(1, $ROWS)" > "$OUT/writer.log" 2>&1 &
WRITER=$!
wait_for "the first events in production" 120 equals t prod_rw "select count(*) > 200 from events_rw"
RW_META_ADDR=http://127.0.0.1:5690 python3 "$HERE/clone_cut.py" cut --state "$OUT/cut.json" \
  --sinks read_sink --sources pg_src --create-slot-dsn "$PROD_DSN" --slot-name clone_feed \
  --deadline-seconds "$CUT_DEADLINE_SECONDS" --clone-name e2e-clone \
  --risectl "$BIN risectl" > "$OUT/cut.log" 2>&1 || { cat "$OUT/cut.log"; fail "cut"; }
CUT_LSN=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["cut_lsn"])' "$OUT/cut.json")
CUT_BACKUP=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["backup_id"])' "$OUT/cut.json")
log "cut at $CUT_LSN, backup $CUT_BACKUP"
# The cut protected its backup for the clone: production refuses to delete it.
[ "$(prod_rw "select array_to_string(protected_by, ',') from rw_catalog.rw_meta_snapshot where meta_snapshot_id = $CUT_BACKUP")" = e2e-clone ] \
  || fail "the backup of the cut is not protected for the clone"
prod_rw "delete meta snapshots $CUT_BACKUP" > "$OUT/delete-cut-backup.log" 2>&1 \
  && fail "production deleted the protected backup of the cut"
grep -q "protected by: e2e-clone" "$OUT/delete-cut-backup.log" \
  || { cat "$OUT/delete-cut-backup.log"; fail "unexpected error of the refused deletion"; }
# Production is thawed: no rate limit left on its sinks.
[ "$(prod_rw "select count(*) from rw_rate_limit where node_name = 'SINK'")" = 0 ] \
  || fail "production sinks still rate limited after the cut"
# The thaw removed the deadlines of the cut: nothing of production expires later.
[ "$(prod_rw "select count(*) from rw_catalog.rw_sink_pause_status where rate_limit_deadline is not null")" = 0 ] \
  || fail "a pause of production keeps the deadline of the cut"
[ "$(prod_rw "select count(*) from rw_catalog.rw_cdc_fence_status where fence_lsn is not null or fence_deadline is not null")" = 0 ] \
  || fail "a fence of production remains after the cut: $(prod_rw "select * from rw_catalog.rw_cdc_fence_status")"
PROD_SLOT_PID=$(prod_pg "select active_pid from pg_replication_slots where slot_name = 'rw_prod'")

# 4. The branch: point-in-time recovery of the base backup up to L.
prod_pg "select pg_switch_wal()" > /dev/null
SEGMENT=$(prod_pg "select pg_walfile_name('$CUT_LSN')")
wait_for "the archive of $SEGMENT" 120 docker exec "$PROD_PG" test -f "/share/wal/$SEGMENT"
docker exec -u postgres "$PROD_PG" sh -c "cp -a /share/base /share/branch && touch /share/branch/recovery.signal && cat >> /share/branch/postgresql.auto.conf <<EOF
restore_command = 'cp /share/wal/%f %p'
recovery_target_lsn = '$CUT_LSN'
recovery_target_inclusive = off
recovery_target_action = 'promote'
EOF" || fail "prepare the branch"
docker run -d --name "$BRANCH_PG" --network "$NET" -p "$BRANCH_PG_PORT:5432" -v "$VOL:/share" \
  -e PGDATA=/share/branch postgres:15 \
  -c wal_level=logical -c max_replication_slots=20 -c max_wal_senders=20 -c archive_mode=off \
  > /dev/null || fail "start the branch"
wait_for "the promotion of the branch" 120 equals f branch_pg "select pg_is_in_recovery()"
[ "$(branch_pg "select count(*) from pg_replication_slots")" = 0 ] || fail "the branch has slots"
BRANCH_EVENTS=$(branch_pg "select count(*) || ',' || coalesce(max(id), 0) from events")
log "branch promoted: events (count,max) = $BRANCH_EVENTS"

# 5. Clone tool: slot of the branch, then writes made directly on the branch.
python3 "$HERE/clone_env.py" branch --state "$OUT/clone.json" --cut-state "$OUT/cut.json" \
  --branch-dsn "$BRANCH_DSN" > "$OUT/branch.log" 2>&1 || { cat "$OUT/branch.log"; fail "branch"; }
# Production cannot be taken for a branch.
python3 "$HERE/clone_env.py" branch --state "$OUT/clone-wrong.json" --cut-state "$OUT/cut.json" \
  --branch-dsn "$PROD_DSN" > "$OUT/branch-wrong.log" 2>&1 && fail "production accepted as a branch"
grep -q "it is the production database" "$OUT/branch-wrong.log" || { cat "$OUT/branch-wrong.log"; fail "unexpected error for production as a branch"; }
branch_pg "insert into notes select g, 'branch-' || g from generate_series(101, 110) g" > /dev/null \
  || fail "write on the branch"

# 6. Restore as a clone, with the overrides.
mkdir -p "$C/meta_store" "$C/state_store"
new_meta_store() {
  "$BIN" risectl meta create-meta-store-schema --meta-store-type sqlite --sql-endpoint "$1" \
    > "$OUT/create-schema.log" 2>&1 || fail "create meta store schema"
  python3 -I - "$1" <<'EOF' || fail "empty the meta store"
import sqlite3, sys
con = sqlite3.connect(sys.argv[1])
con.execute("PRAGMA foreign_keys = OFF")
for (name,) in con.execute("select name from sqlite_master where type = 'table' and name not like 'sqlite_%'").fetchall():
    con.execute(f'delete from "{name}"')
con.commit()
EOF
}
BACKUP_ID=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["backup_id"])' "$OUT/cut.json")
restore_args() {
  # <meta store> <own dir>
  echo "--meta-store-type sqlite --sql-endpoint $1 \
    --backup-storage-url fs://$P/state_store --backup-storage-directory hummock_001/backup \
    --hummock-storage-url fs://$2/state_store --hummock-storage-directory hummock_001 \
    --overwrite-hummock-storage-endpoint --overwrite-backup-storage-url fs://$2/state_store \
    --overwrite-backup-storage-directory hummock_001/backup"
}
# A CDC source and two sinks without a decision: refused, and nothing is written.
mkdir -p "$OUT/refused/meta_store" "$OUT/refused/state_store"
new_meta_store "$OUT/refused/meta_store/single_node.db"
echo '{"keep_unlisted_sources": true}' > "$OUT/refused-overrides.json"
# shellcheck disable=SC2046
"$BIN" risectl meta restore-meta $(restore_args "$OUT/refused/meta_store/single_node.db" "$OUT/refused") \
  --meta-snapshot-id "$BACKUP_ID" --as-clone --clone-overrides "$OUT/refused-overrides.json" \
  > "$OUT/restore-refused.log" 2>&1 && fail "a restore leaving the CDC source on production succeeded"
for object in "source public.pg_src (postgres-cdc" "sink public.read_sink (postgres" "sink public.fact_sink (postgres"; do
  grep -qF "$object" "$OUT/restore-refused.log" \
    || { tail -20 "$OUT/restore-refused.log"; fail "$object is not in the refusal"; }
done
[ -z "$(find "$OUT/refused/state_store" -type f)" ] || fail "the refused restore wrote into the storage"

# The template of the clone tool lists the same objects, and decides nothing.
python3 "$HERE/clone_env.py" template --cut-state "$OUT/cut.json" --risectl "$BIN risectl" \
  --restore-args "$(restore_args "$OUT/refused/meta_store/single_node.db" "$OUT/refused")" \
  > "$OUT/template.json" 2> "$OUT/template.log" || { cat "$OUT/template.log"; fail "template"; }
python3 -I - "$OUT/template.json" <<'EOF' || { cat "$OUT/template.json"; fail "unexpected template"; }
import json, sys
template = json.load(open(sys.argv[1]))
assert template["sources"] == {"public.pg_src": ""}, template
assert template["sinks"] == {"public.fact_sink": "", "public.read_sink": ""}, template
assert "slot.name = rw_prod" in template["objects_of_the_parent"]["source public.pg_src"], template
EOF

cat > "$OUT/sink-policies.json" <<'EOF'
{"default": "disable", "sinks": {"public.read_sink": {"policy": "redirect"}, "public.fact_sink": {"policy": "disable"}}}
EOF
# The clone tool writes the overrides; the meta node of the clone restores the backup itself.
OVERRIDES="$OUT/clone-overrides.json"
python3 "$HERE/clone_env.py" restore --state "$OUT/clone.json" --cut-state "$OUT/cut.json" \
  --branch-dsn "$BRANCH_DSN" --sink-policies "$OUT/sink-policies.json" --overrides-file "$OVERRIDES" \
  > "$OUT/restore.log" 2>&1 || { cat "$OUT/restore.log"; fail "restore"; }
grep -q "overrides written for the bootstrap of the meta node" "$OUT/restore.log" \
  || { cat "$OUT/restore.log"; fail "no overrides file for the bootstrap"; }
FLOOR=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["object_id_floor"])' "$OUT/cut.json")
boot_opts() {
  # <overrides file>: the restore parameters of the bootstrap of a meta node
  echo "--bootstrap-restore-backup-id $BACKUP_ID \
    --bootstrap-restore-backup-storage-url fs://$P/state_store \
    --bootstrap-restore-backup-storage-directory hummock_001/backup \
    --bootstrap-restore-object-id-floor $FLOOR --bootstrap-restore-clone-overrides $1 \
    --bootstrap-restore-validate-integrity"
}
meta_node() {
  # <store dir> <log name> [options...]: runs a meta node alone, returns its exit code
  local dir=$1 name=$2
  shift 2
  mkdir -p "$dir/meta_store" "$dir/state_store"
  # shellcheck disable=SC2046
  timeout 300 "$BIN" meta-node --listen-addr 127.0.0.1:5990 --advertise-addr 127.0.0.1:5990 \
    $(meta_store_opts "$dir") "$@" > "$OUT/$name.log" 2>&1
}
result_line() {
  # <log name>: the JSON result line of the bootstrap
  grep -F '"event":"meta_bootstrap"' "$OUT/$1.log" | grep '^{' | tail -1
}
sqlite_query() {
  # <store dir> <sql>
  python3 -I -c '
import sqlite3, sys
con = sqlite3.connect(sys.argv[1])
for row in con.execute(sys.argv[2]).fetchall():
    print("|".join(str(v) for v in row))
con.commit()
' "$1/meta_store/single_node.db" "$2"
}

# Bootstrap, restore only (a meta node of the parent's version before the cluster starts).
B="$OUT/bootstrap-only"
# Overrides that leave the CDC source on production: refused, definitive, meta store left empty.
# shellcheck disable=SC2046
meta_node "$B" boot-refused $(boot_opts "$OUT/refused-overrides.json") --bootstrap-restore-only
CODE=$?
[ "$CODE" = 78 ] || { tail -20 "$OUT/boot-refused.log"; fail "refused bootstrap: exit code $CODE, expected 78"; }
result_line boot-refused | grep -q '"meta_store":"empty".*source public.pg_src (postgres-cdc' \
  || { tail -20 "$OUT/boot-refused.log"; fail "unexpected result line of the refused bootstrap"; }
# The same meta store is restored on the next attempt, and restoring again is a no-op.
# shellcheck disable=SC2046
meta_node "$B" boot-only $(boot_opts "$OVERRIDES") --bootstrap-restore-only
CODE=$?
[ "$CODE" = 0 ] || { tail -30 "$OUT/boot-only.log"; fail "restore-only: exit code $CODE"; }
result_line boot-only | grep -q '"outcome":"restored"' || fail "restore-only did not restore"
grep -q "clone override: source public.pg_src" "$OUT/boot-only.log" || fail "no override of the source in the bootstrap"
# shellcheck disable=SC2046
meta_node "$B" boot-again $(boot_opts "$OVERRIDES") --bootstrap-restore-only
CODE=$?
[ "$CODE" = 0 ] || { tail -30 "$OUT/boot-again.log"; fail "second restore-only: exit code $CODE"; }
result_line boot-again | grep -q '"outcome":"already_restored"' || fail "the second restore-only restored again"
[ "$(sqlite_query "$B" "select value from system_parameter where name = 'state_store'")" = "hummock+fs://$B/state_store" ] \
  || fail "the bootstrap did not move the clone to its own storage"
# A restore in progress never starts, with or without restore parameters.
sqlite_query "$B" "update system_parameter set value = replace(value, '\"complete\"', '\"in_progress\"') where name = 'restore_status'" \
  || fail "mark the restore in progress"
meta_node "$B" boot-in-progress
CODE=$?
[ "$CODE" = 78 ] || { tail -20 "$OUT/boot-in-progress.log"; fail "start on a restore in progress: exit code $CODE"; }
result_line boot-in-progress | grep -q '"meta_store":"half_written"' || fail "unexpected result line on a restore in progress"
# A filled meta store without completed restore is never restored into.
sqlite_query "$B" "delete from system_parameter where name = 'restore_status'" || fail "drop the marker"
# shellcheck disable=SC2046
meta_node "$B" boot-filled $(boot_opts "$OVERRIDES") --bootstrap-restore-only
CODE=$?
[ "$CODE" = 78 ] || { tail -20 "$OUT/boot-filled.log"; fail "bootstrap on a filled meta store: exit code $CODE"; }
result_line boot-filled | grep -q '"meta_store":"filled"' || fail "unexpected result line on a filled meta store"
log "bootstrap restore-only checks passed"

if [ "$SEQUENTIAL" = 1 ]; then
  stop_cluster "$PROD_NODE"
  PROD_NODE=
  log "production RisingWave stopped (sequential mode)"
fi

# 7. The clone restores the backup on its empty meta store, then starts: it holds at the cut on
# the slot of the branch.
CLONE_NODE=$(start_cluster "$C" 100 clone1 "$(boot_opts "$OVERRIDES")")
wait_cluster 4666 "$CLONE_NODE" clone1
rm -f "$OVERRIDES"
result_line clone1 | grep -q '"outcome":"restored"' || fail "the clone did not restore its meta store"
grep -q "clone override: source public.pg_src" "$OUT/clone1.log" || fail "no override of the source"
grep -q "clone override: sink public.fact_sink (id [0-9]*): SINK_RATE_LIMIT = 0" "$OUT/clone1.log" \
  || fail "the fact sink is not paused by the restore"
[ "$(clone_rw "select backup_id || ',' || state || ',' || as_clone from rw_catalog.rw_clone_bootstrap_status")" = "$BACKUP_ID,complete,true" ] \
  || fail "unexpected bootstrap status: $(clone_rw "select * from rw_catalog.rw_clone_bootstrap_status")"
[ "$(clone_rw "select count(*) from rw_catalog.rw_clone_bootstrap_status s, jsonb_array_elements(s.overrides) o where o->>'object_type' = 'source' and o->>'name' = 'public.pg_src'")" = 1 ] \
  || fail "the bootstrap status does not list the override of the source"
{ clone_rw "select overrides::varchar from rw_catalog.rw_clone_bootstrap_status"; clone_rw "show parameters"; } \
  | grep -q "$BRANCH_SECRET" && fail "the bootstrap status shows the password of the branch"
wait_for "the clone source on the branch slot" 180 equals t branch_pg "select active from pg_replication_slots where slot_name = 'rw_clone'"
wait_for "the recovery of the clone" 180 clone_rw "select count(*) from events_rw"
sleep 5
CLONE_EVENTS=$(clone_rw "select count(*) || ',' || coalesce(max(id), 0) from events_rw")
log "clone at the cut: events (count,max) = $CLONE_EVENTS"
[ "$CLONE_EVENTS" = "$BRANCH_EVENTS" ] || fail "clone events $CLONE_EVENTS differ from the branch at L $BRANCH_EVENTS"
[ "$(clone_rw "select count(*) = max(id) from events_rw")" = t ] || fail "the clone has a gap"
[ "$(clone_rw "select count(*) from notes_rw")" = 5 ] || fail "the clone sees branch writes before the fence is lifted"
[ "$(clone_rw "select string_agg(s.name || '=' || r.rate_limit, ',' order by s.name) from rw_rate_limit r join rw_sinks s on r.table_id::int = s.id::int")" = "fact_sink=0,read_sink=0" ] \
  || fail "the sinks of the clone are not both paused at start"
# The deadline of the cut passes while the clone holds at the cut: the clone inherited neither the
# deadline of the fence nor those of the pauses (its overrides replaced them).
CUT_DEADLINE=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1])).get("deadline", ""))' "$OUT/cut.json")
[ -n "$CUT_DEADLINE" ] || fail "the cut has no deadline"
[ "$(clone_rw "select count(*) from rw_catalog.rw_cdc_fence_status where fence_deadline is not null or expired_fence_lsn is not null")" = 0 ] \
  || fail "the clone inherited the deadline of the fence: $(clone_rw "select * from rw_catalog.rw_cdc_fence_status")"
[ "$(clone_rw "select count(*) from rw_catalog.rw_sink_pause_status where rate_limit_deadline is not null or rate_limit_expired")" = 0 ] \
  || fail "the clone inherited the deadline of a pause: $(clone_rw "select * from rw_catalog.rw_sink_pause_status")"
WAIT=$(python3 -I -c 'import datetime,sys; d=datetime.datetime.strptime(sys.argv[1], "%Y-%m-%d %H:%M:%S%z"); print(max(0, int((d - datetime.datetime.now(datetime.timezone.utc)).total_seconds()) + 10))' "$CUT_DEADLINE")
log "waiting ${WAIT}s for the deadline of the cut ($CUT_DEADLINE) to pass"
sleep "$WAIT"
[ "$(clone_rw "select count(*) from notes_rw")" = 5 ] || fail "the fence of the clone was lifted at the deadline of the cut"
[ "$(clone_rw "select string_agg(s.name || '=' || r.rate_limit, ',' order by s.name) from rw_rate_limit r join rw_sinks s on r.table_id::int = s.id::int")" = "fact_sink=0,read_sink=0" ] \
  || fail "the pauses of the clone were lifted at the deadline of the cut"
[ "$(clone_rw "select count(*) from rw_catalog.rw_cdc_fence_status where fence_lsn is not null")" = 1 ] \
  || fail "the clone no longer holds at the cut: $(clone_rw "select * from rw_catalog.rw_cdc_fence_status")"

# 8. Finish, follower mode.
python3 "$HERE/clone_env.py" finish --state "$OUT/clone.json" --cut-state "$OUT/cut.json" \
  --branch-dsn "$BRANCH_DSN" --sink-policies "$OUT/sink-policies.json" --rw-port 4666 \
  --follow --feed-dsn "host=prodpg port=5432 user=postgres dbname=app" > "$OUT/finish.log" 2>&1 \
  || { cat "$OUT/finish.log"; fail "finish"; }
[ "$(clone_rw "select string_agg(s.name || '=' || r.rate_limit, ',' order by s.name) from rw_rate_limit r join rw_sinks s on r.table_id::int = s.id::int")" = "fact_sink=0" ] \
  || fail "after finish, only the fact sink should be paused"

wait "$WRITER" || fail "the writer failed"
WRITER=
log "writer done: $ROWS events in production"
EXPECTED_EVENTS="$ROWS,$ROWS,$(prod_pg "select sum(v) from events")"
wait_for "every event in the clone" 300 equals "$EXPECTED_EVENTS" clone_rw "select count(*) || ',' || max(id) || ',' || sum(v) from events_rw"
wait_for "the branch writes in the clone" 120 equals 15 clone_rw "select count(*) from notes_rw"
# The read sink of the clone writes into the branch.
wait_for "the clone read sink in the branch" 120 equals "events,$ROWS;notes,15" \
  branch_pg "select string_agg(name || ',' || cnt, ';' order by name) from read_counts"

# 9. Production.
if [ "$SEQUENTIAL" = 1 ]; then
  PROD_NODE=$(start_cluster "$P" 0 prod2)
  wait_cluster 4566 "$PROD_NODE" prod2
fi
wait_for "every event in production" 300 equals "$EXPECTED_EVENTS" prod_rw "select count(*) || ',' || max(id) || ',' || sum(v) from events_rw"
wait_for "the production read sink" 120 equals "events,$ROWS;notes,5" \
  prod_pg "select string_agg(name || ',' || cnt, ';' order by name) from read_counts"
sleep 10
[ "$(prod_pg "select count(*) || ',' || max(id) from fact_notes")" = "5,5" ] \
  || fail "the fact table of production received rows of the clone"
[ "$(prod_pg "select string_agg(name || ',' || cnt, ';' order by name) from read_counts")" = "events,$ROWS;notes,5" ] \
  || fail "the read table of production received rows of the clone"
[ "$(prod_pg "select string_agg(tablename, ',' order by tablename) from pg_publication_tables where pubname = 'rw_pub'")" = events,notes ] \
  || fail "the publication of production changed"
if [ "$SEQUENTIAL" != 1 ]; then
  # The meta node of the clone must not contact the nodes of production (restored workers).
  grep -q "database entering recovery" "$OUT/prod1.log" \
    && fail "production went through a recovery while the clone ran (see prod1.log)"
  [ "$(prod_pg "select active_pid from pg_replication_slots where slot_name = 'rw_prod'")" = "$PROD_SLOT_PID" ] \
    || fail "the slot rw_prod of production changed hands"
fi
[ "$(prod_pg "select count(*) from pg_replication_slots where slot_name not in ('rw_prod', 'clone_feed')")" = 0 ] \
  || fail "unexpected slots in production"
[ "$(clone_rw "select count(*) from rw_rate_limit r join rw_sinks s on r.table_id::int = s.id::int where s.name = 'fact_sink' and r.rate_limit = 0")" = 1 ] \
  || fail "the fact sink of the clone is no longer paused"

grep -l "$BRANCH_SECRET" "$OUT"/clone.json "$OUT"/branch.log "$OUT"/restore.log "$OUT"/finish.log \
  "$OUT"/events.log "$OUT"/boot-only.log "$OUT"/clone1.log && fail "the password of the branch is printed or stored by the clone tool or by the clone"

# 10. The clone is deleted: production still refuses to delete the backup until the protection
# is released, then deletes it.
[ -n "$CLONE_NODE" ] && stop_cluster "$CLONE_NODE"
CLONE_NODE=
RW_META_ADDR=http://127.0.0.1:5690 "$BIN" risectl meta delete-meta-snapshots --snapshot-ids "$CUT_BACKUP" > "$OUT/delete-cut-backup2.log" 2>&1 \
  && fail "production deleted the protected backup of the cut (risectl)"
grep -q "protected by: e2e-clone" "$OUT/delete-cut-backup2.log" \
  || { cat "$OUT/delete-cut-backup2.log"; fail "unexpected error of the refused deletion (risectl)"; }
RW_META_ADDR=http://127.0.0.1:5690 python3 "$HERE/clone_cut.py" release --state "$OUT/cut.json" \
  --risectl "$BIN risectl" > "$OUT/release.log" 2>&1 || { cat "$OUT/release.log"; fail "release"; }
[ "$(prod_rw "select coalesce(array_to_string(protected_by, ','), '') = '' from rw_catalog.rw_meta_snapshot where meta_snapshot_id = $CUT_BACKUP")" = t ] \
  || fail "the backup of the cut is still protected after the release"
prod_rw "delete meta snapshots $CUT_BACKUP" > "$OUT/delete-cut-backup3.log" 2>&1 \
  || { cat "$OUT/delete-cut-backup3.log"; fail "delete the released backup of the cut"; }
[ "$(prod_rw "select count(*) from rw_catalog.rw_meta_snapshot where meta_snapshot_id = $CUT_BACKUP")" = 0 ] \
  || fail "the released backup of the cut was not deleted"
log "PASSED: cut=$CUT_LSN backup=$BACKUP_ID branch_at_cut=$BRANCH_EVENTS rows=$ROWS sequential=$SEQUENTIAL"
