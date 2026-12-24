#!/usr/bin/env bash
# End-to-end check of the bootstrap of a clone's meta node on a Postgres and a MySQL meta store,
# and of the deadline of a temporary sink pause across restarts and a change of meta leader.
#
# For each backend (postgres, mysql), on one server container of that backend:
# - a parent cluster (`risingwave standalone`, meta store in database `parent`) creates a table, an
#   MV and a sink, takes a meta backup (`BACKUP`) and stops;
# - bootstrap of the clone's meta node (`--bootstrap-restore-*`) into database `clone`:
#   - refused while the parent does not protect the backup (exit code 78, `empty`), after which
#     the parent protects it;
#   - refused on the filled meta store of the parent (exit code 78, `filled`), which is untouched;
#   - overrides naming a missing source: the restore rolls back, exit code 78, `empty`, and the
#     meta store keeps only the rows of its schema migrations;
#   - restore-only on the same meta store: exit code 0, `restored`; again: `already_restored`;
#   - a meta store whose restore is marked `in_progress` is refused (exit code 78, `half_written`);
# - the clone runs as separate processes with two meta nodes on the restored meta store: same
#   data as the parent at the backup, new objects get ids above the restored ones;
# - a sink pause with a deadline, then every process stopped and restarted after the deadline:
#   the meta node restores the rate limit of before at start;
# - a sink pause with a deadline, then the leader meta node killed: the other meta node takes
#   over and restores the rate limit at the deadline.
#
# Usage: clone_meta_backends_e2e.sh <risingwave binary> <output dir> [postgres] [mysql]
# Needs docker and psql. DB_HOST: address of the published container ports (default 127.0.0.1).
set -uo pipefail

BIN=$1
OUT=$2
shift 2
BACKENDS=("$@")
[ ${#BACKENDS[@]} = 0 ] && BACKENDS=(postgres mysql)
DB_HOST=${DB_HOST:-127.0.0.1}
PG_PORT=${PG_PORT:-5451}
MYSQL_PORT=${MYSQL_PORT:-3351}
DB_PASSWORD=clone-meta-e2e
ROWS=1000
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
PG_CONTAINER=clone-meta-e2e-pg
MYSQL_CONTAINER=clone-meta-e2e-mysql

PIDS=()
cleanup() {
  for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null; done
  for c in "$PG_CONTAINER" "$MYSQL_CONTAINER"; do
    docker logs "$c" > "$OUT/$c.log" 2>&1
    docker rm -f "$c" > /dev/null 2>&1
  done
  true
}
trap cleanup EXIT

log() { echo "$(date +%s) $*" | tee -a "$OUT/events.log"; }
fail() { log "FAILED ($BACKEND): $*"; exit 1; }
rw() {
  # <sql>: on the frontend of the running cluster
  psql -X -q -t -A -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 4566 -U root -d dev -c "$1"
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
equals() {
  # <expected> <command...>
  local expected=$1
  shift
  [ "$("$@" 2>/dev/null)" = "$expected" ]
}
cluster_ready() {
  # a compute node is registered and the streaming jobs are recovered
  equals 1 rw "select count(*) from rw_worker_nodes where type = 'WORKER_TYPE_COMPUTE_NODE' and state = 'RUNNING'" \
    && rw "flush"
}
in_seconds() {
  python3 -I -c 'import datetime, sys; print((datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=int(sys.argv[1]))).strftime("%Y-%m-%d %H:%M:%S+00:00"))' "$1"
}

store_sql() {
  # <database> <sql>: on the server of the current backend, tab-separated rows
  case $BACKEND in
    postgres) docker exec -e PGPASSWORD="$DB_PASSWORD" "$PG_CONTAINER" \
      psql -X -q -t -A -F $'\t' -v ON_ERROR_STOP=1 -U postgres -d "$1" -c "$2" ;;
    mysql) docker exec "$MYSQL_CONTAINER" \
      mysql -N -B -uroot -p"$DB_PASSWORD" "$1" -e "$2" 2>/dev/null ;;
  esac
}
store_opts() {
  # <database>: meta store options of a meta node
  case $BACKEND in
    postgres) echo "--backend postgres --sql-endpoint $DB_HOST:$PG_PORT --sql-username postgres \
      --sql-password $DB_PASSWORD --sql-database $1" ;;
    mysql) echo "--backend mysql --sql-endpoint $DB_HOST:$MYSQL_PORT --sql-username root \
      --sql-password $DB_PASSWORD --sql-database $1" ;;
  esac
}
storage_opts() {
  # <dir>: storage options of a cluster (initial system parameters)
  echo "--state-store hummock+fs://$1/state_store --data-directory hummock_001 \
    --backup-storage-url fs://$1/state_store --backup-storage-directory hummock_001/backup"
}

start_server() {
  case $BACKEND in
    postgres)
      docker rm -f "$PG_CONTAINER" > /dev/null 2>&1
      docker run -d --name "$PG_CONTAINER" -p "$PG_PORT:5432" -e POSTGRES_PASSWORD="$DB_PASSWORD" \
        postgres:15 > /dev/null || fail "start Postgres"
      wait_for "Postgres" 120 store_sql postgres "select 1"
      ;;
    mysql)
      docker rm -f "$MYSQL_CONTAINER" > /dev/null 2>&1
      docker run -d --name "$MYSQL_CONTAINER" -p "$MYSQL_PORT:3306" -e MYSQL_ROOT_PASSWORD="$DB_PASSWORD" \
        mysql:8.0 > /dev/null || fail "start MySQL"
      # The entrypoint restarts the server once after its initialization: wait for the final one.
      wait_for "MySQL" 180 sh -c "docker logs $MYSQL_CONTAINER 2>&1 | grep -q 'port: 3306  MySQL Community Server'"
      wait_for "MySQL queries" 60 store_sql mysql "select 1"
      ;;
  esac
  for db in parent clone; do
    store_sql "$( [ "$BACKEND" = postgres ] && echo postgres || echo mysql )" "CREATE DATABASE $db" > /dev/null \
      || fail "create database $db"
  done
}

# The pid of the last process started in the background.
STARTED=
start_standalone() {
  # <store database> <storage dir> <log name>
  "$BIN" standalone \
    --meta-opts="--listen-addr 127.0.0.1:5690 --advertise-addr 127.0.0.1:5690 \
      $(store_opts "$1") $(storage_opts "$2")" \
    --compute-opts="--listen-addr 127.0.0.1:5688 --advertise-addr 127.0.0.1:5688 \
      --meta-address http://127.0.0.1:5690 --role both --parallelism 2 \
      --total-memory-bytes 2147483648" \
    --frontend-opts="--listen-addr 127.0.0.1:4566 --advertise-addr 127.0.0.1:4566 \
      --meta-addr http://127.0.0.1:5690 --health-check-listener-addr 127.0.0.1:6786 \
      --frontend-total-memory-bytes 1073741824" \
    --compactor-opts="--listen-addr 127.0.0.1:6660 --advertise-addr 127.0.0.1:6660 \
      --meta-address http://127.0.0.1:5690 --compactor-total-memory-bytes 1073741824" \
    > "$OUT/$3.log" 2>&1 &
  STARTED=$!
  PIDS+=("$STARTED")
}

# The clone, one process per node, with two meta nodes (the first one started is the leader).
META_ADDRS=http://127.0.0.1:5690,http://127.0.0.1:5790
META1= META2= COMPUTE= FRONTEND= COMPACTOR=
start_meta() {
  # <port> <log name>
  # shellcheck disable=SC2046
  "$BIN" meta-node --listen-addr "127.0.0.1:$1" --advertise-addr "127.0.0.1:$1" \
    $(store_opts clone) $(storage_opts "$C") --config-path "$OUT/meta.toml" \
    >> "$OUT/$2.log" 2>&1 &
  STARTED=$!
  PIDS+=("$STARTED")
}
start_clone() {
  # <log suffix>
  local s=$1
  start_meta 5690 "clone-meta1-$s"
  META1=$STARTED
  wait_for "the first meta node" 120 sh -c "grep -q 'starting leader services' '$OUT/clone-meta1-$s.log'"
  start_meta 5790 "clone-meta2-$s"
  META2=$STARTED
  "$BIN" compute-node --listen-addr 127.0.0.1:5688 --advertise-addr 127.0.0.1:5688 \
    --meta-address "$META_ADDRS" --role both --parallelism 2 --total-memory-bytes 2147483648 \
    >> "$OUT/clone-compute-$s.log" 2>&1 &
  COMPUTE=$!
  "$BIN" frontend-node --listen-addr 127.0.0.1:4566 --advertise-addr 127.0.0.1:4566 \
    --meta-addr "$META_ADDRS" --health-check-listener-addr 127.0.0.1:6786 \
    --frontend-total-memory-bytes 1073741824 >> "$OUT/clone-frontend-$s.log" 2>&1 &
  FRONTEND=$!
  "$BIN" compactor-node --listen-addr 127.0.0.1:6660 --advertise-addr 127.0.0.1:6660 \
    --meta-address "$META_ADDRS" --compactor-total-memory-bytes 1073741824 \
    >> "$OUT/clone-compactor-$s.log" 2>&1 &
  COMPACTOR=$!
  PIDS+=("$COMPUTE" "$FRONTEND" "$COMPACTOR")
  wait_for "the clone ($s)" 180 rw "select count(*) from m"
  # Batch queries work before the recovery of the streaming jobs; FLUSH waits for it.
  wait_for "the recovery of the clone ($s)" 180 cluster_ready
}
stop_pids() {
  local pid
  for pid in "$@"; do [ -n "$pid" ] && kill "$pid" 2>/dev/null; done
  for pid in "$@"; do
    [ -n "$pid" ] || continue
    for _ in $(seq 1 60); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
    kill -9 "$pid" 2>/dev/null
    wait "$pid" 2>/dev/null
  done
}
kill_clone() {
  local pid
  for pid in "$FRONTEND" "$COMPACTOR" "$COMPUTE" "$META2" "$META1"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null && wait "$pid" 2>/dev/null
  done
  META1= META2= COMPUTE= FRONTEND= COMPACTOR=
}
stop_clone() {
  stop_pids "$FRONTEND" "$COMPACTOR" "$COMPUTE" "$META2" "$META1"
  META1= META2= COMPUTE= FRONTEND= COMPACTOR=
}

meta_node() {
  # <database> <log name> [options...]: runs a meta node alone, returns its exit code
  local db=$1 name=$2
  shift 2
  # shellcheck disable=SC2046
  timeout 300 "$BIN" meta-node --listen-addr 127.0.0.1:5990 --advertise-addr 127.0.0.1:5990 \
    $(store_opts "$db") $(storage_opts "$C") "$@" > "$OUT/$name.log" 2>&1
}
result_line() {
  # <log name>: the JSON result line of the bootstrap
  grep -F '"event":"meta_bootstrap"' "$OUT/$1.log" | grep '^{' | tail -1
}
expect_exit() {
  # <expected code> <log name> <code>
  [ "$3" = "$1" ] || { tail -30 "$OUT/$2.log"; fail "$2: exit code $3, expected $1"; }
}

sink_state() {
  # rate limit of the sink, and the state of its pause
  rw "select coalesce((select r.rate_limit::varchar from rw_rate_limit r join rw_sinks s on r.table_id::int = s.id::int where s.name = 's'), 'none') || ',' || coalesce(p.rate_limit_expired::varchar, 'null') || ',' || p.paused_actor_count from rw_catalog.rw_sink_pause_status p where p.sink_name = 's'"
}

run_backend() {
  P="$OUT/$BACKEND/parent"
  C="$OUT/$BACKEND/clone"
  rm -rf "${OUT:?}/$BACKEND"
  mkdir -p "$P/state_store" "$C/state_store"
  start_server
  # A short lease: the follower meta node takes over quickly.
  printf '[meta]\nmeta_leader_lease_secs = 10\n' > "$OUT/meta.toml"

  # 1. The parent, its objects and its backup.
  local parent
  start_standalone parent "$P" "$BACKEND-parent"
  parent=$STARTED
  wait_for "the parent" 180 rw "select 1"
  wait_for "the recovery of the parent" 180 cluster_ready
  rw "create table t (k int primary key, v int);
      insert into t select g, g % 7 from generate_series(1, $ROWS) g;
      create materialized view m as select count(*) as c, sum(v) as s from t;
      set sink_decouple = true;
      create sink s from t with (connector = 'blackhole');
      flush;" > /dev/null || fail "parent objects"
  local expected backup_id
  expected=$(rw "select c || ',' || s from m")
  [ "$expected" = "$ROWS,$(python3 -I -c "print(sum(g % 7 for g in range(1, $ROWS + 1)))")" ] \
    || fail "unexpected MV in the parent: $expected"
  backup_id=$(rw "BACKUP" | tail -1 | tr -d ' ')
  [ -n "$backup_id" ] || fail "no backup id"
  log "$BACKEND: parent backup $backup_id, m = $expected"

  local boot=(--bootstrap-restore-backup-id "$backup_id"
    --bootstrap-restore-backup-storage-url "fs://$P/state_store"
    --bootstrap-restore-backup-storage-directory hummock_001/backup
    --bootstrap-restore-validate-integrity)

  # The parent does not protect the backup yet: the bootstrap refuses it and writes nothing.
  local code
  meta_node clone "$BACKEND-boot-unprotected" "${boot[@]}" --bootstrap-restore-only
  code=$?
  expect_exit 78 "$BACKEND-boot-unprotected" "$code"
  result_line "$BACKEND-boot-unprotected" | grep '"meta_store":"empty"' \
    | grep -q "risectl meta protect-meta-snapshot --snapshot-id $backup_id --holder" \
    || { tail -20 "$OUT/$BACKEND-boot-unprotected.log"; fail "unexpected result line of the unprotected bootstrap"; }
  [ "$(store_sql clone "select count(*) from system_parameter")" = 0 ] \
    || fail "the refused bootstrap wrote system parameters"
  RW_META_ADDR=http://127.0.0.1:5690 "$BIN" risectl meta protect-meta-snapshot \
    --snapshot-id "$backup_id" --holder meta-backends-clone > "$OUT/$BACKEND-protect.log" 2>&1 \
    || { cat "$OUT/$BACKEND-protect.log"; fail "protect the backup"; }
  stop_pids "$parent"

  # 2. The filled meta store of the parent is never restored into, and stays as it is.
  local before
  before=$(store_sql parent "select count(*) from object")
  meta_node parent "$BACKEND-boot-filled" "${boot[@]}" --bootstrap-restore-only
  code=$?
  expect_exit 78 "$BACKEND-boot-filled" "$code"
  result_line "$BACKEND-boot-filled" | grep -q '"meta_store":"filled"' || fail "unexpected result line on a filled meta store"
  [ "$(store_sql parent "select count(*) from object")" = "$before" ] || fail "the refused bootstrap changed the parent's meta store"

  # 3. A restore that fails at its overrides rolls back, wipe included: the meta store keeps the
  # rows its schema migrations inserted (one cluster, the default users and database).
  echo '{"sources": {"public.missing": {"hostname": "h"}}}' > "$OUT/missing-overrides.json"
  meta_node clone "$BACKEND-boot-rollback" "${boot[@]}" --bootstrap-restore-only \
    --bootstrap-restore-clone-overrides "$OUT/missing-overrides.json"
  code=$?
  expect_exit 78 "$BACKEND-boot-rollback" "$code"
  result_line "$BACKEND-boot-rollback" | grep -q '"meta_store":"empty".*public.missing' \
    || { tail -20 "$OUT/$BACKEND-boot-rollback.log"; fail "unexpected result line of the failed restore"; }
  [ "$(store_sql clone "select count(*) from system_parameter")" = 0 ] || fail "the failed restore left system parameters"
  [ "$(store_sql clone "select count(*) from cluster")" = 1 ] \
    || fail "the failed restore did not roll back the wipe of the migration rows"
  [ "$(store_sql clone "select count(*) > 0 from ${USER_TABLE}")" = "$TRUE" ] \
    || fail "the failed restore did not roll back the wipe of the migration rows"
  [ "$(store_sql clone "select count(*) from object")" -lt "$before" ] \
    || fail "the failed restore left objects of the backup"

  # 4. Restore only, then again.
  meta_node clone "$BACKEND-boot-only" "${boot[@]}" --bootstrap-restore-only
  code=$?
  expect_exit 0 "$BACKEND-boot-only" "$code"
  result_line "$BACKEND-boot-only" | grep -q '"outcome":"restored"' || fail "restore-only did not restore"
  meta_node clone "$BACKEND-boot-again" "${boot[@]}" --bootstrap-restore-only
  code=$?
  expect_exit 0 "$BACKEND-boot-again" "$code"
  result_line "$BACKEND-boot-again" | grep -q '"outcome":"already_restored"' || fail "the second restore-only restored again"
  [ "$(store_sql clone "select value from system_parameter where name = 'state_store'")" = "hummock+fs://$C/state_store" ] \
    || fail "the bootstrap did not move the clone to its own storage"

  # 5. A restore in progress never starts.
  store_sql clone "update system_parameter set value = replace(value, '\"complete\"', '\"in_progress\"') where name = 'restore_status'" > /dev/null \
    || fail "mark the restore in progress"
  meta_node clone "$BACKEND-boot-in-progress"
  code=$?
  expect_exit 78 "$BACKEND-boot-in-progress" "$code"
  result_line "$BACKEND-boot-in-progress" | grep -q '"meta_store":"half_written"' || fail "unexpected result line on a restore in progress"
  store_sql clone "update system_parameter set value = replace(value, '\"in_progress\"', '\"complete\"') where name = 'restore_status'" > /dev/null \
    || fail "mark the restore complete again"

  # 6. The clone, with two meta nodes.
  start_clone 1
  [ "$(rw "select c || ',' || s from m")" = "$expected" ] || fail "the clone's MV differs from the parent at the backup"
  [ "$(rw "select count(*) from t")" = "$ROWS" ] || fail "the clone's table differs from the parent"
  [ "$(rw "select backup_id || ',' || state || ',' || as_clone from rw_catalog.rw_clone_bootstrap_status")" = "$backup_id,complete,true" ] \
    || fail "unexpected bootstrap status"
  local max_id
  # The restored objects: those of the parent and their internal tables (system catalogs have
  # reserved ids of their own).
  max_id=$(rw "select max(id) from (select id from rw_relations where name in ('t', 'm', 's') union all select id from rw_internal_tables) r")
  [ -n "$max_id" ] || fail "no restored object id"
  rw "create table t2 (k int primary key); insert into t2 values (1); flush; create user clone_user;" > /dev/null \
    || fail "new objects in the clone"
  [ "$(rw "select id > $max_id from rw_relations where name = 't2'")" = t ] || fail "the new table reuses a restored id"
  [ "$(rw "select count(*) from t2")" = 1 ] || fail "the new table of the clone"

  # 7. A sink pause whose deadline passes while every process is down (killed): the meta node
  # restores the rate limit of before when it starts.
  rw "alter sink s set sink_rate_limit = 100" > /dev/null || fail "rate limit"
  rw "alter sink s set sink_rate_limit = 0 until '$(in_seconds 15)'" > /dev/null || fail "pause with a deadline"
  [ "$(sink_state | cut -d, -f1,2)" = "0,false" ] || fail "unexpected state of the pause: $(sink_state)"
  kill_clone
  sleep 20
  start_clone 2
  wait_for "the expiry of the pause after the restart" 120 equals "100,true,0" sink_state
  grep -q "the deadline of the sink rate limit passed" "$OUT/clone-meta1-2.log" \
    || fail "the restarted leader did not expire the pause"
  log "$BACKEND: pause expired while the cluster was down, rate limit restored at start"

  # 8. A sink pause whose deadline passes after the leader meta node is killed: the other meta
  # node takes over and expires it.
  rw "alter sink s set sink_rate_limit = 0 until '$(in_seconds 25)'" > /dev/null || fail "pause with a deadline"
  [ "$(sink_state | cut -d, -f1,2)" = "0,false" ] || fail "unexpected state of the pause: $(sink_state)"
  kill -9 "$META1"
  wait "$META1" 2>/dev/null
  META1=
  log "$BACKEND: leader meta node killed"
  wait_for "the follower meta node to lead" 120 sh -c "grep -q 'starting leader services' '$OUT/clone-meta2-2.log'"
  wait_for "the expiry of the pause after the change of leader" 180 equals "100,true,0" sink_state
  grep -q "the deadline of the sink rate limit passed" "$OUT/clone-meta2-2.log" \
    || fail "the new leader did not expire the pause"
  [ "$(rw "select count(*) from t")" = "$ROWS" ] || fail "the clone after the change of leader"
  log "$BACKEND: pause expired after the change of leader"
  stop_clone

  docker rm -f "$PG_CONTAINER" "$MYSQL_CONTAINER" > /dev/null 2>&1
  log "$BACKEND: PASSED"
}

for BACKEND in "${BACKENDS[@]}"; do
  case $BACKEND in
    postgres) USER_TABLE='"user"' TRUE=t ;;
    mysql) USER_TABLE='`user`' TRUE=1 ;;
    *) echo "unknown backend $BACKEND"; exit 2 ;;
  esac
  run_backend
done
log "PASSED: ${BACKENDS[*]}"
