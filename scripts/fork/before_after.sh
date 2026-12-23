#!/usr/bin/env bash
# Temporary proof of a fix, before and after it (workflow `.github/workflows/before-after.yml` of
# the same branch). Not meant to be merged.
# OLD and NEW are the commits compared; their binaries are in $RUNNER_TEMP/bin/{old,new}. The
# test files come from $RUNNER_TEMP/e2e_test, a copy of those of NEW.
set -uo pipefail
cd "$GITHUB_WORKSPACE"
OUT=${OUT:-$PWD/selbar-out}; mkdir -p "$OUT"
PORT=4577
rw() { psql -h localhost -p $PORT -d dev -U root -X -q -At "$@"; }

checkout() {
  git checkout --force --detach "$1" || return 1
  git log --oneline -1
  cp scripts/selective_barriers/risedev-profiles.yml risedev-profiles.user.yml
}

# Compiles a commit and keeps its binary.
build() {
  local which=$1 commit=$2
  checkout "$commit" || return 1
  scripts/selective_barriers/ci_validate.sh compile rust || return 1
  mkdir -p "$RUNNER_TEMP/bin/$which"
  cp target/debug/risingwave "$RUNNER_TEMP/bin/$which/risingwave"
  "$RUNNER_TEMP/bin/$which/risingwave" --version
}

# Builds the connector node and starts once, with the binary of the last build.
prepare() {
  for attempt in 1 2 3 4; do
    scripts/selective_barriers/ci_validate.sh build && return 0
    echo "::warning::attempt $attempt failed"; sleep 90
  done
  return 1
}

stop() {
  ./risedev k >/dev/null 2>&1 || true
  tmux -L risedev kill-server >/dev/null 2>&1 || true
  sleep 5
}

wipe() {
  stop
  psql -q -Atc "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE active_pid IS NOT NULL; SELECT pg_sleep(1); SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots;" >/dev/null 2>&1 || true
  rm -rf risingwave-test .risingwave/data/sqlite
}

# Starts the cluster of a profile on the existing data with the old or the new binary.
start() {
  local which=$1 profile=$2 status=""
  rm -f target/debug/risingwave
  cp "$RUNNER_TEMP/bin/$which/risingwave" target/debug/risingwave
  if ! ./risedev d "$profile" >"$OUT/dev-$which-$profile.log" 2>&1; then
    echo "FAILED to start $which $profile"; tail -40 "$OUT/dev-$which-$profile.log"; return 1
  fi
  for _ in $(seq 150); do
    status=$(rw -c "select rw_recovery_status()" 2>/dev/null)
    [[ "$status" == RUNNING ]] && break
    sleep 2
  done
  echo "started $which ($profile): $status, $(rw -c 'select version()')"
  [[ "$status" == RUNNING ]]
}

# slt <old|new> <profile> <pass|lose> <file>: `lose` succeeds only if a query of the test returns
# other rows than expected.
slt() {
  local which=$1 profile=$2 expect=$3 file=$4 rc=0 name log
  name="$which-$profile-$(basename "$file" .slt)"; log="$OUT/slt-$name.log"
  wipe
  start "$which" "$profile" || return 1
  timeout 1200 ./risedev slt -p $PORT -d dev "$RUNNER_TEMP/e2e_test/$file" >"$log" 2>&1 || rc=$?
  mkdir -p "$OUT/logs-$name"; cp .risingwave/log/*.log "$OUT/logs-$name/" 2>/dev/null
  echo "== $name: exit code $rc, expected to $expect"
  if ((rc != 0)); then
    # The last mismatch is the failure, the earlier ones are retries.
    sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a "query result mismatch" -A18 | tail -19 | cut -c1-250
  fi
  if grep -a -l "panicked at" .risingwave/log/*.log 2>/dev/null; then echo "FAILED: panic"; return 1; fi
  if [[ $expect == pass ]]; then return $rc; fi
  if ((rc == 0)); then echo "NOT REPRODUCED: the old version passed"; return 1; fi
  sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -aq "query result mismatch" \
    || { echo "FAILED for another reason"; tail -30 "$log" | cut -c1-300; return 1; }
}

# A row held by the old version for the fragment of a table that was just altered, then a restart
# on the same data with the new version.
held_row() {
  local log rows
  wipe
  start old selbar-on || return 1
  psql -q -c "drop table if exists u; create table u (id int primary key, a varchar, b int); insert into u values (1, 'x', 10)"
  rw -c "create source s with (connector='postgres-cdc', cdc.engine='native', hostname='$PGHOST', port='$PGPORT', username='$PGUSER', password='', database.name='$PGDATABASE', schema.name='public', slot.name='up_slot')" \
    -c "create table t (id int primary key, a varchar) from s table 'public.u'" || return 1
  for _ in $(seq 30); do [[ "$(rw -c 'select count(*) from t')" == 1 ]] && break; sleep 1; done
  echo "before: $(rw -c 'select * from t')"
  # From here on, the only barriers are those of the statements.
  rw -c "alter system set barrier_interval_ms = 600000"; sleep 5
  rw -c "alter table t add column b int" || return 1
  psql -q -c "insert into u values (2, 'held', 20)"; sleep 5
  # Commits the row in the state table of the source. This barrier carries no route yet.
  rw -c "flush"; sleep 2
  echo "old version, after the insert and a flush: $(rw -c 'select * from t order by id' | tr '\n' ' ')"
  [[ "$(rw -c 'select count(*) from t')" == 1 ]] || { echo "INCONCLUSIVE: the row was not held"; return 1; }
  stop
  mkdir -p "$OUT/logs-held-old"; cp .risingwave/log/*.log "$OUT/logs-held-old/"; rm -f .risingwave/log/*.log
  # The same data, to restart the old version too.
  cp -a .risingwave/data "$RUNNER_TEMP/data-held"

  start new selbar-on || return 1
  rw -c "alter system set barrier_interval_ms to default"; sleep 15
  rows=$(rw -c 'select * from t order by id' | tr '\n' ' ')
  log=$(grep -ah "recovered held rows" .risingwave/log/*.log | sed 's/\x1b\[[0-9;]*m//g')
  echo "new version: $rows"; echo "log: $log"
  grep -q "rows=1" <<<"$log" || { echo "INCONCLUSIVE: no held row in the state table"; return 1; }
  [[ "$rows" == "1|x| 2|held|20 " ]] || { echo "FAILED: the held row is not delivered"; return 1; }
  # Delivered once: nothing is held any more after another restart, and later changes arrive.
  psql -q -c "update u set a = 'later' where id = 2; insert into u values (3, 'z', 30)"; sleep 10
  stop
  mkdir -p "$OUT/logs-held-new"; cp .risingwave/log/*.log "$OUT/logs-held-new/"; rm -f .risingwave/log/*.log
  start new selbar-on || return 1
  sleep 15
  rows=$(rw -c 'select * from t order by id' | tr '\n' ' ')
  echo "new version, after later changes and a second restart: $rows"
  if grep -ah "recovered held rows" .risingwave/log/*.log; then echo "FAILED: rows still held"; return 1; fi
  [[ "$rows" == "1|x| 2|later|20 3|z|30 " ]] || { echo "FAILED: wrong rows"; return 1; }
}

A=streaming/selective_barrier/alter_table_after_insert.slt
B=source_inline/cdc/postgres/postgres_alter_table_keeps_rows.slt
case "$1" in
  build-new) build new "$NEW" ;;
  build-old) build old "$OLD" && prepare ;;
  held-row) held_row ;;
  old-insert) slt old selbar-on lose $A ;;
  old-cdc) slt old selbar-on lose $B ;;
  new-insert) slt new selbar-on pass $A ;;
  new-cdc) slt new selbar-on pass $B ;;
  new-consistency) slt new selbar-on pass streaming/selective_barrier/consistency.slt ;;
  new-freshness) slt new selbar-on pass streaming/selective_barrier/freshness.slt ;;
esac
