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
  sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a "query result mismatch" >/dev/null \
    || { echo "FAILED for another reason"; tail -30 "$log" | cut -c1-300; return 1; }
}

# Unit tests of the backfill executor: `old` runs the tests of NEW on the code of OLD.
unit() {
  local which=$1 rc=0 f=src/stream/src/executor/backfill/cdc/cdc_backfill.rs
  checkout "$NEW" || return 1
  if [[ $which == old ]]; then
    git show "$OLD:$f" >"$RUNNER_TEMP/old.rs"
    python3 -I - "$RUNNER_TEMP/old.rs" $f <<'PY'
import sys
old, new = (open(p).read() for p in sys.argv[1:3])
m = "#[cfg(test)]\nmod tests {"
assert old.count(m) == 1 and new.count(m) == 1
open(sys.argv[2], "w").write(old.split(m)[0] + m + new.split(m)[1])
PY
  fi
  cargo test -p risingwave_stream --lib -- cdc_backfill >"$OUT/unit-$which.log" 2>&1 || rc=$?
  git checkout --force -q -- $f
  grep -E "^test .*(FAILED|stop_barrier)|test result|^error|panicked at" "$OUT/unit-$which.log"
  if [[ $which == new ]]; then return $rc; fi
  grep -q "test_stop_barrier_emits_buffered_changes ... FAILED" "$OUT/unit-old.log" \
    && grep -q "test_stop_barrier_persists_snapshot_position ... FAILED" "$OUT/unit-old.log"
}

T=source_inline/cdc/postgres/postgres_alter_table_during_backfill.slt
case "$1" in
  build-new) build new "$NEW" ;;
  build-old) build old "$OLD" && prepare ;;
  old-off) slt old selbar lose $T ;;
  old-on) slt old selbar-on lose $T ;;
  new-off) slt new selbar pass $T ;;
  new-on) slt new selbar-on pass $T ;;
  unit-old) unit old ;;
  unit-new) unit new ;;
esac
