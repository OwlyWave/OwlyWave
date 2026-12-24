#!/usr/bin/env bash
# One step of the end-to-end validation of the fork, on a cluster started by risedev with the
# profiles of `scripts/selective_barriers/risedev-profiles.yml`. Used by the workflow
# `.github/workflows/fork-validation.yml` and usable locally.
#
# Usage: scripts/selective_barriers/ci_validate.sh <step>
#   build                 build the binaries and start a cluster once (with ENABLE_BUILD_RUST=false
#                         after `compile`: build the connector node and start once)
#   compile [rust] [wasm] build with cargo itself what `./risedev b` builds (risedev and
#                         risingwave_cmd_all), then make risedev use these binaries
#                         (ENABLE_BUILD_RUST=false); `wasm` builds the WASM module of the UDF tests
#   pack <file>           pack the binaries, the connector node and the WASM module into <file>
#   unpack <file>         unpack them in this tree and make risedev use them instead of building
#   matrix <profile>      source connectors and sinks (connector_matrix.py); with
#                         UPGRADE_VIEWS=1, then the objects of `upgrade-views create`
#   streaming [<shard> <shards>]   streaming SLT with selective barriers on: all of it, or the
#                         files of one shard (slt_shards.py)
#   batch [<shard> <shards>]       batch SLT with selective barriers on, likewise
#   merge-slt <streaming|batch> <shards>   join the logs of the shards into the log of a whole
#                         run and apply the checks of a whole run (streaming: the known failures
#                         and the minimum number of passed files)
#   after-upgrade <profile>   restart the cluster of a previous `matrix <profile>` on the same
#                         data with the binary of the current tree, and check every object (those
#                         of `upgrade-views create` too, with changes made while it is stopped)
#   upgrade-views <phase> [arg]   views, CDC tables and sinks across a change of version
#                         (upgrade_views.py), on the running cluster
#   restart <profile>, matrix-after <profile> [<row id>]   the parts of `after-upgrade`; like
#                         `upgrade-views` and `fresh <profile>` (an empty cluster), they leave the
#                         cluster running
#   udf                   SLT of embedded user-defined functions and of their purity options
#                         (needs a build with ENABLE_UDF=true and the WASM test module)
#   sink-into-table       SLT of sinks into tables with selective barriers on
#   cdc-postgres [file..] SLT of Postgres CDC against the Postgres of PGHOST, with the Debezium
#                         based engine and the native one (default: the files of
#                         CDC_POSTGRES_SLT below)
#   sink-chaos            crash/restart test of decoupled sinks
#   sink-final-delete     SLT of the final delete of a Postgres upsert sink that lags or recovers
#   changelog-recovery    SLT of the changelog over a singleton input after a recovery
#   cdc-native-engine <profile>   SLT of the native engine of Postgres CDC that run apart: its resume
#                         after a recovery, and the types of pgvector and PostGIS (the Postgres of
#                         PGHOST must have these extensions)
#   sink-wal-cluster      SLT of the WAL limit of a Postgres sink held by the slot of a CDC source
#   sink-alter-in-place   SLT of sinks downstream of the switch-over of an in-place alteration
#                         that runs on another compute node, across a restart of the cluster
#                         (profile selbar-on-2cn)
#   backfill <profile>    SLT of the fork on backfills with locality providers and on the change of
#                         parallelism of a backfill (profiles backfill-3cn, selbar-on-3cn)
#   alter-giant-epoch     SLT of a giant switch epoch of an in-place alteration on a compute
#                         node of 1 GiB (profile alter-giant-epoch; GIANT_EPOCH_ROWS rows,
#                         default 2500000 here, peak memory limit GIANT_EPOCH_MAX_RSS_MB)
#   suite                 SLT and chaos tests with the feature off, on, and on with
#                         checkpoint_frequency = 30 (run_tests.sh)
#   madsim-compile        build the deterministic simulation tests (crate risingwave_simulation
#                         with `--cfg madsim`, as upstream CI does) into MADSIM_TARGET_DIR
#   madsim-alter [seed..] run the crash tests of in-place alterations (`recovery::alter_` of the
#                         simulation tests) and the coordinated sink with a singleton input on
#                         each seed (default: MADSIM_SEEDS, else 1 2 3); needs cargo-nextest
#
# Environment:
#   OUT                   directory of the outputs and of the copied logs (default: ./selbar-out)
#   PGHOST, PGPORT, ...   Postgres with wal_level = logical (CDC, Postgres and JDBC sinks)
#   KAFKA_BROKER, KAFKA_CONTAINER      Kafka API and the docker container that has `rpk`
#   MYSQL_HOST, MYSQL_CONTAINER, MYSQL_PASSWORD   MySQL with row binlog and its container
#   ROUNDS, SEED          chaos rounds (default 8) and seed (default 4242)
#   UPSTREAM_CHANGES      0: `restart` makes no change to the upstream tables while it is stopped
#   SLT_STALL_MINUTES     an SLT run whose output stays unchanged this long is stopped, with
#                         the state of the cluster saved in $OUT/stall-<step> (default 40)
#   MADSIM_TARGET_DIR     target directory of the simulation build (default: ./target/sim)
#   MADSIM_JOBS           simulation tests run at once, each in its own process (default 4)
#   MADSIM_ALTER_MIN_TESTS   fewest tests a seed must run (default 117): a filter that matches
#                         nothing, or a stale binary, fails the step instead of passing it
#   MADSIM_PARTITION      `i/n`: run only every n-th test of a seed, from the i-th one (default
#                         1/1). The minimum is divided the same way: the parts of a seed add up
#                         to MADSIM_ALTER_MIN_TESTS
set -uo pipefail
cd "$(dirname "$0")/../.."
OUT=${OUT:-$PWD/selbar-out}
mkdir -p "$OUT"
export CARGO_INCREMENTAL=0
# Without PYO3_PYTHON, pyo3 (embedded Python UDF) finds the interpreter in PATH and its build
# script reruns whenever PATH changes. The system commands of an SLT file (`./risedev ctl ...`)
# run under a nested cargo-make with another PATH, so the first `./risedev ctl` of a suite
# rebuilt pyo3 and the UDF runtime for about a minute in the middle of a test, between a lookup
# and its use. A fixed interpreter removes the dependency on PATH.
if [[ -z "${PYO3_PYTHON:-}" ]]; then
  PYO3_PYTHON=$(command -v python3.12 || command -v python3 || true)
  [[ -n "$PYO3_PYTHON" ]] && export PYO3_PYTHON
fi
PORT=4577
ROUNDS=${ROUNDS:-8}
SEED=${SEED:-4242}
SLT_STALL_MINUTES=${SLT_STALL_MINUTES:-40}

# Streaming SLT files that fail for reasons unrelated to selective barriers: one needs the `zx`
# command, the others run after a failed file and find its objects. Any other failure fails the
# step. `impure_expr_materialize.slt` needs a build with ENABLE_UDF=true; the `udf` step runs
# it on its own and requires it to pass.
KNOWN_STREAMING_FAILURES="
e2e_test/streaming/impure_expr_materialize.slt
e2e_test/streaming/queryable_internal_state/group_agg.slt
e2e_test/streaming/row_id_cast.slt
e2e_test/streaming/sink_into_table_ignore_delete.slt
e2e_test/streaming/sink_into_wide_table.slt
e2e_test/streaming/struct_table.slt
e2e_test/streaming/values.slt
e2e_test/streaming/watermark.slt
"

drop_slots() {
  [[ -n "${PGHOST:-}" ]] || return 0
  psql -q -Atc "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE active_pid IS NOT NULL; SELECT pg_sleep(1); SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots;" >/dev/null 2>&1 || true
}

drop_topics() {
  [[ -n "${KAFKA_CONTAINER:-}" ]] || return 0
  for topic in $(docker exec "$KAFKA_CONTAINER" rpk topic list 2>/dev/null | awk 'NR>1{print $1}' | grep '^m_'); do
    docker exec "$KAFKA_CONTAINER" rpk topic delete "$topic" >/dev/null 2>&1 || true
  done
}

fresh() {
  ./risedev k >/dev/null 2>&1 || true
  tmux -L risedev kill-server >/dev/null 2>&1 || true
  sleep 5
  drop_slots
  rm -rf risingwave-test .risingwave/data/sqlite
  if ! ./risedev d "$1" >"$OUT/dev-$1.log" 2>&1; then
    echo "FAILED to start profile $1"
    tail -40 "$OUT/dev-$1.log"
    return 1
  fi
  echo "cluster started with profile $1"
}

save_logs() {
  mkdir -p "$OUT/logs-$1"
  cp .risingwave/log/*.log "$OUT/logs-$1/" 2>/dev/null || true
}

# What the cluster is doing: running statements, backfills, and the await trees of the actors
# and of the barriers in flight.
dump_state() {
  local dir="$OUT/stall-$1" q
  mkdir -p "$dir"
  for q in 'show processlist' 'select * from rw_catalog.rw_ddl_progress'; do
    echo "== $q"
    timeout 30 psql -h localhost -p $PORT -d dev -U root -X -c "$q" 2>&1
  done >"$dir/state.txt"
  (
    set -a
    . .risingwave/config/risedev-env
    timeout 120 .risingwave/bin/risingwave/risectl await-tree dump --actor-traces-format text
  ) >"$dir/await-tree.txt" 2>&1
  echo "state of the cluster saved in $dir"
  cut -c1-300 "$dir/state.txt" | head -40
}

# `./risedev slt <args>` with its output in <log>. A run that writes nothing for
# SLT_STALL_MINUTES is stopped after saving the state of the cluster: the last line of <log>
# names the file (or the part of a file) that stalled. Returns the exit code of the run, or 124.
run_slt() {
  local name=$1 log=$2 pid size=-1 cur idle=0
  shift 2
  # Build what `./risedev ctl` needs in the environment of the system commands of an SLT file
  # before the tests start, so that no test waits for a build between two of its statements.
  local warmup="$OUT/warmup-ctl.slt" start=$SECONDS
  printf 'system ok\n./risedev ctl --help > /dev/null\n' >"$warmup"
  ./risedev slt -p $PORT -d dev "$warmup" >"$OUT/warmup-ctl-$name.log" 2>&1 \
    || { echo "FAILED: warm-up of risectl"; tail -20 "$OUT/warmup-ctl-$name.log"; return 1; }
  echo "risectl warm-up before $name: $((SECONDS - start)) s"
  # A session of its own, so that the whole process group (cargo make, sqllogictest) can be
  # stopped.
  setsid ./risedev slt "$@" >"$log" 2>&1 &
  pid=$!
  while kill -0 "$pid" 2>/dev/null; do
    sleep 20
    cur=$(stat -c %s "$log" 2>/dev/null || echo 0)
    if [[ "$cur" != "$size" ]]; then
      size=$cur
      idle=0
      continue
    fi
    idle=$((idle + 20))
    if ((idle >= SLT_STALL_MINUTES * 60)); then
      echo "FAILED: no SLT progress for $SLT_STALL_MINUTES minutes, stalled at:"
      sed 's/\x1b\[[0-9;]*m//g' "$log" | tail -2 | cut -c1-300
      dump_state "$name"
      kill -TERM -- "-$pid" 2>/dev/null
      sleep 10
      kill -KILL -- "-$pid" 2>/dev/null
      wait "$pid" 2>/dev/null
      echo "stopped after $SLT_STALL_MINUTES minutes without progress" >>"$log"
      return 124
    fi
  done
  wait "$pid"
}

# Fails if a process of the cluster panicked.
no_panic() {
  local files
  files=$(grep -a -l "panicked at" .risingwave/log/*.log 2>/dev/null || true)
  if [[ -n "$files" ]]; then
    echo "FAILED: panic in $files"
    grep -a -h -A3 "panicked at" $files | head -20
    return 1
  fi
}

# What `./risedev b` builds, with cargo itself: cargo-make exports CARGO_MAKE_* variables that
# change with each commit (CARGO_MAKE_GIT_HEAD_LAST_COMMIT_HASH, ...), and sccache puts every
# CARGO_* variable in its cache keys, so a build under cargo-make would never hit the cache of an
# earlier commit. Same profile and features as the `build-risingwave` task of Makefile.toml.
step_compile() {
  local what features=(--features rw-static-link)
  [[ $# -gt 0 ]] || set -- rust wasm
  grep -qx 'ENABLE_UDF=true' risedev-components.user.env 2>/dev/null && features+=(--features udf)
  for what in "$@"; do
    case "$what" in
      rust)
        cargo build -p risedev || return 1
        cargo build -p risingwave_cmd_all --profile dev "${features[@]}" || return 1
        use_prebuilt
        ;;
      wasm)
        (
          cd e2e_test/udf/embedded_wasm || exit 1
          rustup target add wasm32-wasip1 && cargo build --release
        ) || return 1
        ls -l "$WASM_MODULE"
        ;;
      *) echo "unknown part: $what"; return 2 ;;
    esac
  done
}

CONNECTOR_TARBALL=java/connector-node/assembly/target/risingwave-connector-1.0.0.tar.gz
WASM_MODULE=e2e_test/udf/embedded_wasm/target/wasm32-wasip1/release/udf.wasm

# risedev links target/debug/risingwave and runs target/debug/risedev-dev without building them.
use_prebuilt() {
  touch risedev-components.user.env
  sed -i '/^ENABLE_BUILD_RUST=/d' risedev-components.user.env
  echo 'ENABLE_BUILD_RUST=false' >>risedev-components.user.env
}

step_pack() {
  local file=${1:?file}
  tar -I 'zstd -T0 -3' -cf "$file" target/debug/risingwave target/debug/risedev-dev \
    "$CONNECTOR_TARBALL" "$WASM_MODULE" || return 1
  ls -l "$file"
}

# The connector node goes where the `build-connector-node` task of risedev puts it, and its
# archive is made newer than its sources so that the task does not build it again.
step_unpack() {
  local file=${1:?file}
  tar -I zstd -xf "$file" || return 1
  rm -rf .risingwave/bin/connector-node
  mkdir -p .risingwave/bin/connector-node
  tar -xf "$CONNECTOR_TARBALL" -C .risingwave/bin/connector-node || return 1
  touch "$CONNECTOR_TARBALL" target/debug/risingwave target/debug/risedev-dev
  use_prebuilt
  target/debug/risingwave --version
}

step_build() {
  fresh selbar-on || return 1
  psql -h localhost -p $PORT -d dev -U root -X -Atc "select version()" || return 1
  ./risedev k >/dev/null 2>&1 || true
}

step_matrix() {
  local profile=$1 rc=0
  fresh "$profile" || return 1
  drop_topics
  matrix_args
  timeout 3000 python3 -I -u scripts/selective_barriers/connector_matrix.py "${MATRIX_ARGS[@]}" 2>&1 \
    | tee "$OUT/matrix-$profile.log" | cut -c1-1200
  rc=${PIPESTATUS[0]}
  # The objects of the upgrade test (upgrade_views.py), in the same cluster.
  if [[ "${UPGRADE_VIEWS:-}" == 1 ]]; then
    step_upgrade_views create || rc=1
  fi
  save_logs "matrix-$profile"
  no_panic || rc=1
  return $rc
}

matrix_args() {
  MATRIX_ARGS=(--port $PORT)
  [[ -n "${KAFKA_BROKER:-}" ]] && MATRIX_ARGS+=(--kafka-broker "$KAFKA_BROKER" --kafka-container "${KAFKA_CONTAINER:-}")
  [[ -n "${MYSQL_HOST:-}" ]] && MATRIX_ARGS+=(--mysql-host "$MYSQL_HOST" --mysql-container "${MYSQL_CONTAINER:-}" --mysql-password "${MYSQL_PASSWORD:-}")
  return 0
}

# Restarts the cluster on the data of the previous run, where only the binaries may have changed.
step_restart() {
  local profile=$1
  ./risedev k >/dev/null 2>&1 || true
  tmux -L risedev kill-server >/dev/null 2>&1 || true
  sleep 5
  # Changes that the CDC sources read once restarted.
  if [[ -f "$OUT/upgrade-views-state.json" && "${UPSTREAM_CHANGES:-1}" == 1 ]]; then
    python3 -I -u scripts/selective_barriers/upgrade_views.py --port $PORT while-stopped || return 1
  fi
  if ! ./risedev d "$profile" >"$OUT/dev-upgrade-$profile.log" 2>&1; then
    echo "FAILED to restart profile $profile with the binary of the current tree"
    tail -40 "$OUT/dev-upgrade-$profile.log"
    return 1
  fi
  # The cluster recovers its streaming jobs after a restart, and refuses DML and webhook rows
  # until then: wait for the end of the recovery before checking the objects.
  local status="" waited=0
  until [[ "$status" == "RUNNING" ]]; do
    if ((waited >= ${RESTART_TIMEOUT:-600})); then
      echo "FAILED: the cluster is not running ${waited}s after the restart (status: ${status:-unreachable})"
      return 1
    fi
    sleep 2
    waited=$((waited + 2))
    status=$(timeout 20 psql -h localhost -p $PORT -d dev -U root -X -q -At -c "select rw_recovery_status()" 2>/dev/null)
    # The status is that of the global recovery: the database may still be recovering after it.
    if [[ "$status" == "RUNNING" ]] && ! timeout 60 psql -h localhost -p $PORT -d dev -U root -X -q -c "flush" >/dev/null 2>&1; then
      status="database recovering"
    fi
  done
  echo "the cluster is running ${waited}s after the restart"
}

# The connectors after a restart; <id> identifies the rows written: another one for each restart
# on the same data.
step_matrix_after() {
  local profile=$1 id=${2:-9000} rc version
  version=$(grep -m1 '^version = ' Cargo.toml | sed 's/version = "\(.*\)"/\1/')
  matrix_args
  timeout 1500 python3 -I -u scripts/selective_barriers/connector_matrix.py "${MATRIX_ARGS[@]}" \
    --after-restart --row-id "$id" --expect-version "$version" 2>&1 \
    | tee "$OUT/after-upgrade-$profile.log" | cut -c1-1200
  rc=${PIPESTATUS[0]}
  return $rc
}

# One phase of upgrade_views.py.
step_upgrade_views() {
  local rc
  timeout 3000 python3 -I -u scripts/selective_barriers/upgrade_views.py --port $PORT "$@" 2>&1 \
    | tee -a "$OUT/upgrade-views-$1.log" | cut -c1-1200
  rc=${PIPESTATUS[0]}
  return $rc
}

step_after_upgrade() {
  local profile=$1 rc=0
  step_restart "$profile" || return 1
  step_matrix_after "$profile" || rc=1
  if [[ -f "$OUT/upgrade-views-state.json" ]]; then
    step_upgrade_views check || rc=1
    step_upgrade_views alter || rc=1
  fi
  save_logs "after-upgrade-$profile"
  no_panic || rc=1
  return $rc
}

# Files of one shard of an SLT suite (slt_shards.py), or the glob of the whole suite.
slt_targets() {
  local root=$1 shard=${2:-} shards=${3:-}
  if [[ -n "$shard" ]]; then
    python3 -I scripts/selective_barriers/slt_shards.py list "$root" "$shards" "$shard"
  else
    echo "./$root/**/*.slt"
  fi
}

# Every file of the shard reached its end ([OK] or a failure), i.e. the run was not cut short.
shard_complete() {
  local log=$1 root=$2 shard=$3 shards=$4
  python3 -I scripts/selective_barriers/slt_shards.py check "$log" "$root" "$shards" "$shard"
}

# The failures of a streaming SLT log that are not in KNOWN_STREAMING_FAILURES, with their
# output. Returns 1 if there is any.
streaming_failures() {
  local log=$1 failed file unexpected=""
  failed=$(sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a '^failed to run' | sed "s/^failed to run \`\(.*\)\`.*/\1/" | sort -u)
  for file in $failed; do
    if grep -qxF "$file" <<<"$KNOWN_STREAMING_FAILURES"; then
      echo "known failure: $file"
    else
      echo "UNEXPECTED failure: $file"
      unexpected+=" $file"
    fi
  done
  [[ -z "$unexpected" ]] && return 0
  for file in $unexpected; do
    sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 "^failed to run \`$file\`" | cut -c1-300 | head -40
  done
  return 1
}

slowest_files() {
  echo "slowest files:"
  sed 's/\x1b\[[0-9;]*m//g' "$@" | grep -a -E '^(\[END\] )?e2e_test.* in [0-9]+ ms' \
    | sed -E 's/^\[END\] //; s/^([^ ]+) .* in ([0-9]+) ms.*/\2 \1/' | sort -rn | head -10 \
    | awk '{printf "  %5d s  %s\n", $1 / 1000, $2}'
}

# The whole suite, or one shard of it: the same files in the same order, on a cluster of its own.
step_streaming() {
  local rc=0 shard=${1:-} shards=${2:-} name=streaming targets
  [[ -n "$shard" ]] && name="streaming-$shard"
  local log="$OUT/slt-$name.log"
  mapfile -t targets < <(slt_targets e2e_test/streaming "$shard" "$shards")
  if [[ ${#targets[@]} -eq 0 ]]; then
    echo "no file in shard $shard of $shards"
    return 0
  fi
  [[ -n "$shard" ]] && echo "shard $shard of $shards: ${#targets[@]} files, ${targets[0]} to ${targets[-1]}"
  fresh selbar-on || return 1
  # The label enables the statement `recover` of a few files (state read back after a recovery).
  # It restarts the jobs of the whole cluster: the files run one at a time.
  run_slt "$name" "$log" -p $PORT -d dev --label can-use-recover "${targets[@]}"
  local slt_rc=$?
  echo "slt exit=$slt_rc ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $slt_rc -eq 124 ]] && rc=1
  slowest_files "$log"
  streaming_failures "$log" || rc=1
  if [[ -n "$shard" ]]; then
    # The minimum number of passed files of a whole run is checked by `merge-slt`.
    shard_complete "$log" e2e_test/streaming "$shard" "$shards" || rc=1
  # The suite must reach its end: a stuck cluster makes sqllogictest fail everything after.
  elif [[ $(grep -a -c '\[OK\]' "$log") -lt 400 ]]; then
    echo "FAILED: fewer than 400 files passed"
    rc=1
  fi
  save_logs "$name"
  no_panic || rc=1
  return $rc
}

step_batch() {
  local rc=0 shard=${1:-} shards=${2:-} name=batch targets
  [[ -n "$shard" ]] && name="batch-$shard"
  local log="$OUT/slt-$name.log"
  mapfile -t targets < <(slt_targets e2e_test/batch "$shard" "$shards")
  if [[ ${#targets[@]} -eq 0 ]]; then
    echo "no file in shard $shard of $shards"
    return 0
  fi
  [[ -n "$shard" ]] && echo "shard $shard of $shards: ${#targets[@]} files, ${targets[0]} to ${targets[-1]}"
  fresh selbar-on || return 1
  run_slt "$name" "$log" -p $PORT -d dev "${targets[@]}" || rc=1
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -80
  if [[ -n "$shard" ]]; then
    shard_complete "$log" e2e_test/batch "$shard" "$shards" || rc=1
  fi
  save_logs "$name"
  no_panic || rc=1
  return $rc
}

# The logs of the shards, in the order of the files, form the log of a whole run.
step_merge_slt() {
  local suite=${1:?suite} shards=${2:?shards} rc=0 i log="$OUT/slt-$1.log"
  : >"$log"
  for i in $(seq 1 "$shards"); do
    if [[ -f "$OUT/slt-$suite-$i.log" ]]; then
      cat "$OUT/slt-$suite-$i.log" >>"$log"
    else
      echo "FAILED: no log for shard $i of $shards"
      rc=1
    fi
  done
  echo "$suite, $shards shards: ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  if [[ "$suite" == streaming ]]; then
    slowest_files "$log"
    streaming_failures "$log" || rc=1
    if [[ $(grep -a -c '\[OK\]' "$log") -lt 400 ]]; then
      echo "FAILED: fewer than 400 files passed"
      rc=1
    fi
  fi
  return $rc
}

step_udf() {
  local rc=0 log="$OUT/slt-udf.log"
  fresh selbar-on || return 1
  run_slt udf "$log" -p $PORT -d dev \
    './e2e_test/streaming/impure_expr_materialize.slt' \
    './e2e_test/streaming/udf_purity_fork.slt' \
    './e2e_test/udf/tests/scalar/javascript.slt' \
    './e2e_test/udf/tests/scalar/python.slt' \
    './e2e_test/udf/tests/scalar/wasm.slt' \
    './e2e_test/udf/tests/scalar/wasm_volatility.slt' || rc=1
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -100
  save_logs udf
  no_panic || rc=1
  return $rc
}

step_sink_into_table() {
  local rc=0 log="$OUT/slt-sink-into-table.log"
  fresh selbar-on || return 1
  run_slt sink-into-table "$log" -p $PORT -d dev './e2e_test/sink/sink_into_table/*.slt' || rc=1
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -60
  save_logs sink-into-table
  no_panic || rc=1
  return $rc
}

# SLT files of Postgres CDC that need an upstream Postgres with wal_level = logical. Not listed: the
# files of `step_cdc_native_engine`.
CDC_POSTGRES_SLT=(
  ./e2e_test/source_inline/cdc/postgres/postgres_primary_key_include.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_native_engine.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_native_engine_validate.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_native_engine_primary_key_include.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_alter_table_keeps_rows.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_alter_table_during_backfill.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_auto_schema_change_keeps_rows.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_auto_schema_change_type_compat.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_corner_schema_change.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_backfill_key_collation.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_backfill_split_bounds.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_backfill_split_outside_ddl_lock.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_native_engine_default.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_native_engine_session_settings.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_default_time_precision_mode.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_null_with_default.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_publication_reuse.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_quoted_column_identifier.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_schema_change_star_view.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_select_privilege.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_variant_reject.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_native_engine_switch_slot.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_native_engine_clone_cut.slt
  ./e2e_test/source_inline/cdc/postgres/postgres_native_engine_fence_deadline.slt
)

step_cdc_postgres() {
  local rc=0 log="$OUT/slt-cdc-postgres.log"
  [[ -n "${PGHOST:-}" ]] || { echo "skipped: no Postgres"; return 0; }
  [[ $# -gt 0 ]] || set -- "${CDC_POSTGRES_SLT[@]}"
  fresh selbar-on || return 1
  run_slt cdc-postgres "$log" -p $PORT -d dev "$@" || rc=1
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -60
  save_logs cdc-postgres
  no_panic || rc=1
  return $rc
}

# `recover` acts on the whole cluster: the first file is alone on it while it runs. Without the label,
# its `recover` statements would be skipped.
step_cdc_native_engine() {
  local profile=${1:?profile} rc=0
  local log="$OUT/slt-cdc-native-engine-$profile.log"
  fresh "$profile" || return 1
  run_slt "cdc-native-engine-$profile" "$log" -p $PORT -d dev --label can-use-recover \
    './e2e_test/source_inline/cdc/postgres/postgres_native_engine_recovery.slt.serial' \
    './e2e_test/source_inline/cdc/postgres/postgres_native_engine_extensions.slt' || rc=1
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -60
  save_logs "cdc-native-engine-$profile"
  no_panic || rc=1
  return $rc
}

step_sink_chaos() {
  local rc=0
  [[ -n "${PGHOST:-}" ]] || { echo "skipped: no Postgres"; return 0; }
  fresh selbar-on || return 1
  python3 -I -u scripts/selective_barriers/sink_chaos_test.py --profile selbar-on --port $PORT \
    --rounds "$ROUNDS" --seed "$SEED" >"$OUT/sink-chaos.log" 2>&1 || rc=1
  tail -5 "$OUT/sink-chaos.log" | cut -c1-300
  save_logs sink-chaos
  no_panic || rc=1
  return $rc
}

# Rows updated then deleted in one epoch while a Postgres upsert sink reads its log store back
# from the storage (upstream #27756): the sink lags, or the cluster recovers.
step_sink_final_delete() {
  local rc=0 log="$OUT/slt-sink-final-delete.log"
  [[ -n "${PGHOST:-}" ]] || { echo "skipped: no Postgres"; return 0; }
  fresh selbar-on || return 1
  run_slt sink-final-delete "$log" -p $PORT -d dev \
    './e2e_test/sink/bug_fixes/upsert_final_delete_lagging.slt' \
    './e2e_test/sink/bug_fixes/upsert_final_delete_recovery.slt.serial' || rc=1
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -60
  save_logs sink-final-delete
  no_panic || rc=1
  return $rc
}

# Changelog over a singleton input. The file runs `recover`, which acts on the whole cluster:
# alone on its node.
step_changelog_recovery() {
  local rc=0 log="$OUT/slt-changelog-recovery.log"
  fresh selbar-on || return 1
  run_slt changelog-recovery "$log" -p $PORT -d dev \
    './e2e_test/streaming/changelog_singleton_recovery.slt.serial' || rc=1
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -60
  save_logs changelog-recovery
  no_panic || rc=1
  return $rc
}

# Sinks downstream of the switch-over of an in-place alteration: an HTTP sink posts to a local
# mock server, started here outside `risedev slt` and stopped after, so that nothing it keeps
# open outlives the file.
# Postgres sinks that read an altered view directly are tested when a Postgres is available.
step_sink_alter_in_place() {
  local rc=0 log="$OUT/slt-sink-alter-in-place.log" body=/tmp/rw_alter_in_place_sinks_body.txt pid
  fresh selbar-on || return 1
  : >"$body"
  python3 e2e_test/sink/http_sink_mock_server.py "$body" 18093 </dev/null >"$OUT/http-mock-alter-in-place.log" 2>&1 &
  pid=$!
  local files=(./e2e_test/sink/alter_in_place_sinks.slt)
  if [[ -n "${PGHOST:-}" ]]; then
    files+=(./e2e_test/sink/alter_in_place_view_sinks_postgres.slt
      ./e2e_test/sink/alter_in_place_altered_sink_postgres.slt)
  else
    echo "no Postgres: the SLT of Postgres targets are skipped"
  fi
  run_slt sink-alter-in-place "$log" -p $PORT -d dev "${files[@]}" || rc=1
  # The SIGTERM handler of the mock server can hang: kill it outright.
  kill -9 "$pid" 2>/dev/null || true
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -60
  save_logs sink-alter-in-place
  no_panic || rc=1
  return $rc
}

# Backfills through joins and materialized aggregations, and changes of the parallelism of a
# running backfill, on three compute nodes as in ci/scripts/run-backfill-tests.sh. Left out:
# `e2e_test/backfill/reschedule/locality_provider.slt` needs risingwavelabs/risingwave#27020, not
# backported. Without it `backfill_rate_limit` does not slow the locality provider down, and the
# file waits in vain for a backfill that is half finished
# (docs/fork/corrections/backfill-reschedule-finished-vnodes.md).
step_backfill() {
  local profile=${1:?profile} rc=0
  local log="$OUT/slt-backfill-$profile.log"
  fresh "$profile" || return 1
  run_slt "backfill-$profile" "$log" -p $PORT -d dev \
    './e2e_test/backfill/locality_backfill/materialized_agg.slt' \
    './e2e_test/backfill/locality_backfill/through_joins.slt' \
    './e2e_test/backfill/reschedule/arrangement_backfill.slt' || rc=1
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -60
  save_logs "backfill-$profile"
  no_panic || rc=1
  return $rc
}

# A switch epoch whose diff is larger than the memory of the compute node (1 GiB in the profile
# alter-giant-epoch). The file runs for a long time without output: a longer stall limit.
step_alter_giant_epoch() {
  local rc=0 log="$OUT/slt-alter-giant-epoch.log" SLT_STALL_MINUTES=$((SLT_STALL_MINUTES > 90 ? SLT_STALL_MINUTES : 90))
  export GIANT_EPOCH_ROWS=${GIANT_EPOCH_ROWS:-2500000}
  fresh alter-giant-epoch || return 1
  echo "rows: $GIANT_EPOCH_ROWS"
  run_slt alter-giant-epoch "$log" -p $PORT -d dev './e2e_test/alter_in_place_giant_epoch/giant_epoch.slt' || rc=1
  cat /tmp/rw_giant_epoch_report.txt 2>/dev/null
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -60
  save_logs alter-giant-epoch
  cp /tmp/rw_giant_epoch_report.txt "$OUT/" 2>/dev/null || true
  rm -rf /tmp/rw_giant_epoch_sink
  no_panic || rc=1
  return $rc
}

# A Postgres sink on one compute node, held by the slot of a CDC source on the other one: the
# first file, a restart of the whole cluster on the same data (the compute nodes get the slots
# from the meta node again), then the second file.
step_sink_wal_cluster() {
  local rc=0 log="$OUT/slt-sink-wal-cluster.log" status="" waited=0
  [[ -n "${PGHOST:-}" ]] || { echo "skipped: no Postgres"; return 0; }
  fresh selbar-on-2cn || return 1
  run_slt sink-wal-cluster "$log" -p $PORT -d dev \
    './e2e_test/sink/postgres_wal_retention_cluster.slt' || rc=1
  if [[ $rc -eq 0 ]]; then
    save_logs sink-wal-cluster-before-restart
    ./risedev k >/dev/null 2>&1 || true
    tmux -L risedev kill-server >/dev/null 2>&1 || true
    sleep 5
    if ! ./risedev d selbar-on-2cn >"$OUT/dev-sink-wal-cluster-restart.log" 2>&1; then
      echo "FAILED to restart profile selbar-on-2cn"
      tail -40 "$OUT/dev-sink-wal-cluster-restart.log"
      return 1
    fi
    until [[ "$status" == "RUNNING" ]]; do
      if ((waited >= 600)); then
        echo "FAILED: the cluster is not running ${waited}s after the restart (status: ${status:-unreachable})"
        return 1
      fi
      sleep 2
      waited=$((waited + 2))
      status=$(psql -h localhost -p $PORT -d dev -U root -X -q -At -c "select rw_recovery_status()" 2>/dev/null)
    done
    echo "the cluster is running ${waited}s after the restart"
    run_slt sink-wal-cluster-restart "$log.restart" -p $PORT -d dev \
      './e2e_test/sink/postgres_wal_retention_cluster_restart.slt' || rc=1
    cat "$log.restart" >>"$log"
  fi
  echo "ok=$(grep -a -c '\[OK\]' "$log") failed=$(grep -a -c '\[FAILED\]' "$log")"
  [[ $rc -eq 0 ]] || sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -A25 '^failed to run' | cut -c1-300 | head -60
  save_logs sink-wal-cluster
  no_panic || rc=1
  return $rc
}

# The simulation tests are built and run as upstream CI does (ci/scripts/build-simulation.sh,
# ci/scripts/deterministic-it-test.sh, `sit-test` in Makefile.toml): cargo nextest on the crate
# risingwave_simulation with `--cfg madsim`, one process per test (the fail points are global to
# a process), the seed in MADSIM_TEST_SEED. The dev profile of the other jobs is used instead of
# `ci-sim`: the compiler cache of the other jobs keeps its settings and debug assertions stay on.
MADSIM_TARGET_DIR=${MADSIM_TARGET_DIR:-$PWD/target/sim}
madsim_nextest() {
  CARGO_TARGET_DIR=$MADSIM_TARGET_DIR cargo nextest run \
    --config "target.'cfg(all())'.rustflags = ['--cfg=madsim']" \
    -p risingwave_simulation --test integration_tests "$@"
}

step_madsim_compile() {
  madsim_nextest --no-run
}

step_madsim_alter() {
  local seeds=${*:-${MADSIM_SEEDS:-1 2 3}} seed rc=0 log ran min=${MADSIM_ALTER_MIN_TESTS:-117}
  local partition=${MADSIM_PARTITION:-1/1} part parts
  if [[ ! "$partition" =~ ^([1-9][0-9]*)/([1-9][0-9]*)$ ]]; then
    echo "MADSIM_PARTITION: expected i/n, got $partition"
    return 1
  fi
  part=${BASH_REMATCH[1]} parts=${BASH_REMATCH[2]}
  # The tests i, i + n, i + 2n... out of $min.
  min=$(((min - part + parts) / parts))
  for seed in $seeds; do
    log="$OUT/madsim-alter-seed-$seed-part-$part.log"
    echo "== seed $seed, part $partition"
    MADSIM_TEST_SEED=$seed RUST_LOG=${RUST_LOG:-info} madsim_nextest --profile ci-sim \
      --no-fail-fast -j "${MADSIM_JOBS:-4}" --partition "count:$partition" \
      -E 'test(/^recovery::alter_/) + test(=sink::basic::test_coordinated_sink_with_singleton_input)' \
      >"$log" 2>&1 || rc=1
    # The lines of the tests (PASS, FAIL, SLOW...) and the summary; the output of the failed
    # tests stays in the log.
    sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -E '^ *(PASS|FAIL|SIGSEGV|SIGABRT|TIMEOUT|LEAK) |^ *Summary|^error' | cut -c1-200
    ran=$(sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -oE '[0-9]+ tests? run' | tail -1 | grep -oE '^[0-9]+')
    if [[ "${ran:-0}" -lt "$min" ]]; then
      echo "seed $seed, part $partition: ${ran:-0} tests run, expected at least $min"
      rc=1
    fi
    echo "seed $seed, part $partition: tests run ${ran:-0}, failed $(sed 's/\x1b\[[0-9;]*m//g' "$log" | grep -a -cE '^ *(FAIL|SIGSEGV|SIGABRT|TIMEOUT) ')"
  done
  return $rc
}

step_suite() {
  local rc=0
  drop_slots
  scripts/selective_barriers/run_tests.sh "$ROUNDS" "$SEED" >"$OUT/suite.log" 2>&1 || rc=1
  grep -a "^===\|PASSED\|FAILED\|seed=\|rounds" "$OUT/suite.log" | cut -c1-200 | tail -40
  [[ $rc -eq 0 ]] || tail -30 "$OUT/suite.log" | cut -c1-300
  save_logs suite
  return $rc
}

step=${1:-}
shift || true
case "$step" in
  build) step_build ;;
  compile) step_compile "$@" ;;
  pack) step_pack "$@"; exit $? ;;
  unpack) step_unpack "$@"; exit $? ;;
  merge-slt) step_merge_slt "$@"; exit $? ;;
  matrix) step_matrix "${1:?profile}" ;;
  streaming) step_streaming "$@" ;;
  batch) step_batch "$@" ;;
  udf) step_udf ;;
  after-upgrade) step_after_upgrade "${1:?profile}" ;;
  # These leave the cluster running for the next step.
  fresh) fresh "${1:?profile}"; exit $? ;;
  restart) step_restart "${1:?profile}"; exit $? ;;
  matrix-after) step_matrix_after "$@"; exit $? ;;
  upgrade-views) step_upgrade_views "$@"; exit $? ;;
  sink-into-table) step_sink_into_table ;;
  cdc-postgres) step_cdc_postgres "$@" ;;
  cdc-native-engine) step_cdc_native_engine "$@" ;;
  sink-chaos) step_sink_chaos ;;
  sink-final-delete) step_sink_final_delete ;;
  changelog-recovery) step_changelog_recovery ;;
  sink-wal-cluster) step_sink_wal_cluster ;;
  sink-alter-in-place) step_sink_alter_in_place ;;
  backfill) step_backfill "$@" ;;
  alter-giant-epoch) step_alter_giant_epoch ;;
  suite) step_suite ;;
  madsim-compile) step_madsim_compile; exit $? ;;
  madsim-alter) step_madsim_alter "$@"; exit $? ;;
  *) sed -n '2,65p' "$0"; exit 2 ;;
esac
rc=$?
./risedev k >/dev/null 2>&1 || true
exit $rc
