#!/usr/bin/env bash
# End-to-end check of restoring a hot backup as a clone with copy-on-write storage.
#
# 1. Parent P (single node, local fs storage) creates a table and a materialized view, takes a
#    meta backup, then keeps writing after the backup.
# 2. P is stopped (single nodes use fixed ports, so P and the clone run one after the other) and its
#    data directory is fingerprinted (path, size and SHA-256 of every file).
# 3. The backup is restored as a clone C (`restore-meta --as-clone`) into an empty meta store with
#    its own data directory. The base threshold covers P's current object id sequence.
# 4. C starts, reads the data of the backup from P's directory, writes new data into its own
#    directory, compacts, and runs a full GC with no retention.
# 5. Checks: C sees the backup data plus its own writes; P's directory is byte for byte unchanged;
#    every object in C's own directory has an id above the threshold; P restarts and sees its own
#    data (backup data plus the writes after the backup), not the clone's.
#
# Usage: clone_storage_e2e.sh <risingwave binary> <output dir>
# Needs `psql` and `python3`. Starts `risingwave single-node` on the default ports.
set -uo pipefail

BIN=$1
OUT=$2
ROWS=${ROWS:-5000}
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
P="$OUT/parent"
C="$OUT/clone"
rm -rf "$P" "$C"
mkdir -p "$P" "$C"
# Short retention so that the GC of the clone deletes everything it considers garbage.
printf '[meta]\nmin_sst_retention_time_sec = 0\nvacuum_interval_sec = 5\n' > "$OUT/rw.toml"

NODE=
cleanup() { [ -n "$NODE" ] && kill -9 "$NODE" 2>/dev/null; true; }
trap cleanup EXIT

PSQL=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q)
export RW_META_ADDR=http://127.0.0.1:5690
log() { echo "$(date +%s) $*" | tee -a "$OUT/events.log"; }
fail() { log "FAILED: $*"; exit 1; }
q() { "${PSQL[@]}" -t -A -c "$1"; }
start_node() {
  # <store dir> <log name>
  "$BIN" single-node --store-directory "$1" --config-path "$OUT/rw.toml" > "$OUT/$2.log" 2>&1 &
  NODE=$!
  for _ in $(seq 1 180); do
    "${PSQL[@]}" -c 'select 1' > /dev/null 2>&1 && return 0
    kill -0 "$NODE" 2>/dev/null || break
    sleep 1
  done
  tail -50 "$OUT/$2.log" >&2
  return 1
}
stop_node() {
  kill "$NODE" 2>/dev/null
  for _ in $(seq 1 60); do kill -0 "$NODE" 2>/dev/null || break; sleep 1; done
  kill -9 "$NODE" 2>/dev/null
  wait "$NODE" 2>/dev/null
  NODE=
}
fingerprint() {
  # <dir> <output file>
  python3 -I - "$1" > "$2" <<'EOF'
import hashlib, os, sys
root = sys.argv[1]
for d, _, files in sorted(os.walk(root)):
    for f in sorted(files):
        p = os.path.join(d, f)
        h = hashlib.sha256(open(p, 'rb').read()).hexdigest()
        print(os.path.relpath(p, root), os.path.getsize(p), h)
EOF
}
sqlite_query() {
  # <db> <query>: prints the first column of every row
  python3 -I - "$1" "$2" <<'EOF'
import sqlite3, sys
con = sqlite3.connect(sys.argv[1])
for row in con.execute(sys.argv[2]):
    print(row[0])
EOF
}

# 1. Parent.
start_node "$P/store" parent1 || fail "parent did not start"
"${PSQL[@]}" <<EOF || fail "parent setup"
create table t (id int primary key, v int);
insert into t select g, g % 13 from generate_series(1, $ROWS) g;
create materialized view m as select count(*) c, sum(v) s from t;
flush;
EOF
EXPECTED_BACKUP=$(q "select c || ',' || s from m")
SNAPSHOT=$(q "backup" | tail -n 1 | tr -d ' ')
[ -n "$SNAPSHOT" ] || fail "no backup id"
log "backup $SNAPSHOT taken, m = $EXPECTED_BACKUP"
# The parent keeps writing after the backup.
"${PSQL[@]}" <<EOF || fail "parent writes after the backup"
insert into t select g, g % 13 from generate_series($ROWS + 1, 2 * $ROWS) g;
flush;
EOF
EXPECTED_PARENT=$(q "select c || ',' || s from m")
stop_node
PARENT_SEQ=$(sqlite_query "$P/store/meta_store/single_node.db" \
  "select seq from hummock_sequence where name = 'sstable_object'")
log "parent stopped, m = $EXPECTED_PARENT, parent sstable_object sequence = $PARENT_SEQ"
fingerprint "$P/store/state_store" "$OUT/parent-before.txt"

# 2. Restore as a clone into an empty meta store.
mkdir -p "$C/store/meta_store" "$C/store/state_store"
CLONE_DB="$C/store/meta_store/single_node.db"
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
"$BIN" risectl meta restore-meta \
  --meta-store-type sqlite --sql-endpoint "$CLONE_DB" \
  --meta-snapshot-id "$SNAPSHOT" \
  --backup-storage-url "fs://$P/store/state_store" --backup-storage-directory hummock_001/backup \
  --hummock-storage-url "fs://$C/store/state_store" --hummock-storage-directory hummock_001 \
  --overwrite-hummock-storage-endpoint \
  --overwrite-backup-storage-url "fs://$C/store/state_store" \
  --overwrite-backup-storage-directory hummock_001/backup \
  --as-clone --clone-base-object-id-floor "$PARENT_SEQ" --clone-base-scan-object-ids \
  --validate-integrity > "$OUT/restore.log" 2>&1 || { tail -30 "$OUT/restore.log"; fail "restore as clone"; }
THRESHOLD=$(sqlite_query "$CLONE_DB" \
  "select value from system_parameter where name = 'clone_base_max_object_id'")
CLONE_SEQ=$(sqlite_query "$CLONE_DB" "select seq from hummock_sequence where name = 'sstable_object'")
log "restored as clone: threshold = $THRESHOLD, clone sstable_object sequence = $CLONE_SEQ"
[ "$THRESHOLD" -ge "$PARENT_SEQ" ] || fail "threshold below the parent's sequence"
[ "$CLONE_SEQ" -gt "$THRESHOLD" ] || fail "clone sequence not above the threshold"

# 3. Clone.
start_node "$C/store" clone1 || fail "clone did not start"
GOT=$(q "select c || ',' || s from m")
[ "$GOT" = "$EXPECTED_BACKUP" ] || fail "clone reads m = $GOT, expected $EXPECTED_BACKUP"
[ "$(q "select count(*) from t")" = "$ROWS" ] || fail "clone reads a wrong row count"
# Batch reads work as soon as the frontend is up; DML waits until the streaming jobs are
# recovered. The statements are idempotent (primary key), so retry them until then.
WRITTEN=no
for _ in $(seq 1 120); do
  if "${PSQL[@]}" > "$OUT/clone-writes.log" 2>&1 <<EOF
insert into t select g, 1 from generate_series(10 * $ROWS + 1, 11 * $ROWS) g;
delete from t where id <= $ROWS / 2;
flush;
EOF
  then
    WRITTEN=yes
    break
  fi
  sleep 1
done
[ "$WRITTEN" = yes ] || { cat "$OUT/clone-writes.log"; fail "clone writes"; }
EXPECTED_CLONE=$(q "select count(*) || ',' || sum(v) from t")
"$BIN" risectl hummock trigger-manual-compaction -c 2 -l 0 > "$OUT/compaction.log" 2>&1 \
  || log "manual compaction request failed (ignored)"
sleep 20
"$BIN" risectl hummock trigger-full-gc -s 0 > "$OUT/full-gc.log" 2>&1 || fail "full GC request"
sleep 40
GOT=$(q "select c || ',' || s from m")
[ "$GOT" = "$EXPECTED_CLONE" ] || fail "clone m = $GOT after its writes, expected $EXPECTED_CLONE"
GOT=$(q "select count(*) || ',' || sum(v) from t")
[ "$GOT" = "$EXPECTED_CLONE" ] || fail "clone t = $GOT after GC, expected $EXPECTED_CLONE"
stop_node
log "clone checked: m = $EXPECTED_CLONE"

# 4. The parent's directory is untouched, and the clone only wrote ids above the threshold.
fingerprint "$P/store/state_store" "$OUT/parent-after.txt"
diff "$OUT/parent-before.txt" "$OUT/parent-after.txt" > "$OUT/parent-diff.txt" \
  || fail "the parent's directory changed: see parent-diff.txt"
OWN_IDS=$(find "$C/store/state_store/hummock_001" -name '*.data' | sed -E 's#.*/([0-9]+)\.data$#\1#' | sort -n)
OWN_COUNT=$(echo "$OWN_IDS" | grep -c . || true)
MIN_OWN=$(echo "$OWN_IDS" | head -n 1)
log "clone own objects: $OWN_COUNT, lowest id ${MIN_OWN:-none}"
[ "$OWN_COUNT" -gt 0 ] || fail "the clone wrote no object in its own directory"
[ "$MIN_OWN" -gt "$THRESHOLD" ] || fail "the clone wrote object $MIN_OWN at or below the threshold"

# 5. The parent restarts on its own data.
start_node "$P/store" parent2 || fail "parent did not restart"
GOT=$(q "select c || ',' || s from m")
[ "$GOT" = "$EXPECTED_PARENT" ] || fail "parent m = $GOT after the clone ran, expected $EXPECTED_PARENT"
stop_node

log "PASSED: backup=$SNAPSHOT threshold=$THRESHOLD parent_seq=$PARENT_SEQ clone_objects=$OWN_COUNT"
