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
# 6. Repatriation: C copies the base objects it still references (including the ones pinned by a
#    backup C took while reading from the base) into its own directory, as a throttled background
#    job followed from `rw_clone_base_repatriation_status`. C restarts while the job runs (the new
#    meta leader is idle), a new job resumes the work and is polled to completion with risectl;
#    a unary run then copies nothing, and C switches to no-base mode. P's directory is still
#    unchanged.
# 7. P's directory is deleted entirely. C restarts without base layer, reads everything, writes,
#    compacts and collects garbage.
# 8. At most one base layer: a backup C took while it had a base cannot be restored as a clone;
#    a backup taken after the switch can, and all its objects are in C's directory.
# Protection of the backup of the clone on P (along the way): P refuses to delete it (risectl and
# SQL) or to move its backup storage while C has its base layer; a stale protection is released
# for every holder; the restore refuses an unprotected backup
# (unless `--clone-base-allow-unprotected`); after the detach and the stop of C, P releases the protection and deletes the backup.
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
# Short retention so that the GC of the clone deletes everything it considers garbage (the full
# GCs run at least 20 s after the objects they collect became garbage). Not 0: a commit rejects
# objects older than the retention, which would make the writes fail at random.
printf '[meta]\nmin_sst_retention_time_sec = 10\nvacuum_interval_sec = 5\n' > "$OUT/rw.toml"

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
create table cold (id int primary key, v varchar);
insert into cold select g, 'cold-' || g from generate_series(1, $ROWS) g;
flush;
EOF
EXPECTED_COLD=$(q "select count(*) || ',' || sum(length(v)) from cold")
EXPECTED_BACKUP=$(q "select c || ',' || s from m")
SNAPSHOT=$(q "backup" | tail -n 1 | tr -d ' ')
[ -n "$SNAPSHOT" ] || fail "no backup id"
log "backup $SNAPSHOT taken, m = $EXPECTED_BACKUP"
# The backup of the clone is protected against deletion on the parent (here after the backup;
# `backup-meta --protect-for` does both at once, see the stale backup below).
"$BIN" risectl meta protect-meta-snapshot --snapshot-id "$SNAPSHOT" --holder storage-e2e-clone \
  > "$OUT/protect.log" 2>&1 || { cat "$OUT/protect.log"; fail "protect the backup"; }
[ "$(q "select array_to_string(protected_by, ',') from rw_catalog.rw_meta_snapshot where meta_snapshot_id = $SNAPSHOT")" = storage-e2e-clone ] \
  || fail "the backup is not protected"
# A backup protected for a clone that will never release it (stale protection), and an
# unprotected backup.
STALE=$("$BIN" risectl meta backup-meta --protect-for stale-clone 2> "$OUT/backup-stale.log" | tail -n 1)
[ -n "$STALE" ] || { cat "$OUT/backup-stale.log"; fail "no stale backup id"; }
[ "$(q "select array_to_string(protected_by, ',') from rw_catalog.rw_meta_snapshot where meta_snapshot_id = $STALE")" = stale-clone ] \
  || fail "backup-meta --protect-for did not protect the backup"
UNPROTECTED=$(q "backup" | tail -n 1 | tr -d ' ')
log "backups: $SNAPSHOT protected for the clone, $STALE protected for a stale clone, $UNPROTECTED unprotected"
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
  --meta-snapshot-id "$UNPROTECTED" \
  --backup-storage-url "fs://$P/store/state_store" --backup-storage-directory hummock_001/backup \
  --hummock-storage-url "fs://$C/store/state_store" --hummock-storage-directory hummock_001 \
  --overwrite-hummock-storage-endpoint \
  --overwrite-backup-storage-url "fs://$C/store/state_store" \
  --overwrite-backup-storage-directory hummock_001/backup \
  --as-clone > "$OUT/restore-unprotected.log" 2>&1 \
  && fail "a clone was restored from an unprotected backup"
grep -q "is not protected against deletion" "$OUT/restore-unprotected.log" \
  || { tail -20 "$OUT/restore-unprotected.log"; fail "unexpected error of the unprotected restore"; }
grep -q "risectl meta protect-meta-snapshot --snapshot-id $UNPROTECTED --holder" "$OUT/restore-unprotected.log" \
  || { tail -20 "$OUT/restore-unprotected.log"; fail "the refusal does not tell how to protect the backup"; }
[ "$(sqlite_query "$CLONE_DB" "select count(*) from system_parameter")" = 0 ] \
  || fail "the refused restore wrote into the meta store"
# The opt-out (dry run only).
"$BIN" risectl meta restore-meta \
  --meta-store-type sqlite --sql-endpoint "$CLONE_DB" \
  --meta-snapshot-id "$UNPROTECTED" \
  --backup-storage-url "fs://$P/store/state_store" --backup-storage-directory hummock_001/backup \
  --hummock-storage-url "fs://$C/store/state_store" --hummock-storage-directory hummock_001 \
  --overwrite-hummock-storage-endpoint \
  --overwrite-backup-storage-url "fs://$C/store/state_store" \
  --overwrite-backup-storage-directory hummock_001/backup \
  --as-clone --clone-base-allow-unprotected --dry-run > "$OUT/restore-opt-out.log" 2>&1 \
  || { tail -20 "$OUT/restore-opt-out.log"; fail "the opt-out of the protection is refused"; }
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
grep -q "from the clone base layer" "$OUT/clone1.log" || fail "the clone does not log its base layer"
# A backup of the clone taken while it reads from the base pins base objects.
CLONE_BACKUP=$(q "backup" | tail -n 1 | tr -d ' ')
[ -n "$CLONE_BACKUP" ] || fail "no clone backup id"
"$BIN" risectl meta protect-meta-snapshot --snapshot-id "$CLONE_BACKUP" --holder grandchild \
  > "$OUT/protect-clone-backup.log" 2>&1 || { cat "$OUT/protect-clone-backup.log"; fail "protect the clone's backup"; }
log "clone backup $CLONE_BACKUP taken while reading from the base layer"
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
# The clone still has its base layer: the parent refuses to delete its backup, by every path,
# and to move its backup storage away from it.
"$BIN" risectl meta delete-meta-snapshots --snapshot-ids "$SNAPSHOT" > "$OUT/delete-refused.log" 2>&1 \
  && fail "the parent deleted the backup of the clone (risectl)"
grep -q "meta snapshot $SNAPSHOT is protected by: storage-e2e-clone" "$OUT/delete-refused.log" \
  || { cat "$OUT/delete-refused.log"; fail "unexpected error of the refused deletion (risectl)"; }
grep -q "release-meta-snapshot --snapshot-id $SNAPSHOT --holder storage-e2e-clone" "$OUT/delete-refused.log" \
  || { cat "$OUT/delete-refused.log"; fail "the refusal does not tell how to release the protection"; }
q "delete meta snapshots $UNPROTECTED, $SNAPSHOT" > "$OUT/delete-refused-sql.log" 2>&1 \
  && fail "the parent deleted the backup of the clone (SQL)"
grep -q "protected by: storage-e2e-clone" "$OUT/delete-refused-sql.log" \
  || { cat "$OUT/delete-refused-sql.log"; fail "unexpected error of the refused deletion (SQL)"; }
# Refused as a whole: the unprotected backup of the same statement is still there.
[ "$(q "select count(*) from rw_catalog.rw_meta_snapshot where meta_snapshot_id in ($SNAPSHOT, $UNPROTECTED)")" = 2 ] \
  || fail "a refused deletion deleted a backup"
q "alter system set backup_storage_directory to 'hummock_001/backup2'" > "$OUT/alter-backup-dir.log" 2>&1 \
  && fail "the parent moved its backup storage away from protected backups"
grep -q "protected" "$OUT/alter-backup-dir.log" \
  || { cat "$OUT/alter-backup-dir.log"; fail "unexpected error of the refused backup storage change"; }
"$BIN" risectl meta list-meta-snapshots > "$OUT/list-snapshots.log" 2>&1 \
  || { cat "$OUT/list-snapshots.log"; fail "list meta snapshots"; }
grep -q "snapshot $SNAPSHOT .*protected_by \[storage-e2e-clone" "$OUT/list-snapshots.log" \
  || { cat "$OUT/list-snapshots.log"; fail "list-meta-snapshots does not show the protection"; }
# A stale protection (its clone is gone) is released for every holder, then the backup goes.
q "delete meta snapshots $STALE" > "$OUT/delete-stale-refused.log" 2>&1 \
  && fail "the parent deleted the stale protected backup"
"$BIN" risectl meta release-meta-snapshot --snapshot-id "$STALE" --all-holders > "$OUT/release-stale.log" 2>&1 \
  || { cat "$OUT/release-stale.log"; fail "release the stale protection"; }
grep -q "released stale-clone" "$OUT/release-stale.log" || { cat "$OUT/release-stale.log"; fail "stale protection not released"; }
q "delete meta snapshots $STALE, $UNPROTECTED" > "$OUT/delete-stale.log" 2>&1 \
  || { cat "$OUT/delete-stale.log"; fail "delete the released stale backup"; }
[ "$(q "select string_agg(meta_snapshot_id::varchar, ',') from rw_catalog.rw_meta_snapshot")" = "$SNAPSHOT" ] \
  || fail "unexpected backups left on the parent: $(q "select string_agg(meta_snapshot_id::varchar, ',') from rw_catalog.rw_meta_snapshot")"
log "protection checked on the parent: deletion of backup $SNAPSHOT refused, stale protection of $STALE released"
stop_node
# Reference state of the parent's directory for the repatriation (the parent wrote when it ran).
fingerprint "$P/store/state_store" "$OUT/parent-before-repatriation.txt"

# 6. Repatriation and switch to no-base mode.
field() { grep -oE "$1: [0-9a-z]+" "$2" | head -n 1 | sed 's/.*: //'; }
start_node "$C/store" clone2 || fail "clone did not restart"
"$BIN" risectl hummock trigger-manual-compaction -c 2 -l 0 > "$OUT/compaction2.log" 2>&1 \
  || log "manual compaction request failed (ignored)"
sleep 10
"$BIN" risectl hummock repatriate-clone-base --dry-run > "$OUT/repatriate-dry-run.log" 2>&1 \
  || { cat "$OUT/repatriate-dry-run.log"; fail "repatriation dry run"; }
TOTAL_BYTES=$(field total_bytes "$OUT/repatriate-dry-run.log")
[ "${TOTAL_BYTES:-0}" -gt 0 ] || { cat "$OUT/repatriate-dry-run.log"; fail "dry run found no bytes"; }
# Booleans concatenated into text read `true` / `false`.
# Background job, throttled so that it lasts about 20 s, followed from SQL and risectl.
status_sql() {
  q "select $1 from rw_catalog.rw_clone_base_repatriation_status"
}
[ "$(status_sql "state || ',' || has_base_layer")" = "idle,true" ] \
  || fail "unexpected repatriation status before the job: $(status_sql 'state')"
"$BIN" risectl hummock repatriate-clone-base --background --concurrency 1 \
  --max-bytes-per-second $((TOTAL_BYTES / 20 + 1)) > "$OUT/repatriate-start.log" 2>&1 \
  || { cat "$OUT/repatriate-start.log"; fail "start the repatriation job"; }
[ "$(field started "$OUT/repatriate-start.log")" = true ] \
  || { cat "$OUT/repatriate-start.log"; fail "the repatriation job did not start"; }
# Starting again while it runs is a no-op.
"$BIN" risectl hummock repatriate-clone-base --background > "$OUT/repatriate-start-again.log" 2>&1 \
  || { cat "$OUT/repatriate-start-again.log"; fail "start the repatriation job again"; }
[ "$(field started "$OUT/repatriate-start-again.log")" = false ] \
  || { cat "$OUT/repatriate-start-again.log"; fail "a second repatriation job started"; }
PROCESSED=0
for _ in $(seq 1 60); do
  STATUS=$(status_sql "state || ',' || processed_objects || ',' || total_objects")
  echo "$(date +%s) $STATUS" >> "$OUT/repatriation-progress.log"
  PROCESSED=$(echo "$STATUS" | cut -d, -f2)
  [ "${STATUS%%,*}" = running ] && [ "$PROCESSED" -gt 0 ] && break
  sleep 1
done
[ "${STATUS%%,*}" = running ] && [ "$PROCESSED" -gt 0 ] \
  || fail "the throttled repatriation job is not seen running with progress: $STATUS"
# The base cannot be detached while the job runs.
"$BIN" risectl hummock detach-clone-base > "$OUT/detach-while-running.log" 2>&1 \
  && fail "the base layer was detached while the repatriation job ran"
grep -q "is running" "$OUT/detach-while-running.log" \
  || { cat "$OUT/detach-while-running.log"; fail "unexpected error of detach while running"; }
log "repatriation job running: $STATUS (state,processed,total); restarting the clone"
# A meta restart drops the job: the new meta leader is idle, and a new job resumes the work.
stop_node
start_node "$C/store" clone2b || fail "clone did not restart during the repatriation"
[ "$(status_sql "state || ',' || has_base_layer || ',' || (started_at is null)")" = "idle,true,true" ] \
  || fail "the repatriation status after a meta restart is $(status_sql state), expected idle"
"$BIN" risectl hummock repatriate-clone-base --background --concurrency 4 \
  > "$OUT/repatriate-resume.log" 2>&1 \
  || { cat "$OUT/repatriate-resume.log"; fail "resume the repatriation"; }
"$BIN" risectl hummock clone-base-repatriation-status --wait > "$OUT/repatriate.log" 2>&1 \
  || { cat "$OUT/repatriate.log"; fail "repatriation"; }
[ "$(field state "$OUT/repatriate.log")" = done ] || { cat "$OUT/repatriate.log"; fail "repatriation not done"; }
GOT=$(status_sql "state || ',' || phase || ',' || (processed_objects = total_objects) || ',' \
  || (processed_bytes = total_bytes) || ',' || progress_percent || ',' || (finished_at >= started_at) \
  || ',' || coalesce(last_error, '')")
[ "$GOT" = "done,finished,true,true,100,true," ] || fail "unexpected repatriation status from SQL: $GOT"
INVENTORY=$(field inventory_objects "$OUT/repatriate.log")
RESUMED_PRESENT=$(field already_present_objects "$OUT/repatriate.log")
COPIED=$(( $(field copied_streaming_objects "$OUT/repatriate.log") + $(field copied_server_side_objects "$OUT/repatriate.log") ))
COPIED_BYTES=$(field copied_bytes "$OUT/repatriate.log")
log "repatriation: inventory $INVENTORY objects, $RESUMED_PRESENT copied before the restart, $COPIED after ($COPIED_BYTES bytes)"
[ "${INVENTORY:-0}" -gt 0 ] || fail "empty inventory: the clone backup pins base objects"
# Objects copied before the restart are not copied again (unless compaction dropped them all).
[ "${RESUMED_PRESENT:-0}" -gt 0 ] \
  || fail "the resumed job found no object copied before the restart ($PROCESSED were)"
# Idempotent: a second run finds every object already copied.
"$BIN" risectl hummock repatriate-clone-base > "$OUT/repatriate-again.log" 2>&1 \
  || { cat "$OUT/repatriate-again.log"; fail "second repatriation"; }
[ "$(field copied_streaming_objects "$OUT/repatriate-again.log")" = 0 ] \
  || fail "the second repatriation copied objects again"
[ "$(field already_present_objects "$OUT/repatriate-again.log")" -gt 0 ] \
  || fail "the second repatriation found no copied object"
"$BIN" risectl hummock detach-clone-base > "$OUT/detach.log" 2>&1 \
  || { cat "$OUT/detach.log"; fail "detach the base layer"; }
[ "$(field detached "$OUT/detach.log")" = true ] || { cat "$OUT/detach.log"; fail "not detached"; }
[ "$(status_sql has_base_layer)" = f ] || fail "rw_clone_base_repatriation_status still shows a base layer"
# Still reading correctly before the restart.
GOT=$(q "select count(*) || ',' || sum(v) from t")
[ "$GOT" = "$EXPECTED_CLONE" ] || fail "clone t = $GOT after detach, expected $EXPECTED_CLONE"
stop_node
BASE_PARAM=$(sqlite_query "$CLONE_DB" \
  "select value from system_parameter where name = 'clone_base_state_store'")
[ -z "$BASE_PARAM" ] || fail "clone_base_state_store still set after detach: $BASE_PARAM"
OWN_BASE_COPIES=$(find "$C/store/state_store/hummock_001" -name '*.data' \
  | sed -E 's#.*/([0-9]+)\.data$#\1#' | awk -v t="$THRESHOLD" '$1 <= t' | wc -l)
log "detached: $OWN_BASE_COPIES copied base objects in the clone directory"
[ "$OWN_BASE_COPIES" -gt 0 ] || fail "no base object in the clone directory after repatriation"
fingerprint "$P/store/state_store" "$OUT/parent-after-repatriation.txt"
diff "$OUT/parent-before-repatriation.txt" "$OUT/parent-after-repatriation.txt" > "$OUT/parent-diff2.txt" \
  || fail "the parent's directory changed during repatriation: see parent-diff2.txt"
grep -q "release-meta-snapshot --snapshot-id $SNAPSHOT" "$OUT/detach.log" \
  || { cat "$OUT/detach.log"; fail "detach does not tell which parent backup to release"; }

# The clone detached its base and every node of it stopped: the parent releases the protection
# and can delete the backup.
start_node "$P/store" parent3 || fail "parent did not restart after the detach"
"$BIN" risectl meta release-meta-snapshot --snapshot-id "$SNAPSHOT" --holder storage-e2e-clone \
  > "$OUT/release.log" 2>&1 || { cat "$OUT/release.log"; fail "release the protection"; }
grep -q "meta snapshot $SNAPSHOT is not protected" "$OUT/release.log" \
  || { cat "$OUT/release.log"; fail "the backup is still protected after the release"; }
"$BIN" risectl meta delete-meta-snapshots --snapshot-ids "$SNAPSHOT" > "$OUT/delete.log" 2>&1 \
  || { cat "$OUT/delete.log"; fail "delete the released backup"; }
[ "$(q "select count(*) from rw_catalog.rw_meta_snapshot")" = 0 ] || fail "the released backup was not deleted"
stop_node
log "protection released and backup $SNAPSHOT deleted on the parent"

# 7. Without the parent's directory.
rm -rf "$P"
log "parent directory deleted"
start_node "$C/store" clone3 || fail "clone did not start without base layer"
grep -q "from the clone base layer" "$OUT/clone3.log" && fail "the clone still builds a base layer"
GOT=$(q "select count(*) || ',' || sum(v) from t")
[ "$GOT" = "$EXPECTED_CLONE" ] || fail "clone t = $GOT without base, expected $EXPECTED_CLONE"
GOT=$(q "select c || ',' || s from m")
[ "$GOT" = "$EXPECTED_CLONE" ] || fail "clone m = $GOT without base, expected $EXPECTED_CLONE"
GOT=$(q "select count(*) || ',' || sum(length(v)) from cold")
[ "$GOT" = "$EXPECTED_COLD" ] || fail "clone cold = $GOT without base, expected $EXPECTED_COLD"
WRITTEN=no
for _ in $(seq 1 120); do
  if "${PSQL[@]}" > "$OUT/clone-writes2.log" 2>&1 <<EOF
insert into t select g, 2 from generate_series(20 * $ROWS + 1, 21 * $ROWS) g;
delete from cold where id % 2 = 0;
flush;
EOF
  then
    WRITTEN=yes
    break
  fi
  sleep 1
done
[ "$WRITTEN" = yes ] || { cat "$OUT/clone-writes2.log"; fail "clone writes without base"; }
EXPECTED_FINAL=$(q "select count(*) || ',' || sum(v) from t")
EXPECTED_COLD_FINAL=$(q "select count(*) || ',' || sum(length(v)) from cold")
"$BIN" risectl hummock trigger-manual-compaction -c 2 -l 0 > "$OUT/compaction3.log" 2>&1 \
  || log "manual compaction request failed (ignored)"
sleep 20
"$BIN" risectl hummock trigger-full-gc -s 0 > "$OUT/full-gc2.log" 2>&1 || fail "full GC request"
sleep 40
GOT=$(q "select c || ',' || s from m")
[ "$GOT" = "$EXPECTED_FINAL" ] || fail "clone m = $GOT after GC without base, expected $EXPECTED_FINAL"
GOT=$(q "select count(*) || ',' || sum(length(v)) from cold")
[ "$GOT" = "$EXPECTED_COLD_FINAL" ] || fail "clone cold = $GOT after GC, expected $EXPECTED_COLD_FINAL"
DETACHED_BACKUP=$(q "backup" | tail -n 1 | tr -d ' ')
[ -n "$DETACHED_BACKUP" ] || fail "no backup id after detach"
"$BIN" risectl meta protect-meta-snapshot --snapshot-id "$DETACHED_BACKUP" --holder grandchild \
  > "$OUT/protect-detached.log" 2>&1 || { cat "$OUT/protect-detached.log"; fail "protect the detached clone's backup"; }
stop_node
log "clone checked without base layer: t = $EXPECTED_FINAL, backup $DETACHED_BACKUP"

# 8. At most one base layer.
G="$OUT/grandchild"
rm -rf "$G"
mkdir -p "$G/meta_store" "$G/state_store"
GRANDCHILD_DB="$G/meta_store/single_node.db"
"$BIN" risectl meta create-meta-store-schema --meta-store-type sqlite --sql-endpoint "$GRANDCHILD_DB" \
  > "$OUT/create-schema-grandchild.log" 2>&1 || fail "create grandchild meta store schema"
restore_grandchild() {
  # <snapshot id> <log name>: dry run, with integrity validation of the base layer (the clone).
  "$BIN" risectl meta restore-meta \
    --meta-store-type sqlite --sql-endpoint "$GRANDCHILD_DB" \
    --meta-snapshot-id "$1" \
    --backup-storage-url "fs://$C/store/state_store" --backup-storage-directory hummock_001/backup \
    --hummock-storage-url "fs://$G/state_store" --hummock-storage-directory hummock_001 \
    --overwrite-hummock-storage-endpoint \
    --overwrite-backup-storage-url "fs://$G/state_store" \
    --overwrite-backup-storage-directory hummock_001/backup \
    --as-clone --validate-integrity --dry-run > "$OUT/$2.log" 2>&1
}
restore_grandchild "$CLONE_BACKUP" restore-grandchild-refused \
  && fail "a backup taken while the clone had a base layer was restored as a clone"
grep -q "repatriate its base objects" "$OUT/restore-grandchild-refused.log" \
  || { tail -20 "$OUT/restore-grandchild-refused.log"; fail "unexpected error for a chained clone"; }
restore_grandchild "$DETACHED_BACKUP" restore-grandchild \
  || { tail -30 "$OUT/restore-grandchild.log"; fail "the detached clone cannot be cloned"; }

log "PASSED: backup=$SNAPSHOT threshold=$THRESHOLD parent_seq=$PARENT_SEQ clone_objects=$OWN_COUNT repatriated=$((RESUMED_PRESENT + COPIED)) detached_backup=$DETACHED_BACKUP"
