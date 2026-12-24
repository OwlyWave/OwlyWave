# Meta Service Backup and Recovery

## How to take a meta snapshot
From the running meta service cluster
```bash
risectl meta backup-meta
```

## How to restore meta service cluster
1. Stop the running meta service cluster, if any.
2. Create a new empty meta store.
3. Restore specified meta snapshot to this meta store.
```bash
backup-restore <options, see -h for detail>
```
4. Config meta service cluster to use the new meta store.

### Caveat
The meta service backup/recovery procedure **doesn't** replicate SSTs in object store.
So always make sure the underlying SST object store is writable to at most one running cluster at any time.
Otherwise, the SST object store will face the risk of data corruption.
## How to restore a snapshot as a clone (copy-on-write storage)

`risectl meta restore-meta --as-clone ...` restores a snapshot of a running cluster P into a new
meta store for a new cluster C, without copying P's Hummock objects.

- C writes to its own location: pass `--overwrite-hummock-storage-endpoint` with a new
  `--hummock-storage-url` / `--hummock-storage-directory` (and the backup overrides). The new data
  directory must not be equal to, contain, or be contained in P's data directory in the same store.
- P's state store and data directory become C's read-only *base layer*. They default to P's
  `state_store` / `data_directory` recorded in the snapshot; override them with
  `--clone-base-storage-url` / `--clone-base-storage-directory` if C reaches P's storage differently.
- The base threshold is the highest object id read from the base layer. It is at least the
  snapshot's `sstable_object` sequence minus one and every object id the snapshot references.
  `--clone-base-object-id-floor <n>` (for example P's current `sstable_object` sequence) and
  `--clone-base-scan-object-ids` (list P's data directory) raise it. C's object id sequence starts
  at threshold + 1, so an id alone tells where an object lives.
- The settings are stored in the immutable system parameters `clone_base_state_store`,
  `clone_base_data_directory` and `clone_base_max_object_id`. Every node of C (meta, compute,
  compactor) builds an overlay object store from them: reads of objects with id <= threshold go to
  the base layer; all other reads, and every write, delete and listing go to C's own directory. C
  refuses to write an object id <= threshold.
- The parent's workers are removed from C's meta store: C's meta node would otherwise contact
  P's nodes at their recorded addresses at its first start. C's nodes register anew.
- C's GC (vacuum, full GC, time travel cleanup, backup deletion) only lists and deletes in C's own
  directory. It never deletes anything in the base layer.
- **P must keep the backup** used for the restore as long as C reads from its base layer: the
  backup pins the objects C reads. Deleting it would let P's GC delete them and break C. Protect it
  on P: `risectl meta protect-meta-snapshot --snapshot-id <id> --holder <clone name>` (or take it
  with `risectl meta backup-meta --protect-for <clone name>`; `scripts/fork/clone_cut.py` does it
  at the cut). P then refuses to delete it (`delete-meta-snapshots`, `DELETE META SNAPSHOTS`) and
  to change its backup storage. The restore refuses an unprotected snapshot, before any write;
  `--clone-base-allow-unprotected` accepts it with a warning. See
  `docs/fork/evolutions/environment-clone-backup-protection.md`.
- **Every external source, sink and `CONNECTION` of P needs a decision** in `--clone-overrides`: go
  elsewhere, stay, or (sinks) be paused. The restore is refused before any write otherwise.
  `--clone-overrides-template` prints a file to fill in. See
  `docs/fork/evolutions/environment-clone-tool.md`.
- A cluster that still reads from a base layer cannot be cloned (at most one base layer). Copy the
  remaining base objects into its own directory first (repatriation), then clear the three
  parameters (no-base mode, the default).

## How to repatriate the base layer of a clone and switch it to no-base mode

A clone keeps reading the objects of its base layer that compactions have not rewritten yet. To
make it independent of the base directory (for example after failing over to the clone, or before
cloning it, since at most one base layer is allowed):

1. Optional: trigger a manual compaction (`risectl hummock trigger-manual-compaction`) to reduce
   the number of base objects still referenced.
2. `risectl hummock repatriate-clone-base [--dry-run] [--concurrency 16] [--skip-checksum]`
   - Inventory: the base objects (id <= `clone_base_max_object_id`) the clone still references,
     i.e. everything its GC protects: current version, versions pinned by nodes and their stale
     objects, table change logs, time travel versions and deltas, objects pinned by the clone's
     own meta backups.
   - Copy: each object goes to the path the clone derives for it in its own data directory (same
     id, the clone's prefix rule). A server-side copy is used when both directories are in the
     same object store (same URL) and the store supports it (Azure Blob, fs, ...), otherwise the
     object is streamed through the meta node. The size, and by default the CRC32 (reads both
     copies), are checked after each copy.
   - Idempotent and resumable: run it again after an interruption, objects already copied are
     skipped. It re-inventories after copying and copies the delta (expected empty: base objects
     are immutable and the clone never allocates an id at or below the threshold, so the set of
     referenced base objects only shrinks).
   - The cluster keeps running and keeps reading the base layer meanwhile; both copies are
     identical.
   - Background mode, for a control plane: `--background [--max-bytes-per-second N]` starts the
     copy as a job of the meta leader and returns at once; follow it with
     `risectl hummock clone-base-repatriation-status [--wait]` or
     `rw_catalog.rw_clone_base_repatriation_status` (state, phase, objects and bytes processed
     against the total, last error). The status is kept in memory: after a meta restart or a
     leader change it is `idle` and the job must be started again (objects already copied are
     skipped). See `docs/fork/evolutions/environment-clone-repatriation-progress.md`.
3. `risectl hummock detach-clone-base` (refused while a repatriation job runs): checks that every referenced base object exists in the own
   directory with the size of the base object, then clears `clone_base_state_store`,
   `clone_base_data_directory` and `clone_base_max_object_id` (immutable to `ALTER SYSTEM`; this
   is the only path that changes them).
4. Restart every node (meta, compute, compactor). They then build a plain object store, without
   base layer. Until the restart the running nodes still read the base layer.
5. On the parent, release the protection of the backup the clone was restored from (the output of
   `detach-clone-base` names it): `risectl meta release-meta-snapshot --snapshot-id <id> --holder
   <clone name>` (`--all-holders` for a stale protection). The backup can then be deleted.
6. Delete the old base directory, manually; RisingWave never deletes it.

Notes:
- After the switch the clone can be cloned in turn (its new backups record no base layer). Backups
  taken *before* the switch still record the base layer: they cannot be restored as a clone, and a
  plain restore of one would read from the old base directory again.
- Objects copied but no longer referenced are removed by the clone's regular GC.
