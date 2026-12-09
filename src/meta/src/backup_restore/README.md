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
- C's GC (vacuum, full GC, time travel cleanup, backup deletion) only lists and deletes in C's own
  directory. It never deletes anything in the base layer.
- **P must keep the backup** used for the restore as long as C reads from its base layer: the
  backup pins the objects C reads. Deleting it lets P's GC delete them and breaks C.
- A cluster that still reads from a base layer cannot be cloned (at most one base layer). Copy the
  remaining base objects into its own directory first (repatriation), then clear the three
  parameters (no-base mode, the default).
