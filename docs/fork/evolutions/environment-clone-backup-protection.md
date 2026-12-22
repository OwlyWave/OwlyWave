# Clone of an environment: protection of the parent's backup

| | |
|---|---|
| Kind | operations, safety |
| Branch | `work/clone-backup-protection` |
| Status | candidate (OwlyWave 1.1.0) |
| Configuration | `risectl meta protect-meta-snapshot`, `risectl meta release-meta-snapshot [--holder H \| --all-holders]`, `risectl meta backup-meta --protect-for H`, `risectl meta list-meta-snapshots`, column `protected_by` of `rw_catalog.rw_meta_snapshot`, `restore-meta --clone-base-require-protection`, meta node `--bootstrap-restore-require-protection` (`RW_BOOTSTRAP_RESTORE_REQUIRE_PROTECTION`), `scripts/fork/clone_cut.py --clone-name` and `release`, meta RPCs `ProtectMetaSnapshot` and `ReleaseMetaSnapshot` |

## Summary

A clone is restored from a meta backup of its parent (the backup of the
[cut](environment-clone-cut.md)), with `restore-meta --as-clone` or the
[bootstrap of its meta node](environment-clone-bootstrap.md). It then reads the parent's Hummock
objects through a copy-on-write overlay (the base layer) until it
[repatriates](environment-clone-repatriation-progress.md) them and detaches the base. The parent's
GC keeps the objects pinned by its backups, so while the backup exists the clone's objects are
safe.

Before this change nothing stopped the parent from deleting that backup: `DELETE META SNAPSHOTS`
or `risectl meta delete-meta-snapshots` removed it without any check, the parent's next GC deleted
the objects only the clone still read, and the clone broke later, with no error on the parent.

Now a backup can be **protected** on behalf of a **holder** (the name of a clone). The parent
refuses to delete a protected backup, by every path, and says which holder protects it, why, and
how to release it. The protection is set at the cut and released by the control plane once the
clone no longer reads the base layer.

## Mechanism and why

The parent does not know its clones; something has to tell it. Three designs were weighed:

| | Who writes the protection | Verdict |
|---|---|---|
| (a) the clone writes a marker in the parent's backup storage when it restores, and removes it when it detaches | the clone | rejected: the clone would need **write** access to the parent's backup storage. Today the clone only reads the parent (backup and data directory) and never writes there, which is the isolation that makes a clone harmless; a clone with write credentials on the parent's storage could, by a bug or a wrong path, delete the parent's backups or manifest. It would also race with the parent's meta node, the single writer of `manifest.json`. |
| **(b) the parent protects the backup, explicitly** (at the cut, by `risectl`), and the control plane releases it after the detach | **the parent's meta node** | **chosen** |
| (c) (a) plus an administrator override | both | the override part is kept: `release-meta-snapshot --all-holders` releases a stale protection |

Details of the chosen design:

- **Where**: in the backup manifest (`manifest.json`, field `protections` of each snapshot: holder
  and creation time), in the parent's backup storage. The parent's meta leader is already its only
  writer. It survives a restart, a change of meta leader, and a **restore of the parent's own meta
  store** (the backup storage is not part of the meta store; this is the property the design of
  timelines asks of a branch point). The field is omitted when empty, so a manifest without
  protection keeps the upstream format; an older binary ignores the field when reading (it would
  drop it if it rewrote the manifest, see limits).
- **Several holders** per backup: the same backup can be the base of several clones; it stays
  protected until the last holder releases it.
- **Atomic check**: the check and the deletion run under the lock of the manifest; a deletion of
  several snapshots that includes a protected one deletes nothing.
- **Explicit set**: `clone_cut.py` protects the backup it takes (`--risectl`, holder
  `--clone-name`), or `risectl meta backup-meta --protect-for H` protects the new snapshot before
  the job reports its success, or `risectl meta protect-meta-snapshot` protects an existing one.
- **Read-only check on the clone side**: the restore reads the parent's manifest anyway; it now
  warns when the snapshot is not protected, and refuses with `--clone-base-require-protection`
  (`--bootstrap-restore-require-protection`). `clone_env.py restore` passes it when the cut
  protected its backup. This needs no write on the parent.

## Deletion paths covered

| Path | Result on a protected backup |
|---|---|
| gRPC `BackupService.DeleteMetaSnapshot` | refused, `PERMISSION_DENIED`, nothing deleted |
| `risectl meta delete-meta-snapshots --snapshot-ids ...` | same (it calls the RPC) |
| SQL `DELETE META SNAPSHOTS ...` (superuser) | same (the frontend calls the RPC) |
| automatic retention or expiry of backups | none exists (checked: no code deletes backups other than `BackupManager::delete_backups`) |
| `ALTER SYSTEM SET backup_storage_url / backup_storage_directory` | refused while the current backup storage holds a protected backup: the new storage would not hold it, so the GC would stop pinning the clone's objects, as if the backup were deleted |
| `BACKUP` beyond 100 snapshots | unchanged: refuses new backups, never deletes old ones |

Every deletion ends in `ObjectStoreMetaSnapshotStorage::delete`, which holds the check, so a new
caller is covered too.

The refusal reads, for example:

```
meta snapshot 3 is protected by: clone-a. A protected snapshot pins the objects that a clone
restored from it still reads from this cluster's data directory: deleting it would let this
cluster's GC delete them and break the clone. Release the protection once the clone has detached
its base layer (`risectl hummock detach-clone-base` on the clone, then a restart of all its nodes)
or has been deleted: `risectl meta release-meta-snapshot --snapshot-id 3 --holder clone-a`
(`--all-holders` for a stale protection whose holder is gone). Nothing was deleted.
```

## Parent's restore and recovery

- Restart, recovery, change of meta leader: the manifest is read again from the backup storage,
  the protections with it.
- Restore of the parent's meta store from one of its backups (`restore-meta`, not as a clone):
  the backup storage is untouched, so the protections stay and keep pinning the clones' objects.
- Restore of the parent onto a new backup storage (`--overwrite-backup-storage-*`): the new
  storage has no backup; the old one, with its protected backups, is left as is and no longer
  pins anything. Same situation as the `ALTER SYSTEM` above, which is refused; for a restore it is
  the operator's choice (documented, not enforced).

## Release

Normal release, by the control plane, once the clone no longer reads the base layer:

1. On the clone: `risectl hummock repatriate-clone-base` (or `--background` and its status),
   then `risectl hummock detach-clone-base`. Its output now names the parent's backup the clone was
   restored from (`parent_backup_id`, from the `restore_status` of the clone) and the command to
   run.
2. Restart **every** node of the clone: until then they still read the base layer.
3. On the parent: `risectl meta release-meta-snapshot --snapshot-id <id> --holder <clone name>`
   (or `scripts/fork/clone_cut.py release --state cut.json --risectl ...`, which uses the state
   file of the cut). The backup can then be deleted.

Destroying a clone: stop its nodes, delete its meta store and directory, then release as in 3.

Stale protection (a clone deleted without releasing, a lost name): `risectl meta list-meta-snapshots`
or `SELECT meta_snapshot_id, protected_by FROM rw_catalog.rw_meta_snapshot` lists the holders;
`risectl meta release-meta-snapshot --snapshot-id <id> --all-holders` releases them all. Check
first that no clone restored from this backup still has a base layer
(`rw_catalog.rw_clone_base_repatriation_status.has_base_layer` on each clone).

Release is idempotent: releasing an absent holder changes nothing and reports the holders left.
A failed cut releases the protection of its backup (no clone will use it).

## API

### gRPC (`backup_service.BackupService`)

- `BackupMeta(remarks, protect_for)`: `protect_for` (new, optional) protects the new snapshot.
- `ProtectMetaSnapshot(snapshot_id, holder)` returns `added` (false if the holder already
  protected it). Fails for an unknown snapshot or an invalid holder (1 to 128 characters among
  ASCII letters, digits, `_`, `-`, `.`, `:`).
- `ReleaseMetaSnapshot(snapshot_id, holder, all_holders)` returns `released` and `remaining`.
- `GetMetaSnapshotManifest`: each `MetaSnapshotMetadata` carries `protections` (holder,
  `created_at_unix_secs`).
- `hummock.RiseCtlDetachCloneBase` returns `parent_backup_id` (optional).

### risectl

```sh
risectl meta backup-meta [--remarks R] [--protect-for H]   # prints the snapshot id on the last line
risectl meta protect-meta-snapshot --snapshot-id N --holder H
risectl meta release-meta-snapshot --snapshot-id N (--holder H | --all-holders)
risectl meta list-meta-snapshots                           # one line per snapshot, with its holders
risectl meta restore-meta ... --as-clone --clone-base-require-protection
```

### SQL

`rw_catalog.rw_meta_snapshot.protected_by` (`varchar[]`, empty when unprotected). No SQL statement
sets or releases a protection: it is an administration action, like `restore-meta`.

### Scripts

- `clone_cut.py cut|fence --risectl ... [--clone-name H]` protects the backup of the cut (default
  holder `clone-of-backup-<id>`) and records it in the state file (`protection`). Without
  `--risectl` it warns that the backup is not protected.
- `clone_cut.py release --state cut.json --risectl ...` releases it.
- `clone_env.py restore` adds `--clone-base-require-protection` (or prints
  `--bootstrap-restore-require-protection`) when the cut protected its backup.

## Tests

- Unit tests: `storage::tests::test_protected_snapshot_cannot_be_deleted` and
  `test_protection_is_persisted_in_the_manifest` (risingwave_backup: refusal as a whole with the
  holders and the release command, idempotent protect and release, release of one holder and of
  all, persistence across a reload of the manifest, unchanged format without protection);
  `gc::retention_tests::test_full_gc_preserves_new_backup` (a protected backup cannot be deleted
  and keeps its object through a full GC; released, it is deleted and the object reclaimed) and
  `test_backup_job_protects_its_snapshot`; `restore::tests::test_restore_as_clone_end_to_end` and
  `bootstrap::tests::*::bootstrap_refusals` (an unprotected backup is refused with the protection
  required, nothing written).
- `scripts/fork/clone_storage_e2e.sh`: the backup of the clone is protected on the parent;
  `backup-meta --protect-for` protects a second backup; a restore with
  `--clone-base-require-protection` of an unprotected backup is refused. While the clone has its
  base layer, the restarted parent refuses to delete the backup (risectl and SQL, the latter
  together with an unprotected backup, which stays), refuses `ALTER SYSTEM SET
  backup_storage_directory`, lists the holder; the stale protection is released with
  `--all-holders` and its backup deleted. After the repatriation, the detach (which names the
  backup to release) and the stop of the clone, the parent releases the protection and deletes
  the backup.
- `scripts/fork/clone_env_e2e.sh`: the cut protects its backup (`--clone-name e2e-clone`),
  production refuses `DELETE META SNAPSHOTS` on it, the clone bootstraps with
  `--bootstrap-restore-require-protection`; at the end the clone is stopped (destroyed), the
  deletion is still refused (risectl), `clone_cut.py release` releases it and the deletion
  succeeds.

## Limits

- The protection is explicit: a backup taken by hand and restored as a clone without
  `protect-meta-snapshot` is not protected (the restore warns, and refuses with
  `--clone-base-require-protection`).
- The release is explicit too: the parent cannot tell when a clone has detached or disappeared.
  A forgotten protection keeps the backup, and the objects it pins, forever; list them with
  `rw_meta_snapshot.protected_by`.
- A parent downgraded to a version without this change ignores the protections, and drops them
  the next time it rewrites the manifest (new backup, deletion).
- The protection covers the backup, hence the objects it pins at the cut. It does not cover the
  case of a parent whose data directory is deleted or moved by hand.
- This is the minimal form of the "protected branch points" of the timelines design (shared
  storage in the manner of Neon's pageserver, planned for a later version): no registry of
  descendants, no published references, the whole backup stays pinned until the release.
