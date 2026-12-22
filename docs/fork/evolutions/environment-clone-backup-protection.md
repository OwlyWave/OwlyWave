# Clone of an environment: protection of the parent's backup

| | |
|---|---|
| Kind | operations, safety |
| Branch | `work/clone-backup-protection` |
| Status | candidate (OwlyWave 1.1.0) |
| Configuration | `risectl meta protect-meta-snapshot`, `risectl meta release-meta-snapshot [--holder H \| --all-holders]`, `risectl meta backup-meta --protect-for H`, `risectl meta list-meta-snapshots`, column `protected_by` of `rw_catalog.rw_meta_snapshot`, `restore-meta --clone-base-allow-unprotected` (false), meta node `--bootstrap-restore-allow-unprotected` (`RW_BOOTSTRAP_RESTORE_ALLOW_UNPROTECTED`, false), `scripts/fork/clone_cut.py --clone-name`, `--allow-unprotected` and `release`, `scripts/fork/clone_env.py --allow-unprotected`, meta RPCs `ProtectMetaSnapshot` and `ReleaseMetaSnapshot` |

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
clone no longer reads the base layer. It is **mandatory**: a restore as a clone, by `restore-meta
--as-clone` or by the bootstrap of the meta node, refuses a backup that its parent does not
protect, so a control plane that forgets it gets an error instead of a fragile clone.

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
- **Mandatory, checked read-only on the clone side**: see the next section. This needs no write on
  the parent.

## Restore of a clone: the protection is required

`restore-meta --as-clone` and the bootstrap refuse an unprotected backup before anything is
written, in the meta store as in the clone's data directory. The error gives the command to run on
the parent:

```
meta snapshot 3 is not protected against deletion on the parent cluster: deleting it there would
let the parent's GC delete the objects this clone reads. Protect it on the parent, then retry:
`risectl meta protect-meta-snapshot --snapshot-id 3 --holder <clone name>`
```

The bootstrap reports it as a definitive failure: exit code 78, `meta_store` `empty`. Once the
backup is protected, the same command restores the same meta store.

`--clone-base-allow-unprotected` (`--bootstrap-restore-allow-unprotected`) accepts an unprotected
backup, with a warning in the log. It is meant for a base directory from which nothing deletes
anymore, such as the directory of a stopped cluster. Every restore as a clone has a base layer, so
every one needs the protection or this option; a plain restore (without `--as-clone`) has none and
needs neither.

A meta node restarted on a restored meta store does not look at the backup again: the protection
can be released, and the backup deleted, after the detach.

### Release or deletion during the restore

The check is made twice: before any write, and again at the end of the transaction that writes
the meta store, just before its completion marker, against the manifest read anew from the parent's backup storage. If the
protection was released or the backup deleted in between, the restore fails and the meta store rolls back
(exit code 78, `empty`, for the bootstrap); only the version checkpoint stays in the clone's own data
directory, and the next restore overwrites it. A backup still present at the second check never stopped
pinning its objects, since snapshot ids are not reused.

What remains is the time between the second check and the commit of that transaction (the marker
and the commit: a few round trips to the meta store). A release at that moment cannot be told from a release just after the
restore: it is an explicit command that names the clone, given while the clone exists. Closing it
would take a write of the clone in the parent's storage, which design (a) above rules out.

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
risectl meta restore-meta ... --as-clone [--clone-base-allow-unprotected]
```

### SQL

`rw_catalog.rw_meta_snapshot.protected_by` (`varchar[]`, empty when unprotected). No SQL statement
sets or releases a protection: it is an administration action, like `restore-meta`.

### Scripts

- `clone_cut.py cut|fence --risectl ... [--clone-name H]` protects the backup of the cut (default
  holder `clone-of-backup-<id>`) and records it in the state file (`protection`). `--risectl` is
  required, unless `--allow-unprotected` is given. A cut that fails after its backup releases the
  protection and forgets the backup. `freeze` refuses a state file whose backup is still
  protected: a state file belongs to one clone.
- `clone_cut.py release --state cut.json --risectl ...` releases it.
- `clone_env.py restore` relies on the check of the restore; `--allow-unprotected` passes (or
  prints, for the bootstrap) the opt-out.

## Tests

- Unit tests: `storage::tests::test_protected_snapshot_cannot_be_deleted` and
  `test_protection_is_persisted_in_the_manifest` (risingwave_backup: refusal as a whole with the
  holders and the release command, idempotent protect and release, release of one holder and of
  all, persistence across a reload of the manifest, unchanged format without protection);
  `gc::retention_tests::test_full_gc_preserves_new_backup` (a protected backup cannot be deleted
  and keeps its object through a full GC; released, it is deleted and the object reclaimed) and
  `test_backup_job_protects_its_snapshot`; `restore::tests::test_restore_as_clone_end_to_end` and
  `bootstrap::tests::*::{bootstrap_refusals,backup_protection}` on SQLite, Postgres and MySQL (an
  unprotected backup is refused by default, exit code 78, nothing written; restored once
  protected; opt-out; a protection released or a backup deleted after the first check rolls the
  restore back; a restart after the release).
- `scripts/fork/clone_storage_e2e.sh`: the backup of the clone is protected on the parent;
  `backup-meta --protect-for` protects a second backup; the restore of an unprotected backup is
  refused, nothing written, and accepted with the opt-out (dry run). While the clone has its
  base layer, the restarted parent refuses to delete the backup (risectl and SQL, the latter
  together with an unprotected backup, which stays), refuses `ALTER SYSTEM SET
  backup_storage_directory`, lists the holder; the stale protection is released with
  `--all-holders` and its backup deleted. After the repatriation, the detach (which names the
  backup to release) and the stop of the clone, the parent releases the protection and deletes
  the backup.
- `scripts/fork/clone_env_e2e.sh`: the cut protects its backup (`--clone-name e2e-clone`),
  production refuses `DELETE META SNAPSHOTS` on it, the clone bootstraps from it; at the end the clone is stopped (destroyed), the
  deletion is still refused (risectl), `clone_cut.py release` releases it and the deletion
  succeeds.
- `scripts/fork/clone_meta_backends_e2e.sh` (Postgres and MySQL meta stores): the bootstrap from
  the unprotected backup exits with 78 and leaves the meta store empty, then succeeds once the
  parent protects the backup.
- `postgres_native_engine_clone_cut.slt`: the cut step by step protects its backup, a state file
  still in use is refused, `release` then `DELETE META SNAPSHOTS`.

## Limits

- The restore checks that the backup is protected, not by whom: it does not know the name of the
  clone. With several clones of one backup, protect it once per clone: a clone restored under the
  protection of another one loses it when that one is released.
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
