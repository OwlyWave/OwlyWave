# Clone of an environment: bootstrap of the meta node and completion marker of the restore

| | |
|---|---|
| Kind | operations |
| Branch | `work/clone-meta-bootstrap` |
| Status | candidate |
| Configuration | meta node `--bootstrap-restore-*` (`RW_BOOTSTRAP_RESTORE_*`), system parameter `restore_status`, `rw_catalog.rw_clone_bootstrap_status` |

## Summary

A clone is a RisingWave cluster rebuilt from the backup of another one
([clone side](environment-clone-tool.md)). Its meta store must be filled before its first start,
and until now that took an offline tool, `risectl meta restore-meta --as-clone`, run in a
separate container. With this change:

- the meta node restores the backup itself when its meta store is empty and restore parameters
  are given, then starts normally (or exits with `--bootstrap-restore-only`);
- the restore is all-or-nothing (one transaction over the meta store) and records a completion
  marker as its last step; a meta node never starts on a half-written restore;
- the result is machine-readable: a system view after the start, a stable exit code and one JSON
  line on failure.

## Why: a non-atomic restore could corrupt the parent

The restore used to insert the rows of the backup without a transaction, then rewrite the storage
parameters (`state_store`, `data_directory`, `backup_storage_*`), then the base layer and the
connector overrides, each step committed on its own, the Hummock version checkpoint last. Between
the insertion and the rewrite, the meta store held the system parameters of the **parent**: a meta
node started on it (an automatic restart after a crash of the restore, for example) would run on
the parent's data directory and write into it. A failure in the overrides also left a written meta
store that had to be emptied by hand.

## Atomic restore and completion marker

The restore (both `risectl meta restore-meta` and the bootstrap of the meta node, same code path in
`src/meta/src/backup_restore/restore.rs`) now runs in this order:

1. Every check that needs no write: options, overrides file, backup id, base layer, integrity,
   and the schema version (below).
2. The Hummock version checkpoint, written into the clone's own data directory.
3. One transaction over the meta store: the rows of the backup, the storage parameters, the base
   layer (system parameters, object id sequence, workers of the parent forgotten), the connector
   overrides, and last the system parameter `restore_status` with the state `complete`.

On SQLite and Postgres the meta store is therefore either untouched or completely restored. MySQL
commits DDL implicitly, and the reset of its `AUTO_INCREMENT` counters is an `ALTER TABLE`: there
the transaction records the state `in_progress`, the counters are reset after it, and a second
statement records `complete`.

`restore_status` is a system parameter (immutable, empty by default, proto field 25) holding JSON:

```json
{"state": "complete", "backup_id": 12, "restored_at": "2026-12-17T10:00:00.000000+00:00",
 "as_clone": true,
 "overrides": [{"object_type": "source", "name": "pg_src", "id": 7,
                "changes": ["hostname, password, port, slot.name", "2 CDC table fragment(s)"]},
               {"object_type": "sink", "name": "public.fact_sink", "id": 12,
                "changes": ["SINK_RATE_LIMIT = 0"]}]}
```

Overrides give the names of the rewritten properties, never their values: the status holds no
secret.

Every start of a leader meta node reads it, after the schema migrations and before anything else
reads the meta store:

| Meta store | Without restore parameters | With restore parameters |
|---|---|---|
| empty (only the rows of the migrations) | normal bootstrap | restore, then start |
| restore `complete` | start | start, parameters ignored |
| restore `in_progress`, or unreadable status | **refuse** | **refuse** |
| filled, no status | start | **refuse** |

A cluster created by a normal bootstrap, restored by an older version, or upgraded from a version
without this change has no status and starts as before. "Empty" means that the `system_parameter`
table is empty: a meta node writes it at its first start and every restore writes it, while the
schema migrations only insert a few default rows (cluster id, `root` user, `dev` database), which
the bootstrap restore deletes in its transaction.

A restore made by an older version that crashed half-way has no marker and cannot be told apart
from a normal cluster; it is refused only when restore parameters are given.

## Bootstrap mode of the meta node

Options of `risingwave meta-node` (and `--meta-opts` of `standalone`), each with an environment
variable `RW_BOOTSTRAP_RESTORE_<NAME>`:

| Option | Default | Meaning |
|---|---|---|
| `--bootstrap-restore-backup-id` | none: no bootstrap | id of the meta backup to restore as a clone |
| `--bootstrap-restore-backup-storage-url` | required | backup storage of the parent |
| `--bootstrap-restore-backup-storage-directory` | required | |
| `--bootstrap-restore-hummock-storage-url` | node's `state_store` (without `hummock+`) | the clone's own data |
| `--bootstrap-restore-hummock-storage-directory` | node's `data_directory` | |
| `--bootstrap-restore-overwrite-backup-storage-url` | node's `backup_storage_url` | the clone's backups |
| `--bootstrap-restore-overwrite-backup-storage-directory` | node's `backup_storage_directory` | |
| `--bootstrap-restore-clone-base-storage-url` | parent's `state_store` in the backup | base layer as the clone reaches it |
| `--bootstrap-restore-clone-base-storage-directory` | parent's `data_directory` in the backup | |
| `--bootstrap-restore-object-id-floor` | none | the parent's object id sequence at the cut |
| `--bootstrap-restore-clone-overrides` | none | connector overrides file (JSON, may hold passwords) |
| `--bootstrap-restore-validate-integrity` | false | check the referenced objects in the base layer |
| `--bootstrap-restore-allow-unprotected` | false | accept a backup that the parent does not protect against deletion, refused by default ([backup protection](environment-clone-backup-protection.md)) |
| `--bootstrap-restore-only` | false | exit 0 once restored (or already restored), without starting |

The restore is always a clone restore (`--as-clone`, storage rewritten). The defaults of the
clone's own storage are the node's own system parameters, so the restored meta store and the
configuration of the node agree. The overrides file is the one of `restore-meta
--clone-overrides`, with [a decision for each external source, sink and
`CONNECTION`](environment-clone-tool.md#a-decision-for-each-external-object): the bootstrap is refused
otherwise (exit code 78, the meta store stays empty). It cannot override secrets or UDF endpoints.

Example (Docker, restart policy `no` during the bootstrap):

```bash
RW_BOOTSTRAP_RESTORE_BACKUP_ID=12 \
RW_BOOTSTRAP_RESTORE_BACKUP_STORAGE_URL=s3://parent-bucket \
RW_BOOTSTRAP_RESTORE_BACKUP_STORAGE_DIRECTORY=backup \
RW_BOOTSTRAP_RESTORE_OBJECT_ID_FLOOR=51234 \
RW_BOOTSTRAP_RESTORE_CLONE_OVERRIDES=/run/secrets/clone-overrides.json \
risingwave meta-node --backend postgres ... --state-store hummock+s3://clone-bucket \
  --data-directory clone_001 --backup-storage-url s3://clone-bucket --backup-storage-directory backup
```

### Version of the restore

The restore inserts the list of schema migrations of the backup along with its rows. A newer
binary restoring an older backup would leave the schema (created by the binary) and that list out
of step, and the next start would fail to migrate. The restore now refuses a backup whose
migrations differ from those of the binary ("the backup was taken by another version"). The
supported sequence is the one of an ordinary upgrade: restore with the parent's version
(`--bootstrap-restore-only` in a short-lived container of that image, or `risectl meta
restore-meta`), then start the cluster with the target image, whose meta node migrates the
restored meta store at startup. The target meta node may keep the restore parameters: they are
ignored once the restore is complete.

## Machine-readable result

After the start, `rw_catalog.rw_clone_bootstrap_status` (one row, none when the cluster was not
created by a restore): `backup_id`, `state`, `restored_at` (timestamptz), `as_clone`, `overrides`
(jsonb, as above). The status is also visible as the parameter `restore_status` of `SHOW
PARAMETERS`.

On a failure or a refusal, the process exits (in `standalone`, the whole process) with:

| Exit code | Meaning | What to do |
|---|---|---|
| 0 | `--bootstrap-restore-only`: restored, or already restored | start the cluster |
| 75 | retryable: the restore failed on the backup storage, the object store or the meta store, and left the meta store empty | retry as is |
| 78 | definitive: invalid parameters or overrides, unknown backup, backup of another version, backup not protected on the parent, restore in progress or filled meta store | fix the parameters, or empty the meta store (`meta_store` is `half_written` or `filled`) |

Any other code (a panic, for example an object store URL that cannot be parsed) is to be treated
as definitive.

The meta node writes one JSON line on stderr for each bootstrap outcome, synchronously so that
an exit cannot lose it, besides the usual log:

```json
{"event":"meta_bootstrap","exit_code":78,"meta_store":"empty","outcome":"failed","reason":"restore failed: postgres-cdc sources without overrides (...): pg_src (id 6)","retryable":false}
{"backup_id":12,"event":"meta_bootstrap","outcome":"restored","overrides":3,"restore_only":true,"restored_at":"..."}
{"backup_id":12,"event":"meta_bootstrap","outcome":"already_restored","overrides":3,"restore_only":false,"restored_at":"..."}
```

The keys are in alphabetical order; parse the line as JSON rather than matching its text.

`meta_store` is `empty`, `half_written`, `filled` or `unknown`. The `clone override:` lines of
`restore-meta` are printed on stdout as before.

## Tests

- Unit tests (`backup_restore::bootstrap::tests::{sqlite,postgres,mysql}`), run on each backend
  of the meta store: SQLite always, Postgres and MySQL when a server is given
  (`RW_TEST_META_STORE_POSTGRES_URL`, `RW_TEST_META_STORE_MYSQL_URL`; the `unit-tests` job of the
  validation workflow starts both and sets `RW_TEST_META_STORE_SERVERS_REQUIRED`, which turns a
  missing server into a failure). The backup is taken from a parent meta store of the same
  backend (users, database and schemas with their auto increment ids). They check: bootstrap on a
  meta store whose schema was just created (rows of the migrations replaced, the clone on its own
  storage, status recorded, new users and objects get ids above the restored ones), restarts with
  and without parameters, a failure in the overrides rolled back, wipe included (`TRUNCATE ...
  CASCADE` on Postgres, `DELETE` without foreign key checks on MySQL), and restored on the next
  attempt, refusals (backup of another version, unknown backup, filled meta store left untouched,
  restore in progress, unreadable status, restore-only without backup), and the two steps of the
  restore: `complete` after the transaction on SQLite and Postgres; on MySQL `in_progress`, a
  crash at that point refused as `half_written` with and without restore parameters, then
  `complete` after the second step.
  `backup_restore::restore::tests` check the marker of `restore-meta`.
- `scripts/fork/clone_meta_backends_e2e.sh` (job `clone-meta-backends`): the same on real
  processes, for a Postgres and then a MySQL meta store: a parent cluster takes a backup; the
  bootstrap is refused on the parent's filled meta store (which stays as it is), rolls back on
  overrides naming a missing source (exit 78, `empty`, rows of the migrations still there),
  restores (exit 0) and finds the store restored on the next run, and refuses a restore marked
  `in_progress`; the clone then runs with two meta nodes on the restored store (same data as the
  parent, new objects above the restored ids). The same script checks the deadline of a sink pause
  across a full restart and a change of meta leader (see
  [the deadline of the cut](environment-clone-cut-deadline.md#tests)).
- `scripts/fork/clone_env_e2e.sh` (job `clone-env` of the validation workflow): the clone of the
  end-to-end check is now created by the bootstrap of its meta node (restore and start in one
  process), and reports its restore in `rw_clone_bootstrap_status` without the branch password.
  A meta node alone on a second meta store checks the restore-only mode: refused overrides (exit
  78, meta store left empty), restore on the same meta store (exit 0), second run (exit 0,
  `already_restored`), refusal of a restore in progress and of a filled meta store without marker
  (exit 78). `clone_env.py restore --overrides-file <file>` writes the overrides for the bootstrap
  instead of running `restore-meta`.

## Limits

- The bootstrap runs on the elected leader only, inside its startup: with several meta nodes,
  the followers wait as usual.
- A failure in the schema migrations before the bootstrap (an unreachable meta store at start)
  keeps the usual error and exit code.
- The parent's version must have this change to bootstrap a clone; an older version can only
  restore with `risectl` (no marker).
