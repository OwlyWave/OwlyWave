# OwlyWave 1.1.0: release notes (draft)

For people who operate RisingWave. Base: upstream `v3.1.2`; previous version: OwlyWave 1.0.2.

What is stated here comes from the code or from a test run. What nobody has run is marked
**Unverified**. The validated code is commit `5a26dd9547` (GitHub run 51508896676, all jobs green,
debug build). No measurement on a production-size cluster is included.

## In short

- **Alter a view without rebuilding what depends on it.** `ALTER MATERIALIZED VIEW ... AS`,
  `ALTER VIEW ... AS` and `CREATE OR REPLACE VIEW` recompute what the new definition changes, then
  switch in one step. **Off by default.**
- **Clone an environment.** A second cluster starts from a backup and reads the data of the first
  one without writing to it.
- **Fixes of silent data errors** present in 1.0.0 to 1.0.2. See "Before you upgrade".
- **Going back to 1.0.x is not tested**, and some objects may not survive it. Take a backup first.

## Before you upgrade: errors that 1.0.x may have left

Upgrading stops these errors. It does not repair rows that are already wrong.

| Who is concerned | What may be wrong | What to do |
|---|---|---|
| Clusters with `enable_selective_barrier = true` (off by default) where a table was altered or rescaled | Rows written around the change are missing or outdated | [How to find and repair them](corrections/selective-barriers-rows-lost-by-table-change.md) |
| CDC tables altered or rescaled **during their initial snapshot** | Updates and deletes received just before are missing | [Details](corrections/cdc-backfill-changes-lost-when-replaced.md) |
| Sinks changed by `ALTER SINK ... CONNECTOR WITH`, then rescaled without a recovery | Rows went to the **previous** target | [Details](corrections/connector-properties-after-reschedule.md) |
| Views over a shared source changed by `ALTER SOURCE ... CONNECTOR WITH` or `ALTER CONNECTION` | After a recovery, they read the previous system again | [Details](corrections/connector-properties-of-source-readers.md) |
| Sinks where an option named like an SQL keyword was altered: `user` of a JDBC sink, some `properties.*` of a Kafka sink | The stored definition holds the option twice, and the sink cannot be planned again | **Run the same `ALTER SINK` again after the upgrade**, even with the current value. The upgrade alone does not repair it. [Details](corrections/altered-sink-options-duplicated.md) |

## Altering views in place

### How to use it

```sql
SET alter_in_place = true;
EXPLAIN ALTER MATERIALIZED VIEW mv AS SELECT ...;  -- shows the impact, changes nothing
ALTER MATERIALIZED VIEW mv AS SELECT ...;
```

To go back to the old definition, run another `ALTER` with it.

Several changes can be applied together, or not at all:

```sql
SET alter_in_place = true;
SET ddl_transaction = true;
BEGIN;
ALTER VIEW v AS SELECT ...;
ALTER MATERIALIZED VIEW mv AS SELECT ...;
COMMIT;
```

### What happens

| Your change | Result |
|---|---|
| Same plan as before | Only the definition is updated. |
| The output keeps its columns, types and key | The changed part is built next to the running one, then switched. The view keeps its identifier. Views, indexes and accepted sinks downstream receive only the differences. |
| The output of a materialized view changes | A new materialized view takes the same name, with a **new identifier**. Compatible readers are attached to it, the others are rebuilt. In a DDL transaction, all of them are rebuilt. |
| A simple view changes | Every materialized view and accepted sink that reads it switches at the same time. |

You must be allowed to alter each materialized view that is rebuilt or converted, and each sink and
materialized view that reads an altered simple view.

### Session variables

| Variable | Default | Effect |
|---|---|---|
| `alter_in_place` | `false` | Enables the three statements above. |
| `ddl_transaction` | `false` | `BEGIN` ... `COMMIT` groups alterations. Needs `alter_in_place`; refused with `background_ddl`. Read at `BEGIN`. |
| `alter_in_place_cleanup` | `true` | After the switch, puts back together the fragments that it had to separate. |
| `alter_in_place_keep_shadow`, `alter_in_place_test_failure` | `false`, empty | For tests only. Do not use them in production. |

With `alter_in_place = false`, a production build **refuses** these statements as not implemented,
as 1.0.x does. Debug builds accept `ALTER MATERIALIZED VIEW ... AS` in that case, but **do not
recompute the history**: rows already stored keep the old definition.

### Effects to know

- **The whole database stops committing during the switch.** Sources fall behind for that time and
  barrier latency rises. In the test on a view of 2.5 million wide rows, almost all changed, with a
  compute node of 1 GiB, the whole statement took 23 minutes (debug build). **Unverified** on a
  production build.
- **Other streaming DDL waits, in every database**, until the switch is finished.
- **Building the new part takes extra compute, memory and storage** until the switch.
- **Decoupled sinks deliver the switch only after its commit.** Their output is late by the length of
  the switch. If the switch is rolled back, they deliver nothing of it.
- **One more checkpoint for the clean-up.** The operators concerned also restart with empty caches. If
  the clean-up fails, the alteration stays valid. `SET alter_in_place_cleanup = false` skips it.
- **A failure before the switch is committed cancels the alteration.** The old definition stays, and
  the statement has to be run again. After the commit, the recovery finishes the alteration.
- **A `force_append_only` sink downstream** ignores deletions and gets each update as a new row.
- **Widened columns** (for example `INT` to `BIGINT`) can be converted in place. A prepared statement
  must then be prepared again, and a read planned before the change fails with a request to retry.

### What is refused, and why

A refusal changes nothing in your definitions. Most are given before anything is built. The error
says why.

| Refused | Why |
|---|---|
| A sink downstream that is not decoupled, except Iceberg and Delta Lake, sinks into tables and `blackhole` | It would send rows before the switch is certain. Recreate it after `SET sink_decouple = true`. |
| A sink that sorts or compacts each epoch (`force_compaction`, or a key that does not cover the stream key) | It would hold the whole switch in memory. |
| A sink, subscription, table or reader in another database, below a view whose **output changes** | It cannot follow the new identifier. |
| Sources, CDC or file reads in the part to recompute; event-time watermarks, `EMIT ON WINDOW CLOSE`, state with a TTL | The past input or state is no longer complete. Filters such as `ts > now() - interval` are accepted. |
| Temporal joins and `changelog` queries downstream | They hold the whole switch in memory. |
| A sink that reads an altered simple view directly and is append-only, or was created with `snapshot = false` | Rows already delivered cannot be corrected, or were never delivered. |
| A simple view created with a list of column names, when its columns would change | Planned for a later version. |
| A new reader or a rename of the view during the alteration; a second alteration of it | It would attach to the version being replaced. Retry afterwards. |

The complete list is in [the design document](alter-view-in-place.md) (in French, sections 14.3.1 and
14.3.3).

### If something goes wrong

- **Cancel**: `Ctrl-C` while the new part is being built. It has no effect during the switch.
- **Progress**: the new part appears in `rw_ddl_progress` as `<view>__alter_in_place_shadow`. The switch
  itself has no progress report.
- **"an in-place alteration ... is in progress"** with nothing running: drop the view named in the
  message.
- **A recovery that keeps failing on an unfinished alteration**: follow its message. If it names
  `RW_ALTER_IN_PLACE_FORCE_ROLLBACK`, set it to `true` on the meta node, restart, then recreate the
  view concerned.

## Cloning an environment

A clone restores a backup into its own meta store and its own data directory. It reads the data of
the parent until it has copied it, and never writes there. New commands and views:

- a cut of production at one exact position, with an optional deadline
  ([cut](evolutions/environment-clone-cut.md), [deadline](evolutions/environment-clone-cut-deadline.md));
- the clone-side tool, which redirects sources and sinks before the first start
  ([tool](evolutions/environment-clone-tool.md));
- a restore done by the meta node itself, complete or without effect on Postgres and SQLite; on MySQL,
  a half-done restore is refused at startup ([bootstrap](evolutions/environment-clone-bootstrap.md));
- the copy of the parent's data in the background, with its progress
  ([repatriation](evolutions/environment-clone-repatriation-progress.md));
- the protection of the parent's backup ([protection](evolutions/environment-clone-backup-protection.md)).

**Limits to know**

- **A clone still uses the production schema registry.** The redirection does not cover the options of
  `FORMAT ... ENCODE ...`, address and credentials included. Block that access on the network if the
  clone must not reach it.
- Only Postgres CDC sources are checked for a redirection. List Kafka and other sources yourself, or the
  clone reads those of production.
- Secrets, `CONNECTION` objects and UDF endpoints are not redirected either.
- The parent and the binary that restores must have the same schema version. Clone first, then upgrade
  the clone.
- A parent refuses to delete a protected backup. Release the protection when the clone no longer needs
  it, or its storage is never freed.
- **Unverified**: the calls to the Neon API. The tests replace Neon with a restored Postgres.

## Other changes

These apply without any setting:

- **`SELECT *` views follow their table.** Adding a column no longer makes them unreadable
  ([details](corrections/star-view-after-table-change.md)).
- **A Postgres CDC source refuses to start if its slot is ahead of its saved position.** It used to skip
  the missing changes silently. See [below](#a-postgres-cdc-source-that-no-longer-advances).
- **`changelog from`** works on a view with a global aggregate, instead of crashing the compute node
  ([details](corrections/changelog-singleton-input.md)).
- **`ALTER SOURCE ... CONNECTOR WITH`** can also change `username`, `slot.name` and `publication.name` of a
  Postgres CDC source.
- **`ALTER SINK ... SET SINK_RATE_LIMIT = n UNTIL '<time>'`** goes back to the previous limit by itself.
- New configuration `sink_compaction_spill_threshold_bytes`, in the developer options of streaming
  (`0`: off).

### A Postgres CDC source that no longer advances

New in 1.1.0 (commit `4bb55ce2f1`, in no 1.0.x), for both engines, native and Debezium. It happens when the
state of RisingWave comes from an older backup, when the source was moved to another slot, or when
something else advanced the slot.

**What you see**: the cluster runs and SQL statements succeed, but the tables of the source stop changing
and the slot is inactive in Postgres. The source retries every second. No SQL statement shows the error: it is in the log of the
compute node:

```text
replication slot `<slot>` starts at <slot position>, after the position up to which this source has
consumed the changes (<saved position>). The transactions committed between these two positions would
be skipped without any error.
```

**What to do**

- If **no change** of the published tables was committed between the two positions, confirm it. The source
  then starts without a restart:
  `ALTER SOURCE <source> CONNECTOR WITH (cdc.resume.cut.lsn = '<slot position>');`
- Otherwise, or if you are not sure, **recreate the source and its tables**. The missing changes are no
  longer in the slot. Confirming anyway loses them without any other message.

The confirmation is refused if the source stopped in the middle of a transaction, or if the slot has moved
past the confirmed position. In the second case, check again before giving the new position.

## Upgrading from 1.0.x

1. Take a meta backup, and keep it until you are sure of the new version.
2. Let running creations and initial snapshots finish. This is a precaution, not a requirement found in
   the code.
3. Stop every node, replace the image, start again. In a standalone deployment, that is one restart.
4. Check that `SELECT rw_recovery_status()` returns `RUNNING`, then the CDC sources and the sinks.
5. Run again the `ALTER SINK` statements listed in "Before you upgrade".

1.1.0 adds no meta store migration compared with 1.0.2. The new variables keep the alterations off.

**Tested**: an upgrade on existing data, with sources, sinks and functions. It starts from commit
`952da7de22` (2026-11-23), which is **older than 1.0.0**.
**Unverified**: an upgrade from the 1.0.0, 1.0.1 or 1.0.2 images themselves, and a rolling upgrade with
both versions running together.

## Going back to 1.0.x

**Unverified: no test covers it.** From reading the code:

- 1.0.2 ignores the new system and session parameters, with a log message.
- **Do not go back while an alteration is unfinished.** 1.0.x does not know how to finish or cancel it.
- **A view converted in place** (widened column) loses its format version. After a later upgrade, reads of
  it may be refused, and it must then be recreated.
- **A clone that has not copied its parent's data cannot go back.** 1.0.x does not know where to read it.
- **Protected backups** are no longer protected, and the protection is lost when the list of backups is
  next rewritten.
- The errors listed in "Before you upgrade" come back.

The other way is to restore the backup taken before the upgrade, with the 1.0.x image. That loses what was
written since. **For Postgres CDC, it also skips changes without any error**: the slot has moved on since the
backup, and 1.0.x does not compare it with the restored position. Recreate the Postgres CDC sources and
their tables after such a restore. **Unverified** as a whole: no test restores a backup this way.
