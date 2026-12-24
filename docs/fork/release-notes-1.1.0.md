# OwlyWave 1.1.0: release notes

For people who operate RisingWave. Base: upstream `v3.1.2`; previous version: OwlyWave 1.0.3 (tag `owlywave-v1.0.3`).

What is stated here comes from the code or from a test run. What nobody has run is marked
**Unverified**. The validated code is commit `115fdea12d`, all jobs green twice: a debug build with every
test (GitHub run 51652581883), and the production image itself (run 51662285044: upgrade, alterations in
place, clones, Kafka readers). The second run has 16 of the 32 SQL test files of the alterations in place:
the others use test settings that only exist in a debug build. No measurement on a production-size cluster
is included.

## In short

- **Alter a view without rebuilding what depends on it.** `ALTER MATERIALIZED VIEW ... AS`,
  `ALTER VIEW ... AS` and `CREATE OR REPLACE VIEW` recompute what the new definition changes, then
  switch in one step. **Off by default.**
- **Clone an environment.** A second cluster starts from a backup and reads the data of the first
  one without writing to it. It does not start before you have decided what it does with each external
  source and sink of the first one.
- **Fixes of silent data errors** present in 1.0.x (two of them already
  fixed in 1.0.3). See "Before you upgrade".
- **Going back to 1.0.x is not supported.** It worked in our tests only while no alteration was
  unfinished, and not for everything. Take a backup first. See "Going back to 1.0.x".

## Before you upgrade: errors that 1.0.x may have left

Upgrading stops these errors. It does not repair rows that are already wrong. The first two are fixed
since 1.0.3, but 1.0.3 does not repair the rows either.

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
- a restore that asks what the clone does with each external system before its first start (below), and
  the clone-side tool ([tool](evolutions/environment-clone-tool.md));
- a restore done by the meta node itself, complete or without effect on Postgres and SQLite; on MySQL,
  a half-done restore is refused at startup ([bootstrap](evolutions/environment-clone-bootstrap.md));
- the copy of the parent's data in the background, with its progress
  ([repatriation](evolutions/environment-clone-repatriation-progress.md));
- the protection of the parent's backup ([protection](evolutions/environment-clone-backup-protection.md)).

**Before the first start, you decide for each external source, sink and `CONNECTION`**

- Send it to a system of the clone, keep it on the one of the parent, or (sinks) pause it. The restore is
  refused before it writes anything while a decision is missing, and lists them all.
  `--clone-overrides-template` prints the file to fill in.
- A kept sink writes into the target of the parent. Each one must be named.
- A kept source can harm the parent: Postgres CDC consumes its replication slot, Pub/Sub and NATS take
  its messages. These must be named, or get an identity of their own
  ([what each connector does](evolutions/environment-clone-tool.md#what-a-kept-source-does-to-the-parent)).
- A redirected source needs **the same history at the same positions**. A Kafka offset that is missing
  stops the source with an error. A topic with the right offsets but other messages cannot be detected.
- After the first start, moving a source means creating it again and reading it all again. Only a JDBC
  sink can change its target.

**Limits to know**

- **A redirected source or sink needs its own schema registry.** Give it in `format_encode`, in the
  overrides file; otherwise the restore is refused before it writes anything, and lists the objects
  concerned. A source or sink that is not redirected keeps the registry of the parent, which RisingWave
  only reads; the restore reports it. ([Schema registries](evolutions/environment-clone-tool.md#schema-registries))
- Iceberg and Delta Lake sinks: the epochs that the parent had prepared but not committed are left to it.
  The restore names them: check that a redirected target has them.
- Secrets and UDF endpoints are not redirected: an option held in a secret of the parent keeps its value,
  unless you give a new one.
- **Unverified**: what a kept or redirected source of another connector than Kafka and Postgres CDC does.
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
- **A Kafka broker that is slow or down no longer crashes the compute node** when the readers of its
  sources are replaced meanwhile, by a recovery or an `ALTER SOURCE`. Every earlier version is concerned
  ([details](corrections/kafka-reader-dropped-during-build.md)).
- **`INSERT`, `UPDATE` and `DELETE` no longer fail after a restart** with "Streaming vnode mapping not found".
  It happened when the frontend connected to the meta node during the recovery. A secret created
  while a compute node starts is no longer missed by it either. Every earlier version is concerned
  ([details](corrections/notifications-without-version-lost-at-startup.md)).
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
and the slot is inactive in Postgres. The source retries every second. No SQL statement shows the error:
it is in the log of the compute node:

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

### A Kafka source can refuse to skip lost messages

`scan.resume.require.saved.offset = 'true'` stops a source whose saved offset has left the topic, instead
of going on silently from the oldest message. Off by default; a clone has it on every Kafka source.

## Upgrading from 1.0.x

1. Take a meta backup, and keep it until you are sure of the new version.
2. Let running creations and initial snapshots finish. This is a precaution, not a requirement found in
   the code.
3. Stop every node, replace the image, start again. In a standalone deployment, that is one restart.
4. Check that `SELECT rw_recovery_status()` returns `RUNNING`, **then that a `FLUSH` succeeds**: the status
   can say `RUNNING` before the database itself has recovered. Then check the CDC sources and the sinks.
5. Run again the `ALTER SINK` statements listed in "Before you upgrade".

1.1.0 adds no meta store migration compared with 1.0.2. The new variables keep the alterations off.

**Tested** (debug build): upgrades from 1.0.3 with the validated code (GitHub run 51652581883), and from
1.0.2 with the previous assembly (51533086071), with selective barriers on and off. Sources, sinks, functions,
`SELECT *` views, views with NUMERIC keys, CDC tables of both engines with changes made during the stop, and
a sink with a damaged definition. After the restart, contents are right and the alterations in place work,
including, from 1.0.3, on a view that another one reads through an index.
**Tested with the production images**: the same upgrade from the published 1.0.3 (built as `1.0.3-rc2`), with
selective barriers on and off, on amd64 (run 51662285044) and on arm64 (locally).
**Unverified**: an upgrade from 1.0.0 or 1.0.1, and a rolling upgrade with both versions running together.

**Known defect, also in 1.0.x and upstream `v3.1.2`**: a node that is being stopped can end with exit code 1
and "worker expired" in its log, instead of stopping cleanly. It is rare, and has no effect on the data.

## Going back to 1.0.x

**Not supported.** This is what the tests showed when 1.0.2 or 1.0.3 was started again on the same data
(GitHub runs 51533086071 and 51533087725, on the assembly before the last two changes: views read through
an index, schema registries of a clone). No test gave wrong contents without an error.

| State when 1.0.x starts | On 1.0.x | Back on 1.1.0 |
|---|---|---|
| Nothing altered in place | Contents identical, writes right | Works |
| Alterations finished | Contents identical, writes right | A view **converted in place** (widened column) refuses every read ("row format 1, latest 0"). **Recreate it.** |
| Alteration interrupted before its switch | Works | Works |
| Alteration interrupted during its switch | **Does not start**: the recovery fails again and again ("has tables with different table ids"), or the meta node stops ("has different committed epoch") | The alteration is finished; same limit for converted views |

If 1.0.x does not start for this reason, start 1.1.0 again: it finishes the alteration.

Also, from reading the code:

- 1.0.x ignores the new system and session parameters, with a log message.
- **A clone that has not copied its parent's data cannot go back.** 1.0.x does not know where to read it.
- **Protected backups** are no longer protected, and the protection is lost when the list of backups is
  next rewritten.
- The errors listed in "Before you upgrade" come back (the first two only before 1.0.3).

The other way is to restore the backup taken before the upgrade, with the 1.0.x image. That loses what was
written since. **For Postgres CDC, it also skips changes without any error**: the slot has moved on since the
backup, and 1.0.x does not compare it with the restored position. Recreate the Postgres CDC sources and
their tables after such a restore. **Unverified** as a whole: no test restores a backup this way.
