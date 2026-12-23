# With selective barriers, rows were lost when their table was altered

- **Kind**: fork bug (selective barriers; rows silently lost). Found on 2026-12-23 by the
  end-to-end test of an automatic schema change under a `SELECT *` view.
- **Affected versions**: OwlyWave 1.0.0, 1.0.1 and 1.0.2, when `enable_selective_barrier = true`
  (off by default). Upstream is not concerned: it has no selective barriers.

## Symptom

A row written around a change of its table never reaches RisingWave, without any error:

- **Table of a shared CDC source** (Postgres, MySQL..., Debezium or native engine): after an
  `ALTER TABLE`, or an automatic schema change (`auto.schema.change = 'true'`, Debezium only), the
  first rows of that table are missing. After an automatic change on Postgres this is the usual
  case, not a rare race: the change is announced together with the first row written after it.
- **Table written with SQL or a webhook**: rows inserted into an idle table just before an
  `ALTER TABLE`, a change of parallelism or an automatic rescale can be missing, although the
  `INSERT` succeeded.

A lost row can be an insert, an update (the old values stay) or a delete (the row stays). Every
materialized view and sink below the table misses it too. The other tables of the source are not
concerned.

## Cause

With selective barriers a fragment without input receives no barrier: it sleeps. The rows that
arrive for a sleeping table are held until a barrier wakes it up. Two holders did not survive a
command that replaces the table:

- **The shared CDC source** holds the rows of each table for its `CdcFilter` fragment, saved with
  the offset that covers them. An `ALTER TABLE` replaces that fragment, but the barrier of the
  command does not carry the new routes: they come with the next one. The rows in between were held
  for the old fragment, and the next barrier discarded them as rows of a dropped table.
- **The DML executor** of a table holds the inserted rows in memory. When the barrier of the
  command was also the one that woke the table up, it stopped the actor while the rows were still
  waiting to be emitted after this barrier.

A second defect of the routes blocked rows instead of losing them: when the last routed table of a
source lost its route (a second table created from the same upstream table), the message that said
so looked like "no change". If one of the two tables was then altered or dropped, the source held
the rows of that upstream table for a fragment that no longer existed, until the next restart.

## Fix

- Held CDC rows follow the name of their table: they are routed again whenever routes arrive, and
  also after a restart. The rows of a table without route are emitted.
- The source is told when there is no route left.
- Before every command that replaces or reschedules a job, a flush barrier wakes every fragment up
  and releases the rows held, so that the command finds none. It costs one more barrier per such
  command, and none when selective barriers are off.

**Upgrade and downgrade**: the format of the held rows does not change. Rows held by an affected
version, saved under the id of the old fragment, are delivered by the fixed version. After a
downgrade, the affected version reads the rows held by the fixed one, with the bug described here.

## Workaround on the affected versions

Set `enable_selective_barrier = false` in `[meta.developer]`, run `FLUSH`, and restart the meta node
(the whole node in a standalone deployment) **before** changing a table. The held CDC rows are
delivered at the first barrier after the restart. Rows already lost do not come back.

## How to find lost rows

There is no log line for them. Concerned are the tables changed while selective barriers were on:

- automatic schema changes: `Table replaced success` in the log of the meta node gives the time and
  the table;
- `ALTER TABLE` and changes of parallelism: the query log of the frontend.

For a CDC table, compare it with the upstream table once writes have settled: the number of rows,
then the keys and the values of the rows written around the change. For a table written with SQL,
only its writer can tell.

## How to repair

- **Missing or outdated CDC row**: write the row again upstream (an `UPDATE` of the row, even
  without a new value). With the default replica identity, Postgres does not send again a large
  (TOAST) column that the `UPDATE` does not set: set these columns too.
- **Row that should have been deleted**: insert the same key upstream, then delete it.
- **When the lost rows are not known**: drop the table and create it again, with the views and
  sinks that depend on it. It is read entirely from the upstream database.
- **Table written with SQL**: insert the missing rows again.

## Tests

- `cdc_router.rs`: rows held during the replacement of their table, with and without a restart; rows
  held under an old fragment id by a released version; a table that loses its route.
- `selective.rs`, `schedule.rs`: a command that stops actors is preceded by a flush barrier, which
  releases the held rows.
- `e2e_test/streaming/selective_barrier/alter_table_after_insert.slt`: `INSERT` into an idle table,
  followed at once by `ALTER TABLE` (add, drop) and `SET PARALLELISM`.

## Upstream status

Not applicable (code of the fork).
