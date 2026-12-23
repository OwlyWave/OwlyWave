# Changes were lost when a CDC table was altered or rescaled during its initial snapshot

- **Kind**: upstream bug (rows silently wrong). Found on 2026-12-23 while reading the code that
  stops actors for
  [selective-barriers-rows-lost-by-table-change.md](selective-barriers-rows-lost-by-table-change.md).
- **Affected versions**: OwlyWave 1.0.0, 1.0.1 and 1.0.2, and upstream 3.1.2, whatever the setting of
  selective barriers. Not concerned: tables whose snapshot is read in parallel
  (`backfill.parallelism`), and tables whose initial snapshot is finished.

## Symptom

While the initial snapshot of a CDC table is still being read, the table is altered (`ALTER TABLE`,
automatic schema change) or its actor is moved (change of parallelism, automatic rescale). An update
or a delete made upstream just before, on a row that the snapshot had already read, never reaches
RisingWave: the old values stay, or the deleted row stays. There is no error, and nothing corrects
it later.

## Cause

During the snapshot, the actor buffers the changes of the upstream table and emits them at each
barrier, for the rows already read. At the barrier that stops it, it left without emitting this
buffer or saving its position. The offset of the source already covered these changes, and the actor
that takes over does not read these rows again.

## Fix

The barrier that stops the actor is handled like any other: the changes of the rows already read are
emitted and the position is saved. Backport of the upstream fix
[#28457](https://github.com/risingwavelabs/risingwave/pull/28457) (2026-12-19).

With selective barriers, it needs the flush barrier described in the correction linked above: the
barrier that stops the actor is then never the one that wakes it up, at which nothing may be emitted.

## Workaround on the affected versions

Do not alter or rescale a CDC table before its initial snapshot is finished.

## How to find and repair wrong rows

Compare the keys and the values with the upstream table. Repair as described in the correction linked
above: write the row again upstream, or drop the table and create it again.

## Tests

- `cdc_backfill.rs`: `test_stop_barrier_emits_buffered_changes`,
  `test_stop_barrier_persists_snapshot_position`.
- `e2e_test/source_inline/cdc/postgres/postgres_alter_table_during_backfill.slt`: an update and a
  delete just before an `ALTER TABLE` during the snapshot.

## Upstream status

Fixed on `main` by #28457, marked for a cherry-pick to the 3.1 releases. Remove this backport when the
base version contains it.
