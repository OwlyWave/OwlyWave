# Postgres CDC table backfill: split computation, split bounds, initial load

| | |
|---|---|
| Kind | engine (CDC backfill of Postgres tables) |
| Branches | `fork/cdc-split-outside-ddl-lock`, `fork/cdc-split-bounds-from-statistics` (continues `fork/cdc-backfill-collation-safe-order`), `fork/cdc-initial-load-conflict-check` |
| Status | candidate |
| Configuration | none |

Three changes to how a CDC table created from a shared Postgres source (`CREATE TABLE ... FROM
source TABLE '...'`) loads the upstream table. The fourth fix of the same series, the order of
text keys, is a correction: [pg-cdc-backfill-text-key-collation.md](../corrections/pg-cdc-backfill-text-key-collation.md).

## Split computation outside the DDL locks (`fork/cdc-split-outside-ddl-lock`)

Before a parallel backfill (v2, `backfill.parallelism`) starts, the meta node splits the upstream
table into primary-key ranges and stores them with the job. In upstream `v3.1.2` the splits are
computed in `build_stream_job`, while the creating job holds the creation permit
(`max_concurrent_creating_streaming_jobs`, 1 by default) and the reschedule read lock. The
computation only reads the upstream table, but it can take minutes: the old method runs one
index scan per split, which reads the heap when the table has no visibility map (never vacuumed).
On a 2 M-row never-vacuumed table it took 438 s, and every other DDL of the cluster waited.

The splits are now computed in `create_streaming_job` from the fragment graph, before the job
catalog is created and before the permit and the lock are taken
(`compute_parallel_cdc_table_snapshot_splits`), then persisted in `build_stream_job` as before
(`persist_parallel_cdc_table_snapshot_splits`).

Why the result is the same: the splits depend only on the upstream table and the options of the
table, not on the catalog nor on the other jobs. They cover the whole key space (first split
unbounded below, last split unbounded above) whatever the rows are when they are read, so rows
changed between the computation and the start of the backfill are read by the split whose range
holds them. They are persisted with the job as before, so a recovery reads the same splits. A
failed computation happens before anything is created and leaves nothing to clean up.

Test: `e2e_test/source_inline/cdc/postgres/postgres_backfill_split_outside_ddl_lock.slt` holds an
`ACCESS EXCLUSIVE` lock on the upstream table for 20 s, so that the split computation waits, and
creates another table meanwhile within 10 s (it waited for the whole computation before).

## Split bounds from the statistics of Postgres (`fork/cdc-split-bounds-from-statistics`)

The old method finds the bounds one after the other: for each split, a query reads
`backfill.num_rows_per_split` keys from the previous bound in the index (hundreds of queries for a
big table, each one reading the heap without a visibility map). The new method, tried first in
`as_uneven_splits`:

1. One catalog query: `reltuples`, `relpages` and the current size of the table, and the type of
   the split column. Estimated rows = density of the last `ANALYZE` times the current number of
   pages (as the planner of Postgres estimates it).
2. Candidate bounds: `pg_stats.histogram_bounds` and `most_common_vals` of the split column (the
   leading primary-key column), cast to the column type; or, when the table was never analyzed or
   the statistics hold fewer values than the splits wanted, a sample of about 2000 pages
   (`TABLESAMPLE SYSTEM (p) REPEATABLE (0)`), which also estimates the rows of a never-analyzed
   table.
3. The candidates are sorted and deduplicated in the order RisingWave compares the values, and
   `ceil(rows / num_rows_per_split) - 1` of them, evenly spaced by rank, are the bounds.

When the statistics and the sample cannot be used (query error, no estimate), the old method runs,
unchanged.

Why the splits are exact: the first split is unbounded below, the last one unbounded above, and
the bounds are strictly increasing, so the ranges `(-inf, b1), [b1, b2), ..., [bn, +inf)` hold
every key exactly once whatever the rows are. The bounds are sorted in the order of RisingWave,
which is the order of the queries of the backfill: text and varchar keys are read with
`COLLATE "C"` (byte order, see the correction above), uuid values compare as their lowercase text
in both systems, numbers and times compare by value. For the key types whose Postgres order may
differ (`citext`, enums, ... accepted only with `bypass_pk_order_validation`, arrays, `jsonb`,
intervals) the statistics are not used and the old method computes the bounds in the order of
Postgres. Only the sizes of the splits are estimates: a split may hold more or fewer rows than
`backfill.num_rows_per_split`.

Composite keys are split on their leading column, as before (`backfill.split_pk_column_index`).

Measurements (local bench of 2026-12-10, synthetic data, Postgres 15 on the same machine, 2 M
rows of a text key; time of the split computation in the meta node, same data, a build without
and a build with the change):

| Table | Splits | Index scans (before) | Statistics or sample (after) |
|---|---|---|---|
| never vacuumed, cold cache | 101 (`num_rows_per_split = 20000`) | 4.0 s | 0.1 s (sample, never analyzed) |
| never vacuumed, warm cache | 101 | 6.5 s | 0.1 s |
| never vacuumed, cold cache | 21 (`num_rows_per_split = 100000`) | 5.6 s | 0.1 s |
| vacuumed, cold cache | 101 | 0.3 s | 0.0 s |

The 20 splits estimated from the sample for the never-analyzed table held 92 000 to 106 000 rows
each (100 000 wanted). The time of the old method grows with the table and the state of its
visibility map: 11 s on the same table with an earlier build, 438 s on a bigger never-vacuumed
table.

Test: `e2e_test/source_inline/cdc/postgres/postgres_backfill_split_bounds.slt` (int, bigint,
numeric, uuid, text, varchar with mixed-case and non-ASCII prefixes, timestamp, composite key,
empty table, never-analyzed table; v2 with several splits, rows changed during the backfill);
unit test `test_pick_split_bounds`.

## Initial load without conflict check (`fork/cdc-initial-load-conflict-check`)

Backport of upstream risingwavelabs/risingwave#27620 (author kept). The materialize of a table
whose changes nobody reads (no downstream, no subscription) already replaces the overwrite
conflict check, one state lookup per row, with a plain write: an insert over an existing key then
overwrites it in the state table, and the inconsistent changes it emits have no reader. Postgres
CDC tables with TOAST-able columns (`text`, `varchar`, `jsonb`, `bytea`, ...) were left out: the
lookup is where the Debezium placeholder of an unchanged TOAST value is replaced with the previous
value of the row. The demotion now applies to their chunks that hold no placeholder, which
includes every snapshot row of the backfill (a snapshot reads whole rows), and the rows of a
demoted chunk are written through the cache of the materialize, so that a later placeholder is
filled from the current row, not from a stale cached one. A chunk with a placeholder keeps the
check.

Why the result is the same: the state table holds, for each key, the last row written, with or
without the check; the check only changes the changes emitted downstream (an update instead of an
insert), which nobody reads when the demotion applies (the state table is in inconsistent-op mode
only without downstream). The placeholder rows still go through the cache, which holds either the
row read from the state table or the last row written through it.

Limit: a CDC table that already has a downstream (materialized views or sinks created on it)
during its load keeps the per-row check, which builds the retractions of its downstream.

Measurements (local bench of 2026-12-10, 2 M rows with text and jsonb columns, Postgres table
in the OS page cache, fresh cluster per run, three runs per build, rows/s over the whole load):

| Backfill | Before | After |
|---|---|---|
| v2, 2 actors | 13 060, 29 587, 49 524 | 89 921, 63 228, 51 552 |
| v1, `snapshot.batch_size = 10000` | 28 520, 35 359, 40 358 | 55 086, 55 134, 56 657 |

The runs are noisy (the cache of Postgres warms up from run to run), but every run after the change
is faster than every run before it with one actor, and the median doubles with two.
