# Postgres CDC backfill of a text primary key in a non-byte collation

- **Kind**: upstream bug (streaming, CDC backfill of Postgres tables; wrong results with backfill
  v1, panic of the compute node with backfill v2). Found by the local CDC backfill bench of the
  fork (2026-12-07, synthetic data).
- **Affected versions**: upstream `v3.1.2` and every fork build up to rc21 included, with the
  Debezium engine as with the native engine of the fork (the backfill reader is shared).

## Symptom

A Postgres table whose primary key is `text` or `varchar` in a collation other than `C` / `POSIX`
(for example `en_US.utf8`, the default collation of most Postgres servers, including the
`postgres` docker images), with keys whose orders differ between the collation and the bytes
(`'a_1'`, `'ab'`, `'B'`, ...), is created as a CDC table while the upstream table changes:

```sql
-- Postgres, database in en_US.utf8
CREATE TABLE t (id text PRIMARY KEY, v int);
INSERT INTO t SELECT CASE WHEN g % 2 = 0 THEN 'a_' ELSE 'ab' END || g, g
FROM generate_series(1, 500000) g;
-- RisingWave, while updates and deletes run on t
CREATE TABLE t (id varchar PRIMARY KEY, v int) FROM pg_source TABLE 'public.t';
```

- Backfill v1 (one reader): after the backfill the RisingWave table differs from the upstream
  table. On the bench (500 000 rows, about 1.5 M changes during the backfill): 1 575 rows
  more in RisingWave (deletes lost), and rows with stale values (updates lost).
- Backfill v2 (`backfill.parallelism`): the compute node panics at the start of the backfill
  (`assert_consecutive_splits`, `cdc_backill_v2.rs`), then the CREATE fails with
  `failed to collect barrier: notifier dropped`.

Correct result: the RisingWave table equals the upstream table.

## Cause

The backfill reads the upstream table in primary-key order (`ORDER BY pk`, `WHERE (pk) > (cursor)`,
range predicates of the splits), and Postgres orders text by the collation of the column. The
backfill executor compares the same keys in RisingWave, which compares strings by their UTF-8
bytes: to decide whether a change read from the WAL falls in the part of the table already read,
and to check that the splits are consecutive. When the two orders differ, a change is applied to
a key not read yet (then overwritten by the snapshot) or dropped for a key already read (v1), and
the splits computed in the collation order are not increasing in byte order (v2 panic).

## Fix

Backport of the Postgres part of upstream risingwavelabs/risingwave#26444 (upstream author kept),
branch `fork/cdc-backfill-collation-safe-order`:

- The reader reads the collation and the type of every primary-key column from the catalog.
  `text` / `varchar` columns are read with `COLLATE "C"` in every order, range and split query
  (byte order, the order of RisingWave). Columns already in `C` / `POSIX` keep their expression.
- A `text` / `varchar` key in another collation needs a valid, ready, non-partial B-tree index
  whose leading keys are the primary-key columns with `COLLATE "C"`, otherwise the queries would
  sort the whole table: without such an index the reader is refused.
- Key types whose Postgres order cannot match the decoded values are refused: `citext`, enums,
  arrays, `bpchar` (blank padding), `jsonb`, and any key when `server_encoding` is not `UTF8`.
- The table option `bypass_pk_order_validation = 'true'` skips these checks (upstream option).

Fork additions (same branch):

- The check runs at `CREATE TABLE ... FROM source TABLE ...` (backfill on, `snapshot` not
  `'false'`), so that the statement fails with the message instead of a backfill that retries
  forever. It is skipped when the declared primary key differs from the upstream one, which is
  refused by the existing check with its own message, and when the upstream database cannot be
  reached (the reader of the backfill checks again).
- The message gives both remedies:
  `CREATE INDEX ON "public"."t" ("id" COLLATE pg_catalog."C")`, or
  `ALTER TABLE "public"."t" ALTER COLUMN <column> TYPE <type> COLLATE "C"`.

Visible behaviour change: such tables, accepted before with possibly wrong results, are now
refused at creation until one of the remedies is applied. Tables created before the upgrade whose
backfill is finished are not affected (no reader is created). A backfill still running at the
upgrade fails to restart its reader until the index exists.

Tables already created with this bug are not repaired: compare them with the upstream table, and
create them again after adding the index.

## Tests

- Unit tests of the upstream pull request (ordering expressions, index selection, refused types,
  `bypass_pk_order_validation` option of the frontend).
- `e2e_test/source_inline/cdc/postgres/postgres_backfill_key_collation.slt` (fork): `en_US` keys
  of mixed prefixes, updates and deletes during the backfill; refused without index (both
  remedies in the message), exact with a `COLLATE "C"` index in v1 and v2 (composite key), exact
  with a `C` column.
- Local bench (2026-12-10, database in `en_US.utf8`, 500 000 rows of mixed-prefix text keys,
  about 1.3 M inserts, updates and deletes during the backfill, v1 and v2 with 4 actors): without
  index the CREATE is refused (v1 and v2); with an index on `(id COLLATE "C")` and with the column
  in the `C` collation, the RisingWave table equals the upstream table (same row count and same
  checksum of the sorted rows) in v1 and in v2. Before the fix the same v1 case kept 1 575 deleted
  rows and lost updates, and v2 panicked.
- Fork Validation: the SQL logic test runs against the `postgres:15` service of the workflow,
  whose default collation is `en_US.utf8`.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/26444>, not in `v3.1.2`.
Upstream checks when the reader is created; the check at creation and the second remedy in the
message are fork additions.
