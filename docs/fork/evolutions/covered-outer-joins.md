# Outer joins whose preserved rows all match

| | |
|---|---|
| Kind | optimizer rule, catalog |
| Branch | `planner/covered-outer-joins` |
| Status | prototype |
| Variables | `streaming_reduce_covered_outer_joins`, `batch_reduce_covered_outer_joins` (false) |

## Summary

`t LEFT JOIN x ON t.id = x.id` pads the rows of `t` without a match. When `x` is a materialized
view that holds a row for every row of `t` (a status view built from `t` with left joins and
projections), no row is ever padded and the join is an inner join. The planner did not know it,
so a filter on the columns of `x` that accepts `NULL`s (`x.status IS NULL OR ...`,
`coalesce(x.status, '') NOT IN (...)`) stayed above the join, and the join kept every row of `x`
in its state where a few pass the filter.

With `streaming_reduce_covered_outer_joins`:

- a new materialized view records in its catalog the *inclusions* proven between its rows and
  those of the relations that it scans: it *covers* a relation on some columns (every row of the
  relation has a row of the view with the same values) or is *within* it (every row of the view
  has such a row in the relation);
- in the plan of a new streaming job, an outer join right below a filter on its optional side,
  whose condition only compares columns of the preserved side that are within a relation `S`
  with columns of the optional side that cover `S`, becomes an inner join (a full join becomes
  a left or right join). The predicate pushdown then moves the filter below the join, into the
  scan of the optional side.

`batch_reduce_covered_outer_joins` applies the rule to batch queries, with the same recorded
inclusions.

## Planning metadata only

The inclusions are stored in the cardinality of the table (`Cardinality`, field 1004,
`ProvenInclusion`), next to the proven unique keys (1001), functional dependencies (1002) and
never-`NULL` columns (1003): no schema migration, and a view created by another version or
without the variable has none. The primary key, the distribution and the storage of the view do
not depend on them. A pair that refers to a column that the view no longer has is dropped when
the catalog is read.

Only the inclusions with the relations that the view scans itself are recorded. A chain (the view
`x2` reads `x`, which covers `t`) is followed in the catalog when a job is planned, at most 8
views deep.

## Correctness

See the design note (`docs/dev/src/design/streaming-plan-reduction.md`, section "Outer joins whose preserved rows all match") for the
derivation of the inclusions and the proof. In short:

- at a barrier (or in the snapshot of a batch query) the preserved side, the optional side and
  `S` are read at the same epoch; a row of the preserved side holds the values of a row of `S`,
  which has a row in the optional side with the same values; they are not `NULL` (column facts)
  or the comparison is `IS NOT DISTINCT FROM`, so the condition is true on the pair: every
  preserved row matches and the outer join pads nothing;
- between two barriers the two plans may differ (the outer join outputs a padded row, then
  corrects it): the materialized result is the same at every barrier;
- the relations must change in the same epochs: a scan of another database, a scan
  `FOR SYSTEM_TIME AS OF`, a table with `retention_seconds` or stored outside Hummock give no
  inclusion; a view created with `EMIT ON WINDOW CLOSE` or with `retention_seconds` records none.

## `ALTER MATERIALIZED VIEW .. AS`

The rows of an altered view are those of its former query, changed by the new one: an inclusion
proven for either query does not hold for them (a row kept by the former filter stays when the
new filter no longer sees its deletion). So:

- an altered view records no inclusion;
- a view with recorded inclusions (created with `streaming_reduce_covered_outer_joins` on) that
  another object reads is not altered (`Not supported: altering the query of a materialized view
  with recorded inclusions that other objects read`): the plan of a job that reads it may rely on
  them. The error names the variable and says to recreate the view. Which jobs rely on an
  inclusion is not recorded (a sink has no catalog of planning metadata to hold it), so every
  object that reads the view counts. A view created with the variable off records nothing and is
  altered as before.

With this, neither a running job nor a new one relies on an inclusion that an `ALTER` broke.

## Default

Off. The rule is exact, and its plan differs from the original one only by the type of one join
(no degree table, no padded row to retract) and by the place of the conjuncts on the optional
side, now below the join: it runs after join ordering, so the join keeps its place, and it
leaves alone a join without such a conjunct or with one that may raise an error. What it adds is
a new kind of catalog fact, which refuses `ALTER MATERIALIZED VIEW .. AS` on a view that recorded
inclusions and that other objects read. That restricts a user action, so the variables are not a
gain without compromise and stay off (decision of 2026-12-06).

## Tests

- Unit: `test_proven_unique_keys_round_trip` (the inclusions go through the cardinality).
- Planner: `covered_outer_joins.yaml`.
- Differential: `e2e_test/streaming/reduce_covered_outer_joins.slt` (generated by the `.gen.py`
  next to it): 18 queries materialized with and without the variable and compared with the batch
  query planned without and with `batch_reduce_covered_outer_joins`, after the backfill and after
  rounds of inserts, updates and deletes on both sides; the refused and the accepted `ALTER`.

## Limits

- Only an outer join right below a filter with a conjunct that reads the optional side only,
  all such conjuncts being deterministic and unable to raise an error.
- The condition of the join must hold nothing but equalities between plain columns (no cast, no
  expression, no other conjunct on the optional side).
- The compared columns of the preserved side must be proven never `NULL`, unless compared with
  `IS NOT DISTINCT FROM`: a column declared `NOT NULL` in its table (also read through views that
  are within the table), an `IS NOT NULL` filter, or a column that an inner join below compares
  with `=`. A primary key column is not enough: RisingWave accepts `NULL` in a primary key
  column that is not declared `NOT NULL`.
- An optional side with a filter gives no coverage, except `IS NOT NULL` on a compared column.
- A view over a set-returning function, a filter, an inner join that may lose rows, `EXCEPT`,
  `INTERSECT`, a window (`HOP`, `TUMBLE`) or grouping sets records no coverage.
