# Union branches read without useless copies

| | |
|---|---|
| Kind | optimizer rule, engine (`Expand` with conditional copies) |
| Branch | `planner/union-scans-without-copies` (rule), `fork/conditional-expand` (executors) |
| Status | on by default |
| Variables | `streaming_merge_disjoint_union_scans`, `batch_merge_disjoint_union_scans`, `streaming_merge_union_scans_conditional_copies`, `batch_merge_union_scans_conditional_copies`, `streaming_expand_branch_column_key`, `streaming_project_set_element_key` (all true) |

## Summary

[`streaming_merge_union_scans`](union-scans.md) reads once the table that the branches of a
`UNION ALL` filter and project: an `Expand` makes one copy of every row per branch, a filter drops
the copies of the branches whose filter is not true, and `flag`, the number of the copy, enters the
stream key. Branches are usually disjoint (`status = 'a'` / `status = 'b'`, date ranges): `k - 1`
of the `k` copies are made only to be dropped, and every stateful operator above keys on one more
column. Four independent changes, each behind its own variable:

1. **Disjoint branches** (`*_merge_disjoint_union_scans`). When no row can pass the filters of two
   branches (the conjunction of two branch filters is never true: equalities to different
   constants, ranges that do not overlap, `IS NULL` against a comparison, a boolean column and its
   negation, `p` and `NOT p`, `e IS NULL` and `e IS NOT NULL`; the contradiction checks of
   `NeverTruePredicateRule`), each row gives at most one row: the number of its branch is computed
   from the row, no `Expand`, and the stream key stays the key of the table.

   ```text
   select k, a, 'a' as kind from t where st = 'a'
   union all
   select k, b, 'b' from t where st = 'b'

   StreamMaterialize { columns: [k, a, kind], stream_key: [k] }
   └─StreamProject { exprs: [t.k, Case(($expr1 = 0), t.a, t.b), Case(($expr1 = 0), 'a', 'b')] }
     └─StreamProject { exprs: [t.k, t.a, t.b, Case((t.st = 'a'), 0, 1) as $expr1] }
       └─StreamFilter { predicate: ((t.st = 'a') OR (t.st = 'b')) }
         └─StreamTableScan { table: t }
   ```

   Before: `StreamExpand` (two copies) + `StreamFilter(Case(flag ...))`, key `[k, kind]` (the
   view) and `[k, flag]` (any operator above), and an exchange by `(k, kind)` before the view.

2. **Overlapping branches** (`*_merge_union_scans_conditional_copies`). Each subset of the `Expand`
   may carry a condition, a boolean input column: the copy of a row for that subset is made only
   when the column is `TRUE` (`NULL` drops it, as a filter does). The conditions of the branches are
   computed once per row by a projection below the `Expand`, and the filter above it disappears.

   ```text
   StreamProject { exprs: [t.k, Case((flag = 0), t.a, t.b), Case((flag = 0), 'pa', 'pb')] }
   └─StreamExpand { column_subsets: [[..], [..]], conditions: [$expr1, $expr2] }
     └─StreamProject { exprs: [t.k, t.a, t.b, (t.a > 0) as $expr1, (t.b > 0) as $expr2] }
       └─StreamFilter { predicate: ((t.a > 0) OR (t.b > 0)) }
         └─StreamTableScan { table: t }
   ```

   A branch without a filter has no condition (`conditions: [true, $expr1]`).

3. **Key by the column that tells the branches apart** (`streaming_expand_branch_column_key`). A
   projection over the `Expand` that is not the top of the plan, and that outputs a column telling
   the branches apart (a different constant per branch, a call of an injective function with a
   different constant argument), is keyed by that column instead of the flag: the flag is neither
   output nor stored by the operators above. Example: `select kind, count(*), sum(v) from (<two
   overlapping branches>) group by kind` passes `[v, kind, t.k]` to the aggregation instead of
   `[v, kind, t.k, flag]`. The top of the plan of a materialized view is left to
   `streaming_reduce_stream_key`, which already does this for the view (`stream_key: [k, kind]`
   above). With branches merged as in 1, there is no flag to replace.

4. **Set-returning functions** (`streaming_project_set_element_key`). The existing stream key
   reduction does not look at `ProjectSet` (its rules only re-key the top of a view and join
   sides). A `ProjectSet` whose only set-returning function yields distinct values for one input
   row (`generate_series` and `range` of integers, `generate_subscripts`, `jsonb_object_keys`) is
   keyed by the value instead of `projected_row_id`:

   ```text
   select k, generate_series(1, a) as g from t
   before: StreamMaterialize { stream_key: [k, _rw_projected_row_id] }
   after:  StreamMaterialize { stream_key: [k, g] }
   ```

   `unnest` (an array may hold duplicates), `jsonb_each` (a struct), series of timestamps or
   decimals and a select list with two set-returning functions (the shorter result is padded with
   `NULL`) keep the position.

## Conditional `Expand` rather than a `ProjectSet`

The alternative without engine change is a `ProjectSet` over
`unnest(array_remove(ARRAY[CASE WHEN p0 THEN 0 END, ..], NULL))`. Not chosen:

- it allocates an array per row and evaluates the table function row by row, while the
  conditional `Expand` evaluates the conditions vectorized, once per row, and makes each copy from
  the same column arrays with a visibility bitmap (a copy that keeps no row is not emitted);
- its key holds `projected_row_id`, which shifts when the set of true branches of a row changes
  (a row that leaves branch 0 renumbers its copy of branch 1: a delete and an insert of a copy that
  did not change), unless item 4 is extended to it; the conditional `Expand` keeps the key
  `(key of the input, flag)` and item 3 applies unchanged.

The cost of the conditional `Expand`: one optional field per subset in `ExpandNode` (stream and
batch protobuf), the two executors, and the rules that rebuild an `Expand` (`ExpandToProjectRule`,
`ApplyExpandTransposeRule`, the DataFusion converter) leave a conditional one alone. A compute node
of an older version ignores the field and makes every copy: plans that use it need compute nodes of
this version.

## Exactness

**1, disjoint branches.** The read keeps the rows for which `common AND (c0 OR c1 ..)` is `TRUE`
(`ci`: what branch `i` requires besides what every branch requires). For such a row exactly one
`ci` is `TRUE`: at least one because the `OR` is `TRUE`, at most one because the predicates are
pairwise never `TRUE` together. `CASE WHEN c0 THEN 0 WHEN c1 THEN 1 .. ELSE k-1 END` returns that
branch (a `NULL` condition is not taken, as a filter drops the row; the `ELSE` is reached only when
`c0 .. c(k-2)` are not `TRUE`, then `c(k-1)` is). The union gives, for that row, exactly the row of
that branch and nothing else. Same multiset at every barrier, with duplicates in the table.

*An update that moves a row from branch 0 to branch 1* (`st` from `'a'` to `'b'`): the table
emits `U-(old) U+(new)` with the same key; the filter passes both (or turns the pair into a `-`
or a `+` when one side leaves every branch); the projection emits `U-(row of branch 0)
U+(row of branch 1)` with the same stream key `k`. The union emitted `-(k, branch 0)` and
`+(k, branch 1)`, two keys. The new pair is an update of one key whose other columns change, as
any update of a non-key column of a table: every operator handles it (a hash exchange whose
distribution columns differ between the two rows already splits the pair into a `-` and a `+`
going to different actors; joins, aggregations and top-n handle `U-`/`U+` as a retraction and an
insertion of the rows they carry; the materialized view overwrites the row of key `k`). The stream
key `k` is a valid stream key: at any instant at most one row per `k`, and the changes of one `k`
are the changes of one row of the table, in the order of the table.

**2, conditional copies.** A copy of the branch `i` is emitted for a row exactly when its
condition is `TRUE`, which is what the filter `CASE WHEN flag = i THEN ci END` kept. For update
pairs the executor rewrites the operations as the filter executor does: in the copy of branch 0, `U-` kept and `U+` dropped becomes a `-`; in the copy of branch
1, `U-` dropped and `U+` kept becomes a `+`; both kept stay a pair. Unlike the filter executor,
any sequence of operations is accepted: the filter of the scan below may already have turned a
pair into an invisible `U-` followed by a `+` (or a `-` followed by an invisible `U+`); an
unpaired `U-` or `U+` is handled as a `-` or a `+`. (The first validation run, which reused the
filter executor's function, crashed on exactly that sequence.) The stream key `(key, flag)`
is unchanged. Upsert inputs use the upsert filter (every input row with a false condition becomes
a delete of its copy).

**3, key by the branch column.** The new key holds the old one without the flag, plus a column
`c` that holds a different non-`NULL` constant in each branch (or an injective call with a
different constant argument): for every message, `c` gives the branch, hence the flag. Messages
with equal new keys have equal old keys, so the changes of one value of the new key are changes of
one value of the old key, which already reach every consumer in order (the argument of
`streaming_reduce_stream_key`, checked by the same function `key_determined`). A row that moves
between branches changes both `flag` and `c`: a `-` and a `+` of two keys, as before.

**4, set-returning function.** The `ProjectSet` executor emits every change of an input row as
deletes of its old rows and inserts of its new ones (never an update pair). For one input row the
values are distinct, so `(input key, value)` is unique at any instant, and determines the input key
message by message: the changes of one value of the new key are changes of one input row, in
order.

## Tests

- Planner: `union_scans_without_copies.yaml` (disjoint: 2, 3 and 8 branches, ranges, `IS NULL`,
  boolean, negation, exclusion, shared sub-plan, batch; overlapping: 2, 3 and 8 branches, with and
  without a column telling the branches apart, `NULL` filters, a branch without a filter, batch;
  join, aggregation and top-1 above the branches; set-returning functions, `unnest` and two
  functions left alone; the variables off).
- Executors: unit tests of the stream `Expand` (update pairs split by the conditions) and of the
  batch `Expand`.
- Differential: `e2e_test/streaming/union_scans_without_copies.slt`, four actors per fragment:
  25 queries materialized with every variable on and with the union read branch by branch, both
  compared, and compared with the query computed in batch with the batch variables on, after the
  backfill, inserts, updates that move rows between branches and to and from `NULL`, deletes, the
  table emptied and filled again.

## Limits

- Item 3 applies to a projection directly over the `Expand`. When the planner moves the
  computation of the column that tells the branches apart above a join (the join reads the
  `Expand` directly), the join is still keyed by the flag.
- A `ProjectSet` keyed by its value still outputs `projected_row_id`, as a hidden column of a view.
- Not done for a `UNION ALL` that is not merged (its branch number `$src`): only the top of a view
  replaces it (`streaming_reduce_stream_key`).

## Default

All on by default. Items 1, 3 and 4 only remove work (no copy, a narrower key) and do not change
the engine; the differential test is green on the validation. Item 2 needs compute nodes that
understand the new field of `ExpandNode` (`fork/conditional-expand`): the deployments run one
standalone binary, so the frontend and the compute nodes always have the same version. A cluster
with compute nodes of an older image must set `streaming_merge_union_scans_conditional_copies` and
`batch_merge_union_scans_conditional_copies` to false until they are upgraded.

## Upstream relation

Not present in upstream RisingWave v3.1.2. Not proposed.
