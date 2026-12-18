# Branches of the fork

The fork is an upstream version plus two layers of branches. Each layer has its integration
branch, rebuilt by a script that merges the branches of the layer in a fixed order.

| Layer | Branches | Start from | Integration branch | Script |
|---|---|---|---|---|
| Engine: everything that is not a rewrite rule of the planner (fixes of upstream code, features of the engine, tooling, these notes) | `fork/*` | the upstream tag (`v3.1.2`) | `integration/v3.1.2-engine` | `scripts/fork/rebuild-integration.sh` |
| Planner: the rewrite rules of the optimizer, one branch per rule or per family of rules that share their code | `planner/*` | the engine integration branch | `integration/v3.1.2-planner` | `scripts/fork/rebuild-planner-integration.sh` |

`integration/v3.1.2-planner` is what the images are built from. Both layers are checked by
`.github/workflows/fork-branches-check.yml` (every branch alone, then the two rebuilds) and the
planner integration branch by `.github/workflows/fork-validation.yml`.

```mermaid
graph LR
  tag["upstream tag v3.1.2"] --> fork["fork/* branches"]
  fork --> engine["integration/v3.1.2-engine"]
  engine --> common["planner/common"]
  common --> rules["planner/&lt;rule&gt; branches"]
  rules --> combined["planner/combined-rules"]
  combined --> planner["integration/v3.1.2-planner"]
```

## Engine layer

Merge order of `scripts/fork/rebuild-integration.sh`. A branch starts from the upstream tag unless
the last column names the branch it continues (it changes the same lines).

| Order | Branch | Continues |
|---|---|---|
| 1 | `fork/fix-snapshot-backfill` |  |
| 2 | `fork/fix-batch-hash-agg-spill` |  |
| 3 | `fork/fix-streaming-sum-null` |  |
| 4 | `fork/fix-locality-provider-buffer` |  |
| 5 | `fork/fix-batch-outer-join-null-rows` |  |
| 6 | `fork/fix-last-seen-value-null` |  |
| 7 | `fork/fix-webhook-unready-worker` |  |
| 8 | `fork/fix-e2e-compaction-group-race` |  |
| 9 | `fork/fix-system-params-lock-deadlock` |  |
| 10 | `fork/fix-shared-buffer-pending-imms` |  |
| 11 | `fork/upstream-sink-fixes` |  |
| 12 | `fork/fix-noop-update-equal-values` | `fork/upstream-sink-fixes` |
| 13 | `fork/upstream-backports` |  |
| 14 | `fork/selective-barriers` |  |
| 15 | `fork/hash-agg-new-group-state-reads` | `fork/fix-last-seen-value-null` |
| 16 | `fork/pg-cdc-native-engine` |  |
| 17 | `fork/cdc-slot-advance-defaults` | `fork/pg-cdc-native-engine` |
| 18 | `fork/postgres-sink-group` |  |
| 19 | `fork/postgres-sink-wal-retention-budget` | `fork/postgres-sink-group` |
| 20 | `fork/sink-append-only-force-compaction` | `fork/upstream-sink-fixes` |
| 21 | `fork/upstream-udf-purity` |  |
| 22 | `fork/batch-resource-governance` |  |
| 23 | `fork/batch-hash-join-empty-build-side` | `fork/batch-resource-governance` |
| 24 | `fork/conditional-expand` |  |
| 25 | `fork/resource-journal-and-nofile-limit` |  |
| 26 | `fork/barrier-stall-warning` |  |
| 27 | `fork/block-cache-exact-buffers` |  |
| 28 | `fork/memory-manager-exhausted-warning` |  |
| 29 | `fork/cdc-split-outside-ddl-lock` |  |
| 30 | `fork/cdc-backfill-collation-safe-order` |  |
| 31 | `fork/cdc-split-bounds-from-statistics` | `fork/cdc-backfill-collation-safe-order` |
| 32 | `fork/cdc-initial-load-conflict-check` |  |
| 33 | `fork/ci-multiarch-image` |  |
| 34 | `fork/ci-validation` |  |
| 35 | `fork/docs` |  |

The content of each branch is described in the [list of evolutions](README.md) and in the notes
of [`corrections/`](corrections/) and [`evolutions/`](evolutions/).

`fork/fix-last-seen-value-null` and `fork/fix-noop-update-equal-values` both add the comparison of
two values for identity (`datum_identical`, `src/common/src/row/mod.rs`) with the same lines: each
branch builds alone and the two merge without conflict.

## Planner layer

Merge order of `scripts/fork/rebuild-planner-integration.sh`. Every branch holds the code of its
rule, its session variables with their defaults, its tests and its notes.

- `planner/common` comes first: every other branch is based on it. It holds what the rules share,
  and one comment line `// planner/<branch>` per rule in each list that the rules extend (session
  variables, modules of the rules, stages of the optimizer, fields of the catalog): a rule adds
  its lines below its own line, so that independent rules merge without conflict.
- A rule is based on other rules only when it uses their code ("Based on" below; `planner/common`
  is implied). To work on a rule alone, check out its branch: it builds and passes the planner
  tests with the rules it is based on, without the others.
- `planner/combined-rules` comes last: it is based on every other branch and holds what needs
  several independent rules at once, and the generated files (expected outputs of the planner
  tests, lists of the session variables) as generated with every rule.

| Order | Branch | Rule | Session variables (default) | Based on |
|---|---|---|---|---|
| 1 | `planner/common` | Report of the fragments and state tables saved when a materialized view is created, the design notes of the plan reductions, and the place of every rule in the lists that the rules extend (session variables, modules of the rules, stages of the optimizer): one comment line `// planner/<branch>` per rule, below which the rule adds its lines. |  |  |
| 2 | `planner/prune-unread-first-last-value` | The columns are pruned before the stage that packs the `first_value` / `last_value` calls of an aggregation into one call over a row, in streaming and batch plans: the calls that nothing reads are no longer scanned, shuffled and kept in the aggregation state. |  |  |
| 3 | `planner/keep-group-key-single-row-input` | `AggGroupBySimplifyRule` no longer reduces a group key to the empty key when the input has at most one row, which turned `GROUP BY`, `DISTINCT` and `EXCEPT` into a simple aggregation that returns a row of NULLs on an empty input. |  |  |
| 4 | `planner/batch-empty-relation-pruning` | A filter or scan that requires `x IS NULL` together with a null-rejecting condition on `x` becomes an empty relation, and an empty relation is propagated through the operators above it. |  |  |
| 5 | `planner/column-facts-and-empty-relations` | Facts known on the columns of a plan (constant, never NULL, always NULL, bounds) simplify it: predicates that are never true become an empty relation, which is propagated; constants are propagated; redundant conjuncts and filters that are always true are removed; an inner join with one row of constants becomes a filter and a projection. | `streaming_prune_empty_relation` (true) | `planner/batch-empty-relation-pruning` |
| 6 | `planner/unique-key-simplifications` | Stronger derivation of the unique keys of a plan; an unused outer join on a unique key, and an aggregation, `DISTINCT` or top-n on a key, are removed. | `streaming_simplify_on_unique_key` (true) | `planner/column-facts-and-empty-relations` |
| 7 | `planner/repeated-lookup-merge` | Several joins of the same table on the same unique key (a self-join on a key, repeated lookups) are read once. | `streaming_merge_repeated_lookups` (false) | `planner/unique-key-simplifications` |
| 8 | `planner/union-join-factoring` | A join that every branch of a `UNION ALL` makes with the same relation is made once above the union. | `streaming_factor_union_join` (false), `batch_factor_union_join` (false) | `planner/repeated-lookup-merge` |
| 9 | `planner/union-scans-merge-and-share` | The branches of a `UNION ALL` that read the same table become one scan expanded per branch; the scans of the other branches can be shared. | `batch_merge_union_scans` (false), `streaming_merge_union_scans` (true), `streaming_share_union_scans` (false) | `planner/repeated-lookup-merge` |
| 10 | `planner/shared-subplans-and-stacked-aggregations` | Within one query, the sub-plans that became identical, or that differ by their columns or by commuting filters, are computed once under a share; two stacked aggregations are merged, and the aggregations of one input with different filters become one aggregation with `FILTER`. | `streaming_share_identical_subplans` (false), `streaming_merge_stacked_aggregations` (false) |  |
| 11 | `planner/lookups-under-dedup` | Under a top-1 per key over a `UNION ALL`, the default branch that can never win becomes a left join with default literals, and the lookups whose duplicates the consumer does not see are merged. | `streaming_merge_lookups_under_dedup` (true) | `planner/repeated-lookup-merge` |
| 12 | `planner/status-ladder-case` | The branches of a top-1 by priority that read the same relation (a status ladder written as a `UNION ALL` of filters) are replaced by one read with a `CASE`. | `streaming_status_ladder_case` (true), `batch_status_ladder_case` (true) | `planner/union-scans-merge-and-share`, `planner/shared-subplans-and-stacked-aggregations` |
| 13 | `planner/batch-lag-duplicate-detection` | A batch query that finds duplicates with `lag` over a window ordered by the column counts the rows per value instead. | `batch_rewrite_lag_duplicates` (true) | `planner/repeated-lookup-merge` |
| 14 | `planner/batch-column-facts-and-unique-keys` | The batch counterparts of the simplifications on column facts, on unique keys and of the merge of repeated lookups, which share one pass over the batch plan. | `batch_simplify_column_facts` (true), `batch_simplify_on_unique_key` (true), `batch_merge_repeated_lookups` (false) | `planner/repeated-lookup-merge` |
| 15 | `planner/correctness-fixes` | Fixes of wrong results in rules of the planner, upstream ones included (each has its note in `docs/fork/corrections/`), with their tests. | `streaming_exact_not_in_without_equality` (false) | `planner/column-facts-and-empty-relations` |
| 16 | `planner/subquery-unnesting` | A correlated aggregating subquery becomes a left join with the aggregation grouped by the correlated columns, without the scan of the domain of the outer values, the aggregation over it and the null-safe join back. | `streaming_simplify_subquery_unnesting` (false), `batch_simplify_subquery_unnesting` (false) | `planner/correctness-fixes` |
| 17 | `planner/null-join-keys` | A join whose key is a column known to be `NULL` on one side matches no row: an inner join becomes an empty relation, an outer join pads every row. | `streaming_simplify_null_join_keys` (true), `batch_simplify_null_join_keys` (true) | `planner/batch-column-facts-and-unique-keys` |
| 18 | `planner/batch-second-pass-and-window-topn` | The reductions on keys run again after the stages that create aggregations, and `row_number() <= n` per partition becomes a top-n per group for a small `n`. | `batch_reduce_keys_after_conversions` (false), `batch_over_window_to_topn` (false) | `planner/batch-column-facts-and-unique-keys` |
| 19 | `planner/batch-cost-based-join-ordering-and-cardinality-feedback` | The inner joins of a batch query are ordered from the row counts and sizes of the tables; semi and anti joins take part in the ordering; the rows that the operators output at execution are counted, compared with the estimates, and the ratios learned from them (selectivity, groups, join fan-out) correct the next estimates. | `batch_cost_based_join_ordering` (false), `batch_semi_join_ordering` (false), `batch_cardinality_feedback` (false), `batch_cardinality_feedback_learning` (false) | `planner/correctness-fixes`, `planner/batch-second-pass-and-window-topn` |
| 20 | `planner/batch-distributed-union` | The inputs of a batch `UNION ALL` run in parallel tasks instead of one. | `batch_distributed_union` (false) |  |
| 21 | `planner/narrow-value-aggregates` | `first_value` / `last_value` over a wide value (a jsonb document, a row) keep only the functions of the value that are read above, also through a top-n, a deduplication, a window or a filter. | `streaming_narrow_value_aggregates` (false), `batch_narrow_value_aggregates` (false), `batch_narrow_values_through_filters` (false), `streaming_narrow_values_through_filters` (false) | `planner/batch-cost-based-join-ordering-and-cardinality-feedback` |
| 22 | `planner/batch-spool-identical-subplans` | Identical sub-plans of a batch stage are computed once per task and read again through a spool (plan rule and executor). | `batch_share_identical_subplans` (false) |  |
| 23 | `planner/batch-limit-pushdown` | A copy of a `LIMIT` or top-n is pushed into the branches of a `UNION ALL` and into the preserved side of a left or right join. | `batch_push_down_limit` (false) |  |
| 24 | `planner/null-safe-equality-to-equality` | `a IS NOT DISTINCT FROM b` becomes `a = b` when an operand is never `NULL`. | `streaming_null_safe_eq_to_eq` (true), `batch_null_safe_eq_to_eq` (true) | `planner/column-facts-and-empty-relations` |
| 25 | `planner/batch-limit-over-distinct` | A distinct under a `LIMIT` (`SELECT DISTINCT`, `UNION`) is read by a non-blocking operator that stops after `limit + offset` rows (plan rule and executor). | `batch_limit_distinct` (false) |  |
| 26 | `planner/exists-subquery-simplification` | The subquery of a correlated `EXISTS` / `IN` loses what cannot change its result: limit, `DISTINCT`, `GROUP BY` without aggregates. | `streaming_simplify_exists_subquery` (true), `batch_simplify_exists_subquery` (true) |  |
| 27 | `planner/outer-join-reduction` | An outer join whose padded rows are rejected above becomes an inner join (null-rejection test), and `LEFT JOIN ... WHERE r.c IS NULL` becomes an anti join. | `streaming_reduce_outer_joins` (true), `batch_reduce_outer_joins` (true) | `planner/correctness-fixes` |
| 28 | `planner/inline-values-join` | A join with a small constant `VALUES` relation becomes a filter (`IN` list) and a `CASE`. | `streaming_inline_values_join` (true), `batch_inline_values_join` (true) | `planner/column-facts-and-empty-relations` |
| 29 | `planner/aggregation-below-join` | An aggregation is pushed below a join onto the unique side, partially in batch plans, and into the branches of a batch `UNION ALL`. | `streaming_push_agg_below_join` (false), `batch_push_agg_below_join` (false), `batch_partial_agg_below_join` (false), `batch_partial_agg_into_union` (false) | `planner/batch-cost-based-join-ordering-and-cardinality-feedback` |
| 30 | `planner/restrictions-from-or-conditions` | From an `OR` in a join condition, the restriction that each side must satisfy is derived and pushed to that side. | `streaming_derive_or_restrictions` (true), `batch_derive_or_restrictions` (true) | `planner/inline-values-join` |
| 31 | `planner/or-join-to-union` | A join on an `OR` of equi-conditions becomes equi-joins combined with `UNION ALL` or anti joins. | `streaming_or_join_to_union` (true), `batch_or_join_to_union` (false) |  |
| 32 | `planner/set-operation-to-count` | `INTERSECT` / `EXCEPT` are computed by one counting aggregation over a `UNION ALL` of the inputs. | `streaming_set_operation_to_count` (true), `batch_set_operation_to_count` (false) |  |
| 33 | `planner/set-operation-filter-merge` | `UNION` / `INTERSECT` / `EXCEPT` of filters over the same input become one filter. | `streaming_merge_set_operation_filters` (true), `batch_merge_set_operation_filters` (true) | `planner/union-scans-merge-and-share`, `planner/set-operation-to-count` |
| 34 | `planner/reduce-group-keys` | Group key columns that the other ones determine are removed; `min` / `max` / `first_value` / `last_value` of a value of the group are replaced by the value. | `streaming_reduce_group_keys` (false), `batch_reduce_group_keys` (false) | `planner/column-facts-and-empty-relations` |
| 35 | `planner/prune-null-union-branches` | The branches of a `UNION ALL` that only feed `NULL` to the aggregation above are removed. | `streaming_prune_null_union_branches` (true), `batch_prune_null_union_branches` (true) | `planner/null-join-keys` |
| 36 | `planner/batch-inner-join-to-semi-join` | A batch inner join whose unique side is not read becomes a semi join; a `DISTINCT` under a semi or anti join is removed by estimates. | `batch_inner_join_to_semi_join` (false) | `planner/batch-cost-based-join-ordering-and-cardinality-feedback` |
| 37 | `planner/batch-join-keys-not-null` | `IS NOT NULL` is added on the equi-join keys of the sides whose unmatched rows are not output. | `batch_join_keys_not_null` (true) | `planner/batch-cost-based-join-ordering-and-cardinality-feedback` |
| 38 | `planner/batch-date-range-predicates` | `date_trunc`, `::date` and `extract(year ...)` compared with constants become ranges of the column. | `batch_date_range_predicates` (true) |  |
| 39 | `planner/streaming-distributed-union` | The inputs of a streaming `UNION ALL` are shuffled directly by the key that the operator above needs, when that key is part of the stream key of the union. | `streaming_distributed_union` (true) |  |
| 40 | `planner/preserve-materialized-view-key` | A reduction that would change the primary key or the distribution key of a materialized view keeps them when the key without them is still valid. | `streaming_preserve_mv_key` (true) | `planner/unique-key-simplifications` |
| 41 | `planner/join-below-group-ops` | An inner or semi join on the group columns of a top-n per group, a deduplication, a window or an aggregation is computed below the operator. | `batch_push_join_below_group_ops` (false), `batch_semi_join_below_group_ops` (false) | `planner/batch-cost-based-join-ordering-and-cardinality-feedback` |
| 42 | `planner/lateral-table-functions-and-key-self-joins` | Subqueries over set-returning functions of the outer row are unnested without a domain, and a relation joined back on a unique key with an aggregation of rows derived from itself is folded into one read. | `batch_unnest_lateral_functions` (false), `streaming_unnest_lateral_functions` (false), `batch_fold_key_self_join` (false), `streaming_fold_key_self_join` (false) | `planner/subquery-unnesting`, `planner/join-below-group-ops` |
| 43 | `planner/null-contradictions-and-in-lists` | `e IS NULL` together with a conjunct that is strict in `e` matches nothing, for any deterministic `e`; the `IN` lists and equalities on the same expression are intersected, repeated arguments of `COALESCE` are removed. | `streaming_fold_null_contradictions` (true), `batch_fold_null_contradictions` (true), `streaming_simplify_in_lists_and_coalesce` (false), `batch_simplify_in_lists_and_coalesce` (false) | `planner/null-join-keys` |
| 44 | `planner/push-filters-below-group-topn` | A filter on the group columns of a top-n per group or of a deduplication is pushed below it. | `batch_push_filters_below_group_topn` (true), `streaming_push_filters_below_group_topn` (true) | `planner/column-facts-and-empty-relations` |
| 45 | `planner/subquery-agg-left-join` | A correlated subquery that aggregates the rows whose expression equals an expression of the outer row becomes a left join with the aggregation grouped by the inner expression. | `streaming_subquery_agg_left_join` (true), `batch_subquery_agg_left_join` (false) | `planner/subquery-unnesting`, `planner/push-filters-below-group-topn` |
| 46 | `planner/transitive-predicates` | A predicate on a column is copied to the other side of a join through its equalities, transitively; the equalities that the others imply are known to the batch cost-based join ordering. | `streaming_transitive_predicates` (true), `batch_transitive_predicates` (true) | `planner/batch-cost-based-join-ordering-and-cardinality-feedback`, `planner/push-filters-below-group-topn` |
| 47 | `planner/group-key-star-joins` | Consecutive left joins on the same key of a wide preserved side: the right sides are joined together on the key, and the preserved side is joined once. | `batch_group_key_star_joins` (false), `streaming_group_key_star_joins` (false) | `planner/lateral-table-functions-and-key-self-joins` |
| 48 | `planner/locality-backfill-rules` | The locality providers of a backfill are placed through joins and through expressions that keep the order of their input, and are skipped where the input already delivers its rows grouped. | `locality_backfill_through_joins` (true), `locality_backfill_through_expressions` (order_preserving), `locality_backfill_through_monotone_expressions` (true), `locality_backfill_skip_provider_below_materialized_agg` (false) | `planner/column-facts-and-empty-relations` |
| 49 | `planner/extended-unique-keys` | Unique keys are derived through injective functions and expressions, and the keys proven when a materialized view is created are recorded in its catalog and used by the queries that read it. | `streaming_extended_unique_keys` (false), `batch_extended_unique_keys` (false) | `planner/unique-key-simplifications` |
| 50 | `planner/broadcast-small-join-side-and-cross-joins` | Streaming accepts cross joins; a join with a provably small side copies that side to every actor (streaming) or task (batch) instead of gathering the other side. | `streaming_allow_cross_join` (true), `streaming_broadcast_small_join_side` (false), `streaming_broadcast_small_join_side_max_proven_rows` (10), `streaming_broadcast_small_join_side_max_estimated_rows` (0), `batch_broadcast_cross_join` (false), `batch_broadcast_cross_join_max_proven_rows` (10), `batch_broadcast_cross_join_max_bytes` (8388608) | `planner/join-below-group-ops`, `planner/extended-unique-keys` |
| 51 | `planner/expand-branch-keys` | When the branches of a `UNION ALL` read their input once through an `Expand`, the flag column tells the branches apart: the unique keys of the result are derived from the keys of the branches. | `streaming_expand_branch_keys` (true), `batch_expand_branch_keys` (true) | `planner/extended-unique-keys` |
| 52 | `planner/full-outer-join-keys` | A full outer join whose sides are unique on the columns that its condition compares gets unique keys and functional dependencies. | `streaming_full_outer_join_keys` (true), `batch_full_outer_join_keys` (true) | `planner/locality-backfill-rules`, `planner/expand-branch-keys` |
| 53 | `planner/materialized-view-functional-dependencies` | The functional dependencies proven when a materialized view is created are recorded in its catalog and used by the queries that read it. | `streaming_mv_functional_dependencies` (false), `batch_mv_functional_dependencies` (false) | `planner/expand-branch-keys` |
| 54 | `planner/stream-key-reduction` | A new materialized view is keyed by visible columns that determine its stream key, instead of the keys of everything the plan reads. | `streaming_reduce_stream_key` (true), `streaming_reduce_stream_key_with_exchange` (false) | `planner/preserve-materialized-view-key`, `planner/materialized-view-functional-dependencies` |
| 55 | `planner/materialized-view-distribution-guard` | A materialized view over a join is not left distributed by a join key with few values. | `streaming_mv_distribution_guard` (false) | `planner/stream-key-reduction` |
| 56 | `planner/join-stream-key-constant-side` | A join side that is read by a constant key (one row, or a constant prefix of its key) contributes nothing, or only the rest of its key, to the stream key of the join. | `streaming_reduce_join_stream_key` (true) | `planner/materialized-view-distribution-guard` |
| 57 | `planner/streaming-distributed-union-widen-key` | When the columns that the operator above a streaming `UNION ALL` needs are not part of the stream key of the union, the key of the union is widened with them, so that its inputs are still shuffled once, directly by these columns. | `streaming_distributed_union_widen_key` (true) | `planner/streaming-distributed-union`, `planner/extended-unique-keys` |
| 58 | `planner/narrow-join-inputs` | A jsonb column of a join input that is only read through fields above the join is replaced by those fields below it. | `streaming_narrow_join_inputs` (true) |  |
| 59 | `planner/covered-outer-joins` | A left join with a materialized view that holds a row for every row of the preserved side is an inner join; the inclusions proven when the view is created are recorded in its catalog. | `streaming_reduce_covered_outer_joins` (false), `batch_reduce_covered_outer_joins` (false) | `planner/push-filters-below-group-topn`, `planner/stream-key-reduction` |
| 60 | `planner/restrict-optional-join-side` | The optional side of a left join that is only read for some rows of the preserved side is restricted to the keys of those rows by a semi join. | `streaming_restrict_optional_side` (false), `streaming_restrict_optional_side_max_selectivity_percent` (10), `streaming_restrict_optional_side_assumed_selectivity_percent` (none), `selectivity_probe_max_rows` (5000000), `selectivity_probe_timeout_ms` (2000) | `planner/lateral-table-functions-and-key-self-joins`, `planner/covered-outer-joins` |
| 61 | `planner/share-table-scans` | The scans of one table in a streaming job become one scan of the union of their columns under a share. | `streaming_share_table_scans` (false), `streaming_share_table_scans_min_mb` (100) |  |
| 62 | `planner/sink-fragment-reduction` | In a sink, an `EXISTS` gate becomes a dynamic filter, and the shuffle by a function of the key is avoided. | `streaming_exists_gate_dynamic_filter` (false), `streaming_sink_derived_key_shard` (false) | `planner/broadcast-small-join-side-and-cross-joins` |
| 63 | `planner/union-scans-without-copies` | When the branches of a `UNION ALL` read the same table: disjoint branches give each row at most one row without an `Expand`; otherwise a copy of a row is made only for the branches whose filter is true (conditional copies of the `Expand`, executors in `fork/conditional-expand`); a projection over an `Expand` is keyed by a column that tells the branches apart instead of the flag, and the rows of a set-returning function that yields distinct values by the value instead of its position. | `streaming_merge_disjoint_union_scans` (true), `batch_merge_disjoint_union_scans` (true), `streaming_merge_union_scans_conditional_copies` (true), `batch_merge_union_scans_conditional_copies` (true), `streaming_expand_branch_column_key` (true), `streaming_project_set_element_key` (true) | `planner/union-scans-merge-and-share`, `planner/join-stream-key-constant-side` |
| 64 | `planner/combined-rules` | The code and the tests that need several independent rules at once, and the generated files (expected outputs of the planner tests, list of the session variables) as generated with every rule. |  | every branch above |

### What each rule is based on

An arrow goes from a branch to a branch based on it. The branches that are only based on
`planner/common` are listed below the diagram.

```mermaid
graph LR
  n_batch_empty_relation_pruning["batch-empty-relation-pruning"]
  n_column_facts_and_empty_relations["column-facts-and-empty-relations"]
  n_unique_key_simplifications["unique-key-simplifications"]
  n_repeated_lookup_merge["repeated-lookup-merge"]
  n_union_join_factoring["union-join-factoring"]
  n_union_scans_merge_and_share["union-scans-merge-and-share"]
  n_shared_subplans_and_stacked_aggregations["shared-subplans-and-stacked-aggregations"]
  n_lookups_under_dedup["lookups-under-dedup"]
  n_status_ladder_case["status-ladder-case"]
  n_batch_lag_duplicate_detection["batch-lag-duplicate-detection"]
  n_batch_column_facts_and_unique_keys["batch-column-facts-and-unique-keys"]
  n_correctness_fixes["correctness-fixes"]
  n_subquery_unnesting["subquery-unnesting"]
  n_null_join_keys["null-join-keys"]
  n_batch_second_pass_and_window_topn["batch-second-pass-and-window-topn"]
  n_batch_cost_based_join_ordering_and_cardinality_feedback["batch-cost-based-join-ordering-and-cardinality-feedback"]
  n_narrow_value_aggregates["narrow-value-aggregates"]
  n_null_safe_equality_to_equality["null-safe-equality-to-equality"]
  n_outer_join_reduction["outer-join-reduction"]
  n_inline_values_join["inline-values-join"]
  n_aggregation_below_join["aggregation-below-join"]
  n_restrictions_from_or_conditions["restrictions-from-or-conditions"]
  n_set_operation_to_count["set-operation-to-count"]
  n_set_operation_filter_merge["set-operation-filter-merge"]
  n_reduce_group_keys["reduce-group-keys"]
  n_prune_null_union_branches["prune-null-union-branches"]
  n_batch_inner_join_to_semi_join["batch-inner-join-to-semi-join"]
  n_batch_join_keys_not_null["batch-join-keys-not-null"]
  n_streaming_distributed_union["streaming-distributed-union"]
  n_preserve_materialized_view_key["preserve-materialized-view-key"]
  n_join_below_group_ops["join-below-group-ops"]
  n_lateral_table_functions_and_key_self_joins["lateral-table-functions-and-key-self-joins"]
  n_null_contradictions_and_in_lists["null-contradictions-and-in-lists"]
  n_push_filters_below_group_topn["push-filters-below-group-topn"]
  n_subquery_agg_left_join["subquery-agg-left-join"]
  n_transitive_predicates["transitive-predicates"]
  n_group_key_star_joins["group-key-star-joins"]
  n_locality_backfill_rules["locality-backfill-rules"]
  n_extended_unique_keys["extended-unique-keys"]
  n_broadcast_small_join_side_and_cross_joins["broadcast-small-join-side-and-cross-joins"]
  n_expand_branch_keys["expand-branch-keys"]
  n_full_outer_join_keys["full-outer-join-keys"]
  n_materialized_view_functional_dependencies["materialized-view-functional-dependencies"]
  n_stream_key_reduction["stream-key-reduction"]
  n_materialized_view_distribution_guard["materialized-view-distribution-guard"]
  n_join_stream_key_constant_side["join-stream-key-constant-side"]
  n_streaming_distributed_union_widen_key["streaming-distributed-union-widen-key"]
  n_covered_outer_joins["covered-outer-joins"]
  n_restrict_optional_join_side["restrict-optional-join-side"]
  n_sink_fragment_reduction["sink-fragment-reduction"]
  n_union_scans_without_copies["union-scans-without-copies"]
  n_batch_empty_relation_pruning --> n_column_facts_and_empty_relations
  n_column_facts_and_empty_relations --> n_unique_key_simplifications
  n_unique_key_simplifications --> n_repeated_lookup_merge
  n_repeated_lookup_merge --> n_union_join_factoring
  n_repeated_lookup_merge --> n_union_scans_merge_and_share
  n_repeated_lookup_merge --> n_lookups_under_dedup
  n_union_scans_merge_and_share --> n_status_ladder_case
  n_shared_subplans_and_stacked_aggregations --> n_status_ladder_case
  n_repeated_lookup_merge --> n_batch_lag_duplicate_detection
  n_repeated_lookup_merge --> n_batch_column_facts_and_unique_keys
  n_column_facts_and_empty_relations --> n_correctness_fixes
  n_correctness_fixes --> n_subquery_unnesting
  n_batch_column_facts_and_unique_keys --> n_null_join_keys
  n_batch_column_facts_and_unique_keys --> n_batch_second_pass_and_window_topn
  n_correctness_fixes --> n_batch_cost_based_join_ordering_and_cardinality_feedback
  n_batch_second_pass_and_window_topn --> n_batch_cost_based_join_ordering_and_cardinality_feedback
  n_batch_cost_based_join_ordering_and_cardinality_feedback --> n_narrow_value_aggregates
  n_column_facts_and_empty_relations --> n_null_safe_equality_to_equality
  n_correctness_fixes --> n_outer_join_reduction
  n_column_facts_and_empty_relations --> n_inline_values_join
  n_batch_cost_based_join_ordering_and_cardinality_feedback --> n_aggregation_below_join
  n_inline_values_join --> n_restrictions_from_or_conditions
  n_union_scans_merge_and_share --> n_set_operation_filter_merge
  n_set_operation_to_count --> n_set_operation_filter_merge
  n_column_facts_and_empty_relations --> n_reduce_group_keys
  n_null_join_keys --> n_prune_null_union_branches
  n_batch_cost_based_join_ordering_and_cardinality_feedback --> n_batch_inner_join_to_semi_join
  n_batch_cost_based_join_ordering_and_cardinality_feedback --> n_batch_join_keys_not_null
  n_unique_key_simplifications --> n_preserve_materialized_view_key
  n_batch_cost_based_join_ordering_and_cardinality_feedback --> n_join_below_group_ops
  n_subquery_unnesting --> n_lateral_table_functions_and_key_self_joins
  n_join_below_group_ops --> n_lateral_table_functions_and_key_self_joins
  n_null_join_keys --> n_null_contradictions_and_in_lists
  n_column_facts_and_empty_relations --> n_push_filters_below_group_topn
  n_subquery_unnesting --> n_subquery_agg_left_join
  n_push_filters_below_group_topn --> n_subquery_agg_left_join
  n_batch_cost_based_join_ordering_and_cardinality_feedback --> n_transitive_predicates
  n_push_filters_below_group_topn --> n_transitive_predicates
  n_lateral_table_functions_and_key_self_joins --> n_group_key_star_joins
  n_column_facts_and_empty_relations --> n_locality_backfill_rules
  n_unique_key_simplifications --> n_extended_unique_keys
  n_join_below_group_ops --> n_broadcast_small_join_side_and_cross_joins
  n_extended_unique_keys --> n_broadcast_small_join_side_and_cross_joins
  n_extended_unique_keys --> n_expand_branch_keys
  n_locality_backfill_rules --> n_full_outer_join_keys
  n_expand_branch_keys --> n_full_outer_join_keys
  n_expand_branch_keys --> n_materialized_view_functional_dependencies
  n_preserve_materialized_view_key --> n_stream_key_reduction
  n_materialized_view_functional_dependencies --> n_stream_key_reduction
  n_stream_key_reduction --> n_materialized_view_distribution_guard
  n_materialized_view_distribution_guard --> n_join_stream_key_constant_side
  n_streaming_distributed_union --> n_streaming_distributed_union_widen_key
  n_extended_unique_keys --> n_streaming_distributed_union_widen_key
  n_push_filters_below_group_topn --> n_covered_outer_joins
  n_stream_key_reduction --> n_covered_outer_joins
  n_lateral_table_functions_and_key_self_joins --> n_restrict_optional_join_side
  n_covered_outer_joins --> n_restrict_optional_join_side
  n_broadcast_small_join_side_and_cross_joins --> n_sink_fragment_reduction
  n_union_scans_merge_and_share --> n_union_scans_without_copies
  n_join_stream_key_constant_side --> n_union_scans_without_copies
```

Based on `planner/common` only: `planner/prune-unread-first-last-value`, `planner/keep-group-key-single-row-input`, `planner/batch-distributed-union`, `planner/batch-spool-identical-subplans`, `planner/batch-limit-pushdown`, `planner/batch-limit-over-distinct`, `planner/exists-subquery-simplification`, `planner/or-join-to-union`, `planner/batch-date-range-predicates`, `planner/narrow-join-inputs`, `planner/share-table-scans`.

## Changing a branch

- Engine: commit on the `fork/*` branch, merge it into `integration/v3.1.2-engine` with `--no-ff`
  (or rebuild it with the script), then merge `integration/v3.1.2-engine` into
  `integration/v3.1.2-planner`.
- Planner: commit on the `planner/*` branch of the rule and generate its expected outputs again
  (`./risedev do-apply-planner-test`); merge the branch into `planner/combined-rules` and generate
  the outputs again there; then rebuild `integration/v3.1.2-planner` with the script, or merge both
  branches into it with `--no-ff`.
- New upstream version: rebase every `fork/*` branch on the new tag and rebuild the engine
  integration branch; rebase the `planner/*` branches on it in the order of the table (a branch
  based on others after them) and rebuild the planner integration branch.
- Checks: a push to `check/<anything>` checks every branch alone and both rebuilds, a push of the
  planner integration branch to `validate/<anything>` runs the end-to-end validation. A change of
  several branches can be checked before any of them is published: see the header of
  `.github/workflows/fork-branches-check.yml` (`check/candidates/<anything>`).
