# Correlated aggregating subquery on expressions of the outer row

| | |
|---|---|
| Kind | optimizer rule (streaming and batch) |
| Branch | `planner/subquery-agg-left-join` |
| Status | candidate |
| Variables | `streaming_subquery_agg_left_join` (true), `batch_subquery_agg_left_join` (false) |
| Design note | [`streaming-plan-reduction.md`](../../dev/src/design/streaming-plan-reduction.md), section "Correlated aggregating subquery on expressions of the outer row" |

## Summary

A correlated subquery that aggregates the rows of a relation whose expression equals an
expression of the outer row becomes a left join of the outer side with the aggregation grouped by
the inner expression; the outer expression is computed by a projection of the outer side. The
[aggregating subquery unnesting](aggregating-subquery-unnesting.md) of rc4 only accepted
`inner column = outer column`.

```sql
SELECT o.id, e.ord,
       CASE WHEN e.v ->> 'kind' = 'deferred'
            THEN (SELECT min(t.seen_at) FROM t WHERE t.ref = (e.v ->> 'key')) END
FROM o CROSS JOIN jsonb_array_elements(o.arr) WITH ORDINALITY AS e(v, ord);
-- before: the domain of the distinct whole elements e.v, built from the outer side computed
--         again, joined with IS NOT DISTINCT FROM on the jsonb value, aggregated, joined back
-- after:  o LEFT JOIN (SELECT ref, min(seen_at) FROM t GROUP BY ref) ON ref = e.v ->> 'key'
```

## Motivation

On a real workload, the job of this shape that motivated the rule had one more join and three more
aggregations than the same query written with the left join by hand (each shared sub-plan counted
once). With rc20, about 3 % of the streaming jobs of that workload change.

## Correctness and cost

Exact (design note, section "Correlated aggregating subquery on expressions of the outer row"): with `=`, a `NULL` never matches, in the subquery as in the
join; each outer row matches at most one group; an unmatched row gets `NULL`, or 0 for `count`.
Since the aggregation runs over every inner row instead of the correlated ones, nothing moved may
raise an error: only columns, literals, comparisons, `CASE`, `COALESCE`, casts that cannot fail and
the jsonb accessors `->` / `->>`, and the aggregates `min`, `max`, `count`, `first_value`,
`last_value`, `array_agg`, `string_agg`, `sum` and `avg` of integers and floats.

In a streaming job the rewrite only removes state and operators: a streaming join keeps its whole
build side, so the general way already stores every inner row, and the groups of the rewrite are
never more than the inner rows. On by default for streaming. In batch the general way aggregates
only the groups that the outer rows reference: off by default.

## Tests

- Planner: `subquery_agg_left_join.yaml`.
- Differential: `e2e_test/streaming/subquery_agg_left_join.slt`, four actors per fragment, against
  the batch query planned with and without `batch_subquery_agg_left_join` (`NULL` fields and keys,
  outer rows without match, duplicated correlation values, an emptied inner table, rows moving
  between groups, elements of a jsonb array).
