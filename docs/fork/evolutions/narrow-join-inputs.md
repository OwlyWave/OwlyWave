# Join inputs narrowed to the jsonb fields read above

| | |
|---|---|
| Kind | optimizer rule (streaming) |
| Branch | `planner/narrow-join-inputs` |
| Status | candidate |
| Variables | `streaming_narrow_join_inputs` (true) |
| Design note | [`streaming-plan-reduction.md`](../../dev/src/design/streaming-plan-reduction.md), section "Join inputs narrowed to the jsonb fields read above" |

## Summary

A jsonb column of a join input that the projection above the join reads only through fields
(`c -> 'a'`, `c ->> 'a'`, `c -> 'a' ->> 'b'`, `c -> 0`) is replaced, in a projection of that input,
by those fields. The join state and the exchange below the join hold the fields instead of the
whole document.

```sql
SELECT t.id, t.body ->> 'a', o.name FROM item t JOIN grp o ON t.grp_id = o.id;
-- before: the join state of item holds body
-- after:  the join state of item holds body ->> 'a'
```

## Motivation

A real job keeps a jsonb document of a few gigabytes in all in the state of a join of millions of
rows, and reads two fields of it.

## Correctness and cost

Exact: the accessors are deterministic, never raise an error and are strict (a padded row of
`NULL`s gives `NULL` fields). Kept as is: a column also read whole, by the join condition, or in the
stream key of its side; paths that overlap without one being a jsonb prefix of the other.

The fields are smaller than the document when they are members of objects; a small document read
through several array elements or missing fields, or a number read as text, can take a few bytes
more per row (design note, section "Join inputs narrowed to the jsonb fields read above"). On by default: on real jobs the fields are much smaller
than the documents, and the worst case is a few bytes per row.

## Tests

- Planner: `narrow_join_inputs.yaml`.
- Differential: `e2e_test/streaming/narrow_join_inputs.slt`, four actors per fragment.
