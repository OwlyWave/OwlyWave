# Union inputs shuffled once by a key outside the stream key

| | |
|---|---|
| Kind | optimizer rule (streaming, distribution) |
| Branch | `planner/streaming-distributed-union-widen-key` |
| Status | prototype |
| Variables | `streaming_distributed_union_widen_key` (true) |
| Design note | [`streaming-stream-key-reduction.md`](../../dev/src/design/streaming-stream-key-reduction.md), section 13 |

## Summary

`streaming_distributed_union` shuffles the inputs of a `UNION ALL` directly by the columns that
the operator above needs, but only when these columns are part of the stream key of the union.
Otherwise each input was shuffled by the whole stream key of the union (often wide, with the
`NULL` and constant columns that pad the keys of the branches), and the union shuffled again by
the columns that the aggregation, top-n or join above needs.

With the variable, the inputs are shuffled by these columns in every case, and the columns that
the stream key of the union lacks are added to it.

```text
select g, sum(v) from (select g, v from a union all select g, v from b) u group by g

before: HashAgg(g) <- Exchange(g) <- Union <- [Exchange(key of the union) <- .., Exchange(key of the union) <- ..]
after:  HashAgg(g) <- Union(key + g) <- [Exchange(g) <- .., Exchange(g) <- ..]
```

## Correctness and cost

A stream key with more columns is still a stream key, and the changes of one value of the wider
key all go to one actor, in the order of their input (design note, section 13). The operator above
already holds these columns in its own key and in the key of its state, so nothing else changes:
one exchange and one fragment fewer per union, nothing added. On by default.

The primary key of a view above such a union holds the same columns; their order may differ.

## Tests

- Planner: `stream_distributed_union_widen_key.yaml`.
- Differential: `e2e_test/streaming/reduce_stream_key.slt` and `reduce_stream_key_default.slt`
  (cases `widen_*`), four actors per fragment.
