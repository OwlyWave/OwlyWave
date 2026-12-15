# Fewer fragments in sinks: `EXISTS` gates as dynamic filters, no shuffle by a function of the key

| | |
|---|---|
| Kind | optimizer rule (streaming); performance defect of the fork plans, not a wrong result |
| Branch | `planner/sink-fragment-reduction` |
| Status | prototype for rc21 |
| Variables | `streaming_exists_gate_dynamic_filter` (false), `streaming_sink_derived_key_shard` (false) |

## Summary

A typical append-only export sink, written with synthetic names:

```sql
create sink s as
with pending as (select * from facts f where not exists (select 1 from done d where d.id = f.id))
select id, v, w from pending where exists (select 1 from flag)
with (connector = '...', type = 'append-only', force_append_only = 'true');
```

With `streaming_allow_cross_join` and `streaming_broadcast_small_join_side`, the uncorrelated
`EXISTS` is a join with a one-row gate (`count(*) > 0`) copied once per virtual node
(`generate_series(0, 255)`), joined on a salt `rw_vnode(256, <stream key>)::bigint` of the outer
side, and the sink shuffles the result again by its stream key: 7 fragments (sink, semi join, anti
join, two scans, the singleton aggregation, the scan of the gate table).

- **`streaming_exists_gate_dynamic_filter`**: an uncorrelated `EXISTS` (`NOT EXISTS`) becomes a
  dynamic filter `1 <= count(*)` (`1 > count(*)`) on a constant column `1::bigint` of the outer side.
  The count is copied to every actor of the outer side (`Broadcast`), which keeps its distribution:
  no salt, no copies of the gate, no shuffle of the outer side. In the example the sink, the dynamic
  filter and the anti join share one fragment: 5 fragments.
- **`streaming_sink_derived_key_shard`**: a sink that shards by a key (its stream key, or the
  `primary_key` of the downstream system) keeps the distribution of its input when the actor of
  every row is decided by a hash of deterministic functions of that key: no shuffle before the sink.
  This is the case of the salt of `streaming_broadcast_small_join_side` (one fragment fewer for
  every sink over a cross join with a small side copied to every actor).

Neither applies to batch queries.

## `streaming_exists_gate_dynamic_filter`

`LogicalJoin::with_dynamic_filter_gate_for_stream`, tried first in `logical_rewrite_for_stream`.
It rewrites a left semi or anti join whose condition reads no column of the right side, after the
equalities that compare the same constant on both sides are removed (`remove_constant_equalities`,
as for the one-row gate of rc18):

| Join | Rewritten as |
|---|---|
| `l SEMI JOIN r ON c(l)` | `(SELECT *, 1::bigint AS one FROM l WHERE c(l)) SEMI JOIN (SELECT count(*) AS n FROM r) ON one <= n` |
| `l ANTI JOIN r ON true` | `(SELECT *, 1::bigint AS one FROM l) SEMI JOIN (SELECT count(*) AS n FROM r) ON one > n` |
| `l ANTI JOIN r ON c(l)` | unchanged (a row whose condition does not hold is kept even when `r` has rows) |

The result is a semi join of the left side with a one-column side of exactly one row (an
aggregation without group key) on one comparison: `to_stream` plans it as a `StreamDynamicFilter`
(`dynamic_filter_candidate`). The right side of an existing dynamic filter, a `count(*)` on the
table, is the same as the count below the previous gate; the projection `1` and the filter
`count > 0` of the gate, the copies (`ProjectSet`) and the salt disappear.

Plan of `select id, v from facts where exists (select 1 from flag)`:

```
StreamMaterialize { columns: [id, v], stream_key: [id], ... }
└─StreamProject { exprs: [facts.id, facts.v] }
  └─StreamDynamicFilter { predicate: (1:Int64 <= sum0(count)), output: [facts.id, facts.v, 1:Int64] }
    ├─StreamProject { exprs: [facts.id, facts.v, 1:Int64] }
    │ └─StreamTableScan { table: facts, ..., dist: UpstreamHashShard(facts.id) }
    └─StreamExchange { dist: Broadcast }
      └─StreamProject { exprs: [sum0(count)] }
        └─StreamSimpleAgg [append_only] { aggs: [sum0(count), count] }
          └─StreamExchange { dist: Single }
            └─StreamStatelessSimpleAgg { aggs: [count] }
              └─StreamTableScan { table: flag, ... }
```

**Exactness.** For every left row `x` and every value `n >= 0` of `count(*)` of the right side:
`EXISTS` holds iff `n >= 1` iff `1 <= n`, and `NOT EXISTS` holds iff `n = 0` iff `1 > n`. The left
condition of a semi join is a filter of the left side (a row matches iff it holds and `r` has rows);
`count(*)` is never `NULL`. The dynamic filter keeps every left row in its state (keyed by the
constant and the left stream key) and, when the count changes at a barrier, emits or retracts the
rows whose comparison changed: all of them when the count crosses 1 (the gate opens or closes),
none otherwise (a change from 2 to 3 rows selects the empty range `(2, 3]` of the constant 1). The
one-row gate did the same: its projection of the constant dropped the updates of the count, and
the join emitted or retracted every stored row when the gate row appeared or disappeared. The
count reaches both plans when its aggregation emits it, at the barrier of the epoch of the change;
the dynamic filter applies it at that barrier, the join when the gate row arrives: within an epoch
the order of the messages may differ, the content of the output at every barrier does not. `force_append_only` drops the retractions of either plan the same way.
Changes of the left rows go through the dynamic filter in their own actor, in order.

**Cost.** Removed: the salt projection and the shuffle of the outer side (or, without
`streaming_broadcast_small_join_side`, a join in one actor), the 256 copies of the gate in the
state of the join, the join state of the gate side; replaced: the left join state by the left state
of the dynamic filter (the same rows plus a constant `bigint`). The count is computed once, as
before; one fragment (the copies of the gate) and one exchange fewer per gate, and the operators
above the gate stay in the fragment of the outer side.

## `streaming_sink_derived_key_shard`

`StreamSink::create`, in the branch of the connectors that shard by a key (every connector but
upsert JDBC and Iceberg, which need an exact hash; not for sinks into a table, sinks with a
`sink_group` or with `auto.schema.change`).

The requirement `ShardByKey(K)` asks that the rows with the same values of `K` be in the same
actor (the sink executor compacts the changes of a downstream key in one actor, and the order of
the changes of a key must be kept). An input hashed by columns `D` where `D` is a deterministic
function, row by row, of `K` meets it: two rows with equal `K` have equal `D`, hence the same
hash, the same virtual node and the same actor; every change of a key value flows through that one
actor, in order, as it would after a shuffle by `K` (the shuffle only merges the outputs of the
actors, and for a given key they all come from one actor).

`routing_exprs` finds `D` as expressions over the columns of the input of the sink: the hash key
of the input when it is hashed by its own columns, or, when the input is `SomeShard` because an
operator above the last shuffle does not output its hash key, the hash key of that shuffle,
followed up through the operators that emit each row in the actor of the input row it comes from
(projections, filters, dynamic filters, hash joins by the side whose distribution they keep,
exchanges without shuffle). A hash key column that an operator drops is replaced by its
definition when it is a pure expression of columns that it outputs (`definition`): the salt
`rw_vnode(256, facts.id)::bigint` of a broadcast cross join is recomputed from `facts.id`.
`determined_by_key` then checks that every expression is pure and reads only columns of `K` (or
columns whose definition reads only columns of `K`). Only row-wise facts are used, never a
functional dependency across rows: a unique key determines the other columns in a snapshot, but
an update of a key that changes them would send its two halves to different actors.

When `D` is a set of columns of the input, the sink keeps its distribution. Otherwise a projection
recomputes `D` into hidden columns of the sink (`_rw_sink_shard`) and declares the distribution
`HashShard` of these columns (`StreamProject::with_distribution`): the values are those that the
shuffle below hashed, with the same types, so the declaration describes the actor of each row
exactly. The sink, and its log store, are distributed by these columns: the log store computes the
virtual node of each row from them (`infer_kv_log_store_table_catalog_inner`), the same virtual
node as the dispatcher of the shuffle, which is in the bitmap of the actor. A distribution that is
not a hash (`SomeShard`) is never given to the sink: its log store could not compute a virtual
node. The hidden columns are not written to the connector (the sink executor projects the visible
columns).

Plan of a broadcast cross join into an append-only sink:

```
StreamSink { type: append-only, columns: [id, v, rate, _rw_sink_shard(hidden)] }
└─StreamProject { exprs: [facts.id, facts.v, rates.rate, VnodeUser(256:Int32, facts.id)::Int64 as $expr2] }
  └─StreamHashJoin { type: Inner, predicate: $expr1 = _rw_projected_row_id, broadcast: right }
    ├─StreamExchange { dist: HashShard($expr1) }
    │ └─StreamProject { exprs: [facts.id, facts.v, 1:Int32, VnodeUser(256:Int32, facts.id)::Int64 as $expr1] }
    │   └─StreamTableScan { table: facts, columns: [id, v] }
    └─StreamExchange { dist: HashShard(_rw_projected_row_id) }
      └─ ... (the copies of the small side)
```

Without the variable, `StreamExchange { dist: HashShard(facts.id) }` sits between the join and the
sink. An upsert sink whose `primary_key` (`v`) does not determine the salt keeps the shuffle.

**Default.** Off for now. It only removes an exchange (and, when the hash key is not a column of
the input, adds a projection that recomputes it and a hidden `bigint` per hash key column in the
log store of the sink), without estimate: a candidate for the defaults once validated on the replay
and in the differential test.

## Tests

- Planner: `src/frontend/planner_test/tests/testdata/input/streaming_sink_fragment_reduction.yaml`
  (append-only, upsert and `force_append_only` sinks, `EXISTS`, `NOT EXISTS`, constant
  correlation, the cases left unchanged).
- Differential SLT: `e2e_test/streaming/sink_fragment_reduction.slt`, generated by
  `sink_fragment_reduction.gen.py`: 9 views and 6 sinks into tables in four configurations, 4
  actors per fragment, compared with the batch query and between configurations after the backfill
  and after each round of changes, among which the gate table going from one row to two, to none,
  back to one; and 4 sinks to `blackhole` with a log store per configuration.
