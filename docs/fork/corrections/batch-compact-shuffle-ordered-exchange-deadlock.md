# Ordered exchange hung with `batch_compact_shuffle_output`

- **Kind**: fork bug. The compact mode of the batch hash shuffle and the bounds shared by the
  outputs of a task are fork code (exchange buffer accounting,
  `proto/plan-reduction-batch-exchange-mem`, and the commit "keep one chunk in the channels of a
  task while its query is over its limit"). Found on a test cluster: a distributed batch query ran
  for an hour until its timeout, where it had taken 7 seconds the day before.
- **Affected versions**: fork builds of the plan-reduction line that contain the exchange buffer
  accounting (`integration/v3.1.2-plan-reduction`, rc17 and rc18), only with
  `batch_compact_shuffle_output = true`. Upstream `v3.1.2` has neither the compact mode nor these
  bounds.

## Symptom

A distributed query whose plan merges sorted streams after a hash shuffle (`BatchExchange` with an
order, executed as a `MergeSortExchange`, typically under a `BatchSortAgg` over an ordered scan)
can hang forever:

    SET batch_compact_shuffle_output = true;
    -- t(k, ...) with its primary key starting with k: the scan is ordered by k
    SELECT k, count(*) FROM t WHERE k IS NOT NULL GROUP BY k HAVING count(*) > 1;

    BatchExchange { order: [], dist: Single }
    └─BatchFilter { predicate: (count > 1:Int32) }
      └─BatchSortAgg { group_key: [k], aggs: [count] }
        └─BatchExchange { order: [k ASC], dist: HashShard(k) }
          └─BatchFilter { predicate: IsNotNull(k) }
            └─BatchScan { table: t, columns: [k] }

It takes some keys much more frequent than others (so that one consumer receives several chunks
of a producer while another receives none) and a bound shared by all the outputs of a producer
task: while its query, or the batch memory of the node, is over its memory limit (a task then
keeps at most one chunk in its channels), or with `batch_exchange_buffer_max_mb`. When the query
is cancelled, the compute node logs one "dropping non-empty data chunk builder" warning per
producer and consumer pair, each with most of a chunk of rows. Expected: the same result as
without the compact mode.

## Cause

In the compact mode (`HashShuffleSender::send_chunk`, `src/batch/src/task/hash_shuffle_channel.rs`)
a producer appends the rows of each consumer to a chunk builder of its own and sends a chunk only
when it is full; each full chunk waits for room in the output buffer of the task
(`OutputBuffer::hold`) while the builders of the other consumers keep their rows.

A consumer of an ordered exchange (`MergeSortExecutor`, `src/batch/executors/src/executor/merge_sort.rs`)
first takes the first chunk of each producer, one after the other, then, each time the chunk of a
producer is exhausted, waits for the next chunk of that producer before it outputs anything else.
It takes a new chunk of a producer only once it consumed the previous one.

With a bound shared by the outputs of a task, producers and consumers then wait for each other:

1. around a frequent key, producer P1 sends several full chunks to consumer C2; the bound is
   reached, and P1 waits for C2 to take them before it sends anything else, while it keeps rows
   for consumer C1 in a builder that is not full;
2. C2 still holds the previous chunk of P1 and cannot consume it, because it waits for the next
   chunk of P2;
3. P2 is in the same state with C2 and C1 swapped, and C1 waits for the rows that P1 keeps.

Without the compact mode, a producer sends the slices of each input chunk to all its consumers
after a single wait for room: when it waits, every consumer has all the rows that the producer
read so far, which is what the merging consumers need. The unit tests below reproduce the hang in
the compact mode only: no deadlock with slices over 18 combinations of bound, skew and channel
size, 9 deadlocks in the same 18 combinations in the compact mode (one of them with channels of 2
chunks and no shared bound).

A first attempt kept the compact mode and flushed the builders of all consumers before any wait:
it removed most deadlocks but not all of them (a very frequent key with the byte bound still
hung), so the compact mode is not used for these exchanges at all.

## Fix

The frontend never asks the producers of a stage whose consumer merges sorted outputs to compact
their hash shuffle (`StageGraph::feeds_ordered_exchange`, used when the tasks are created in
`src/frontend/src/scheduler/distributed/stage.rs`). They send slices as upstream does, still
counted and bounded. The other exchanges keep the compact mode when it is enabled. Branch
`work/batch-compact-shuffle-deadlock`.

## Tests

- `test_feeds_ordered_exchange` in `src/frontend/src/scheduler/plan_fragmenter.rs`: which stages
  feed a merge sort exchange (fails without the fix, which does not have the method).
- `test_ordered_exchange_with_slices_does_not_deadlock` in
  `src/batch/src/task/hash_shuffle_channel.rs`: eight producers with sorted rows and eight
  consumers with the reading pattern of `MergeSortExecutor`, with keys three hundred and three
  thousand times more frequent than the others, without bound, over the memory limit and with a
  small byte bound, channels of 64 and 2 chunks.
- `test_compact_mode_can_deadlock_an_ordered_exchange` in the same file: the same exchange in the
  compact mode hangs over the memory limit and with the byte bound, which is why the frontend
  turns it off there. `explore_ordered_exchange_deadlocks` (ignored) prints the whole matrix.

## Upstream status

Not applicable: upstream has neither the compact mode nor a bound shared by the outputs of a task.
Upstream sends slices and bounds each output channel to 64 chunks. A merging consumer can then
only block a producer through an output whose channel already holds 64 chunks of that producer;
in theory this can still hang with an extreme skew (a consumer that receives nothing from a
producer waits for its end), but not in the cases tested here.
