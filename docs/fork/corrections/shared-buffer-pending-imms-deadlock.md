# Writers blocked for good on the shared buffer during a long epoch

- **Kind**: upstream bug. Found by the giant switch epoch test of the in-place `ALTER`
  (`e2e_test/alter_in_place_giant_epoch/giant_epoch.slt`) in the fork validation workflow: on a
  compute node of 1 GiB, the switch epoch stopped making progress after one minute and the test
  stalled for 90 minutes until its inactivity limit (run 50240236906). With the fix, the same job
  passes (run 50303456596): 42 waits for memory, all served, peak resident memory 1354 MiB.
- **Fixed in**: OwlyWave 1.0.2.
- **Affected versions**: upstream `v3.1.2` and upstream `main` (December 2026). The batching of
  imms in the local instances that causes it came with upstream #22342 and #24555.

## Symptom

An epoch that writes much more than the shared buffer of a compute node, with many state tables
written at the same time (several actors, each with several state tables), never completes. Every
writer is blocked:

    WARN ...: blocked at requiring memory: 1123650, current 64366015

(the current usage above the capacity of the shared buffer), the await tree shows the actors in
`hummock_require_memory` for as long as the epoch lasts, the uploader starts no more spill, and the
barrier never completes. The node is idle: no CPU, flat memory. Reproduction: a compute node with
`total-memory-bytes = 1073741824` (shared buffer of 61 MiB), a materialized view of a few million
rows of 256 bytes and an aggregation and a join downstream; an operation that changes most rows in
a single epoch (an in-place `ALTER` of the view, or a large `UPDATE` with a long barrier interval).
Expected: the uploader writes the unsealed epoch to SSTs as it goes and the epoch completes.

## Cause

A local instance does not hand every imm to the uploader (`LocalHummockStorage::flush`,
`src/storage/src/hummock/store/local_hummock_storage.rs`). It takes the memory of an imm from the
shared buffer limiter, then keeps the imm in its read version (`pending_imms`) until they reach
`mem_table_spill_threshold` (4 MiB), until the epoch is sealed, or until a memory acquisition had
to wait. Only then does it send them to the event handler (`ImmToUploader`).

The spiller (`HummockUploader::may_flush`) only sees the imms of the uploader. The memory of the
pending imms is counted by the limiter but out of its reach. When a writer cannot get memory, it
sends `BufferMayFlush` and waits: the uploader spills what it holds, and when that is not enough
(the pending imms of a dozen instances below 4 MiB each fill 61 MiB), nothing frees the memory any
more. Each instance would forward its pending imms after its own wait, and the seal that would
forward them all needs the barrier, which needs the blocked actors. Short epochs hide the problem:
a seal comes before the buffer fills up.

## Fix

On `BufferMayFlush`, the event handler forwards the pending imms of every initialized,
non-replicated local instance to the uploader before it checks whether to spill
(`HummockEventHandler::forward_pending_imms`,
`src/storage/src/hummock/event_handler/hummock_event_handler.rs`). It takes them under the write
lock of the read version and sends them as a new event, `PendingImmToUploader`, on its own queue,
so that they reach the uploader after the imms that the instance sent before and before the ones
it sends later (the instance also sends under that lock). An instance destroyed in between drops
them, as with `ImmToUploader`. Nothing changes while the shared buffer has room. Branch
`fork/fix-shared-buffer-pending-imms`.

## Tests

- `test_buffer_may_flush_forwards_pending_imms` in
  `src/storage/src/hummock/event_handler/hummock_event_handler.rs`: two pending imms fill the
  limiter, a third writer waits for memory; after `BufferMayFlush` the pending imms are spilled
  and, once uploaded, the writer gets its memory (it waits forever without the fix).
- `e2e_test/alter_in_place_giant_epoch/giant_epoch.slt`, job "Giant switch epoch under
  constrained memory" of the fork validation workflow (with the in-place `ALTER` of
  `fork/alter-view-in-place`).

## Upstream status

Not fixed in upstream `main`; no issue found.
