# `changelog from` over a singleton input made the compute node panic

- **Kind**: upstream bug (panic when creating a materialized view). Backport of the upstream fix
  (risingwavelabs/risingwave#27524, issue #27517, commit `3ac6053235`, 2026-10-15).
- **Affected versions**: upstream `v3.1.2` and every fork build based on it up to OwlyWave 1.0.2
  included, as well as the in-place view alteration branch before this backport.

## Symptom

```sql
create table t (v int);
create materialized view mv as select count(*) as c from t;  -- singleton fragment
create materialized view single_log as with x as changelog from mv select * from x;
-- wrong: compute node panic, "vnodes not set for changelog executor"
-- correct: the view is created and holds the changelog of mv
```

## Cause

A singleton actor had no vnode bitmap (`Option<Bitmap>` set to `None`), while the changelog
executor required one. Besides, the plan declared the output hash distributed by
`_changelog_row_id` even when the input was a singleton.

## Fix

The upstream one:

- every actor gets a vnode bitmap; the one of a singleton actor holds the single `SINGLETON_VNODE`
  (`ExecutorParams::vnode_bitmap`, `SinkWriterParam::vnode_bitmap` and the KV log store no longer
  take an `Option`);
- `LogicalChangeLog` keeps a singleton input in its singleton fragment.

Adaptations to the fork: the callers that only exist in the fork (`from_proto/reconcile.rs`, tests
of the KV log store and of `executor/sink/hold_until_committed.rs`,
`PositionDeleteHandlerImpl::new`, which also takes the actor id) follow the new types; the refusal
of keys outside the stream key on an upsert input is unchanged; `from_proto/match_recognize.rs`
does not exist in the fork.

## Behaviour change for coordinated sinks

A coordinated sink (Iceberg, for instance) fed by a singleton fragment (a streaming `LIMIT`, a
global aggregation) was created, then failed in its executor with `sink needs coordination and
should not have singleton input`, retried forever without writing anything. It now works: its only
writer owns the singleton vnode. This is the upstream fix risingwavelabs/risingwave#26865
(commit `89566d7c64`, issue #26854), whose only non-test change is in
`connector/src/sink/coordinate.rs` and is covered by the line of #27524.

## Tests

- Planner: `changelog.yaml`, case `changelog over a singleton input` (upstream), and case `aggregation and
  join over a singleton changelog` (fork).
- End to end: `e2e_test/streaming/changelog.slt` (upstream).
- After a recovery: `e2e_test/streaming/changelog_singleton_recovery.slt.serial` (fork), contents after
  insert, update, delete and `recover`. Run by `ci/scripts/e2e-test-serial.sh` and by the
  step `changelog-recovery` of the fork's GitHub validation workflow.
- Deterministic simulation: `sink::basic::test_coordinated_sink_with_singleton_input` (upstream,
  from #26865).
- Unit tests of the KV log store and of the changelog in `risingwave_stream`.

The Iceberg end-to-end test of #26865 (`iceberg_sink_singleton.slt`) is not backported: the fork's
validation workflow does not run the Iceberg SLT. The full GitHub validation comes with the
assembly of 1.1.0.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27524> and
<https://github.com/risingwavelabs/risingwave/pull/26865>, neither of them in `v3.1.2`.
