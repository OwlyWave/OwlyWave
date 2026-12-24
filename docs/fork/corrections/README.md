# Corrections

This directory records every correction made in this fork of RisingWave to a **wrong result** or
a **crash** (a panic, an error on a valid query, a hang, or a resource use that brings a node
down), whether the faulty code comes from upstream RisingWave or from the fork itself. When the
changes of the fork are documented against upstream, these entries are the corrections, as
opposed to the features and optimizations of the fork.

One file per correction, named `<short-name>.md`, so that branches that add corrections merge
without conflicts. Each file gives:

- **Kind**: upstream bug (the faulty code is in an upstream release) or fork bug (the faulty code
  was added by the fork), and how it was found.
- **Affected versions**: the upstream tag where it was found (the fork is based on `v3.1.2`) and,
  for fork bugs or fixes shipped in fork builds, the fork release candidates concerned.
- **Symptom**: a minimal synthetic reproduction with the wrong and the correct result.
- **Cause**, **Fix** (commits and branch), **Tests**.
- **Upstream status**: whether upstream `main` has fixed it, with the issue or pull request when
  one exists. No issue or pull request is opened upstream from these notes.

| File | Summary | Kind |
|---|---|---|
| [not-in-null-semantics.md](not-in-null-semantics.md) | `NOT IN (subquery)` ignored NULL values | upstream |
| [derived-predicate-equal-values.md](derived-predicate-equal-values.md) | predicates derived through `a = b` on types whose equal values differ | upstream |
| [in-subquery-in-having.md](in-subquery-in-having.md) | `IN (subquery)` in `HAVING` compared the wrong column | upstream |
| [greatest-least-not-strict.md](greatest-least-not-strict.md) | `greatest` / `least` treated as NULL when one argument is NULL | upstream |
| [upsert-equal-values-lost.md](upsert-equal-values-lost.md) | upsert between equal values with different texts dropped (ghost rows downstream) | upstream |
| [noop-update-elimination-equal-values.md](noop-update-elimination-equal-values.md) | updates between equal values with different texts dropped as no-ops downstream | upstream |
| [exists-scalar-aggregate.md](exists-scalar-aggregate.md) | `EXISTS` over a correlated scalar aggregation was not always true | upstream |
| [semi-anti-join-swap-output.md](semi-anti-join-swap-output.md) | swapping the sides of a semi or anti join shifted its output columns | upstream and fork |
| [right-semi-anti-join-output-columns.md](right-semi-anti-join-output-columns.md) | output columns of right semi and anti joins read after the left columns (a computed column replaced by another one) | upstream code, exposed by the fork |
| [group-key-of-single-row-input.md](group-key-of-single-row-input.md) | `GROUP BY` / `DISTINCT` over an input of at most one row returned a row of NULLs on an empty input | upstream |
| [first-last-value-pruning.md](first-last-value-pruning.md) | unread `first_value` / `last_value` columns kept in memory | upstream |
| [set-operation-column-pruning.md](set-operation-column-pruning.md) | columns pruned below `UNION` (without `ALL`), `EXCEPT`, `INTERSECT` | upstream code, exposed by the fork |
| [scan-stream-key-predicate-pull-up.md](scan-stream-key-predicate-pull-up.md) | planning failure of a filtered scan under a union (stream key) | upstream |
| [snapshot-backfill-checkpoint-deadlock.md](snapshot-backfill-checkpoint-deadlock.md) | snapshot backfill deadlock with `checkpoint_frequency` > 1 | upstream |
| [now-during-snapshot-backfill.md](now-during-snapshot-backfill.md) | `now()` near 2021 during the snapshot of a snapshot backfill | upstream |
| [locality-provider-unbounded-upstream-buffer.md](locality-provider-unbounded-upstream-buffer.md) | unbounded, uncounted memory of the upstream buffer of a locality provider during its backfill | upstream |
| [snapshot-backfill-upstream-blocked-during-snapshot.md](snapshot-backfill-upstream-blocked-during-snapshot.md) | a busy snapshot backfill blocked its upstream, and the barriers of the database, during its snapshot | upstream |
| [snapshot-backfill-upstream-blocked-during-log-store.md](snapshot-backfill-upstream-blocked-during-log-store.md) | a busy snapshot backfill blocked its upstream beyond the allowed lag while replaying the change log | upstream |
| [snapshot-backfill-recovered-job-never-done.md](snapshot-backfill-recovered-job-never-done.md) | a job created with snapshot backfill and recovered after catching up with its upstream was never created (backport of upstream #26776) | upstream |
| [hash-agg-spill-ordered-aggregates.md](hash-agg-spill-ordered-aggregates.md) | spill of a batch hash aggregation: error with ordered aggregates, groups emitted twice | upstream |
| [hash-agg-spill-reload-memory.md](hash-agg-spill-reload-memory.md) | spilled aggregation states reloaded beyond the memory limit | upstream |
| [hash-agg-spill-unencodable-states.md](hash-agg-spill-unencodable-states.md) | spill of a batch hash aggregation: "cannot encode state" with `DISTINCT`, `array_agg`, `jsonb_agg`, `approx_count_distinct`, ... and the fork's `internal_last_seen_value` | upstream code, exposed by the fork |
| [mv-selection-hidden-columns.md](mv-selection-hidden-columns.md) | materialized view selection read a hidden column (panic in debug builds) | upstream |
| [last-seen-value-reordering.md](last-seen-value-reordering.md) | a column determined by the group key kept a stale value when the changes of an update reached the aggregation through different actors | upstream |
| [semi-join-copy-nondeterministic-side.md](semi-join-copy-nondeterministic-side.md) | semi join copy below a per-group operator of a side that two evaluations may compute differently (`LIMIT` without order, `random()`, unordered `DISTINCT ON`) | fork |
| [streaming-sum-null-after-retraction.md](streaming-sum-null-after-retraction.md) | streaming `sum` (and `bit_*`, `bool_*`) returned 0 instead of NULL once all non-NULL inputs of a group were retracted (backport of the upstream fix) | upstream |
| [sink-upsert-final-delete-lost.md](sink-upsert-final-delete-lost.md) | upsert sink reading its log store back from storage lost the delete of a row updated in the same epoch (backport of the upstream fix) | upstream |
| [batch-outer-join-extra-null-rows.md](batch-outer-join-extra-null-rows.md) | batch full outer join with a non-equi condition output matched rows again with NULLs; hidden rows of an unordered `DISTINCT ON` output by outer hash joins and nested loop joins (upstream fix plus the same class) | upstream, and upstream code exposed by the fork |
| [backfill-reschedule-finished-vnodes.md](backfill-reschedule-finished-vnodes.md) | arrangement and locality backfill dropped the upstream rows of finished vnodes after a reschedule or a recovery (backport of the upstream fix) | upstream |
| [cdc-backfill-null-snapshot-cursor.md](cdc-backfill-null-snapshot-cursor.md) | initial snapshot of a CDC table skipped after a recovery before its first chunk (subset of the upstream fix) | upstream |
| [cdc-null-replaced-by-default.md](cdc-null-replaced-by-default.md) | Postgres CDC through Debezium: a NULL in a column with a `DEFAULT` arrived as the default value (backport of the upstream fix) | upstream |
| [unique-key-cardinality-non-equality-predicates.md](unique-key-cardinality-non-equality-predicates.md) | "at most one row" inferred from any predicate on a unique key: scalar subqueries returned several rows (backport of the upstream fix) | upstream |
| [scan-range-pushdown-duplicates-and-panics.md](scan-range-pushdown-duplicates-and-panics.md) | scan ranges on the primary key: rows returned twice or missing, panic on a descending key (backport of the upstream fix) | upstream |
| [like-trailing-underscore.md](like-trailing-underscore.md) | `LIKE 'abc_'` returned every row with the prefix in batch queries (backport of the upstream fix) | upstream |
| [scalar-aggregate-empty-input-cardinality.md](scalar-aggregate-empty-input-cardinality.md) | an aggregation without `GROUP BY` over a provably empty input returned no row (backport of the upstream fix) | upstream |
| [is-distinct-from-precedence.md](is-distinct-from-precedence.md) | `a IS [NOT] DISTINCT FROM b AND c` parsed as `a IS [NOT] DISTINCT FROM (b AND c)` (backport of the upstream fix) | upstream |
| [stored-definition-parse-panic.md](stored-definition-parse-panic.md) | panic of the meta node or of the frontend on a stored definition that no longer parses (backport of the upstream fix) | upstream |
| [pg-cdc-include-columns-in-primary-key.md](pg-cdc-include-columns-in-primary-key.md) | columns of `PRIMARY KEY (..) INCLUDE (..)` taken for primary key columns by `postgres-cdc` (stale rows after updates, deletes ignored); backport of the upstream fix and same fix in the native engine | upstream and fork |
| [batch-compact-shuffle-ordered-exchange-deadlock.md](batch-compact-shuffle-ordered-exchange-deadlock.md) | distributed batch query merging sorted streams hung with `batch_compact_shuffle_output` and a skewed key | fork |
| [hummock-pin-kept-after-worker-deletion.md](hummock-pin-kept-after-worker-deletion.md) | Hummock version pin of a deleted worker kept until the meta node restarts when the refresh of the cluster resources failed (objects never collected; backport of the upstream fix) | upstream |
| [volatile-predicate-pushed-below-aggregation.md](volatile-predicate-pushed-below-aggregation.md) | a volatile filter on a group key (`random()`, a volatile user-defined function) was pushed below the aggregation and evaluated once per input row (backport of the upstream fix, with filters on `now()` still pushed) | upstream |
| [system-params-lock-deadlock.md](system-params-lock-deadlock.md) | `ALTER SYSTEM SET` could freeze for good a meta node whose meta store has a single connection (SQLite, in-memory): no more checkpoint, heartbeats timing out | upstream |
| [dashboard-unspecified-worker-type-panic.md](dashboard-unspecified-worker-type-panic.md) | `GET /api/clusters/0` on the dashboard port made the meta node panic and exit (backport of the upstream fix) | upstream |
| [selective-barriers-cdc-backfill-epoch-jump.md](selective-barriers-cdc-backfill-epoch-jump.md) | with selective barriers, a CDC backfill woken up on a late node wrote its state at a barrier that skips epochs: panic, restart loop of a single node deployment | fork |
| [hash-agg-flush-materialized-input-memory.md](hash-agg-flush-materialized-input-memory.md) | a hash aggregation flush with `min` / `max` on a retractable input held every group it had gone through, caches filled, until its end (several times the dirty groups threshold out of reach of the memory manager), and the estimate missed part of each such state | upstream |
| [locality-provider-snapshot-without-barrier.md](locality-provider-snapshot-without-barrier.md) | during its backfill a locality provider emits its snapshot without bound while its barrier is late: epochs and barrier latency of minutes downstream (bound available, off by default for its cost) | upstream |
| [pg-cdc-backfill-text-key-collation.md](pg-cdc-backfill-text-key-collation.md) | Postgres CDC backfill of a `text` / `varchar` key in a non-byte collation (`en_US`): updates and deletes lost (v1), compute node panic (v2); backport of the upstream fix, such tables now refused without a `COLLATE "C"` index | upstream |
| [shared-buffer-pending-imms-deadlock.md](shared-buffer-pending-imms-deadlock.md) | an epoch writing much more than the shared buffer froze for good: the memory of the imms batched in the local instances was out of reach of the spiller, every writer blocked | upstream |
| [star-view-after-table-change.md](star-view-after-table-change.md) | a view with a `SELECT *` was no longer readable once the columns of its table or source changed | upstream |
| [changelog-singleton-input.md](changelog-singleton-input.md) | `changelog from` a singleton input (a materialized view over `count(*)`) made the compute node panic (backport of the upstream fix) | upstream |
| [connector-properties-of-source-readers.md](connector-properties-of-source-readers.md) | `ALTER SOURCE ... CONNECTOR WITH` did not change the properties stored for the readers of a shared source: back to the previous external system after a recovery | upstream |
| [connector-properties-after-reschedule.md](connector-properties-after-reschedule.md) | after `ALTER SINK ... CONNECTOR WITH` then a rescheduling, the sink wrote to its previous target again | upstream |
| [altered-sink-options-duplicated.md](altered-sink-options-duplicated.md) | `ALTER SINK ... CONNECTOR WITH` on an option whose name is a keyword (`database`, `user`) added it a second time to the stored definition: the sink could not be planned again | upstream |
| [kafka-reader-dropped-during-build.md](kafka-reader-dropped-during-build.md) | a Kafka reader replaced (recovery, `ALTER SOURCE`, rescale) while it waited for its broker corrupted the memory of the compute node, which crashed at a random later place | upstream |
| [notifications-without-version-lost-at-startup.md](notifications-without-version-lost-at-startup.md) | after a restart, `INSERT`, `UPDATE` and `DELETE` could fail with "Streaming vnode mapping not found" until the next recovery: the mappings sent while the frontend waited for its snapshot were dropped; same defect for a secret created while a compute node starts | upstream |
| [selective-barriers-rows-lost-by-table-change.md](selective-barriers-rows-lost-by-table-change.md) | with selective barriers, rows written around an `ALTER TABLE`, an automatic schema change or a rescale of their table were silently lost | fork |
| [cdc-backfill-changes-lost-when-replaced.md](cdc-backfill-changes-lost-when-replaced.md) | an `ALTER TABLE` or a rescale during the initial snapshot of a CDC table lost the updates and deletes received since the last barrier (backport of the upstream fix) | upstream |
