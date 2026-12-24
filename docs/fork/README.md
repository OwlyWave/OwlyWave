# The fork

This repository is a fork of [RisingWave](https://github.com/risingwavelabs/risingwave). Its
upstream base is the tag **`v3.1.2`**. This directory describes every evolution the fork makes on
top of that tag, with its justification:

- [`evolutions/`](evolutions/): one file per feature, engine change, optimizer rule (or tightly
  related rule family), operational change or tool;
- [`corrections/`](corrections/): one file per correctness fix of upstream code (maintained
  separately);
- [`upgrades/`](upgrades/): what an operator must know before upgrading a cluster in place across
  a change of persisted format.

Links to design notes point to `docs/dev/src/design/`. Those notes live on the branches that carry
the corresponding code (the `fork/*` branches and the integration branches), so the links resolve
there, not on a branch that holds only this documentation.

Release notes: [OwlyWave 1.1.0](release-notes-1.1.0.md).

## Organisation

The branches are organised in two layers, described with the list of every branch in
[branches.md](branches.md): the engine layer (`fork/*` branches, merged into
`integration/v3.1.2-engine`) and the planner layer (`planner/*` branches, one per rewrite rule of
the optimizer, merged into `integration/v3.1.2-planner`). The two subsections below describe the
layout that preceded it, which the release candidates named in this file were built from.

### `fork/*` branches and `integration/v3.1.2`

Every `fork/*` branch starts from the tag `v3.1.2` and holds one theme in one to three commits
(code, tests, docs), so that it can be carried alone to a new upstream version
(`git rebase --onto <new tag> <old tag> fork/<name>`).

`integration/v3.1.2` is the tag plus the `fork/*` branches merged `--no-ff` in the fixed order
of `scripts/fork/rebuild-integration.sh <tag> <integration branch> [remote]` (on
`fork/ci-validation`): fixes of upstream code first (`fork/fix-snapshot-backfill`,
`fork/fix-batch-hash-agg-spill`, `fork/fix-last-seen-value-null`, `fork/fix-webhook-unready-worker`,
`fork/optimizer`), then features (`fork/selective-barriers`, `fork/pg-cdc-native-engine`,
`fork/postgres-sink-group`, `fork/sink-append-only-force-compaction`, `fork/upstream-udf-purity`,
`fork/batch-resource-governance`, `fork/resource-journal-and-nofile-limit`), then
tooling (`fork/ci-multiarch-image`, `fork/ci-validation`), and this documentation (`fork/docs`)
last. Between two upstream versions, a change is committed on the `fork/*` branch concerned and
merged again into the integration branch.

Three workflows (see [ci-validation](evolutions/ci-validation.md)) check each branch alone
(`fork-branches-check.yml`, push to `check/**`), validate the integration branch end to end with a debug
build (`fork-validation.yml`, push to `validate/**`), and test a published image with its release binary
(`fork-image-validation.yml`, push to `validate-image/<tag of the image>`). A release needs the last two green
on the same product code: some errors only exist in a release build.

### Plan-reduction prototype line

`integration/v3.1.2-plan-reduction` is `integration/v3.1.2` plus a stack of prototype branches
(`proto/*`), mostly optimizer rules, merged through intermediate branches (`proto/plan-reduction-int*`).
Every rule of this line is behind a session variable, except the
[state reads of new hash aggregation groups](evolutions/hash-agg-new-group-state-reads.md) (rc15, no
variable). The [locality backfill rules](evolutions/locality-backfill-rules.md) are on by default
since rc14, the rules that never change a result and only remove work are on by default since
rc16, and three more since rc19 (see [Defaults since rc16](#defaults-since-rc16)); every other rule
is **off by default**. Images
of this line are built with the [multi-arch workflow](evolutions/ci-multiarch-image.md) and tagged
`integration-v3.1.2-plan-reduction-rc<N>`; **rc8** (commit `ef92fca4cd`) is the current one. The
main design note of the line is `docs/dev/src/design/streaming-plan-reduction.md` (it covers batch
rules too), with `docs/dev/src/design/batch-memory-safety.md` for batch memory.

First release candidate per evolution (rc4 is the earliest image considered here; "rc4" means
"present in rc4 or earlier"):

| Image | Commit | Adds |
|---|---|---|
| rc4 | `b67aee74d2` | all streaming rules of the first rounds; batch overflow wait limit and release of memory on cancellation |
| rc5 | `56616642f3` | batch key reductions, `lag` rewrite, batch unnesting / union rules, status ladder, cost-based join ordering (rows), cardinality feedback step 1 |
| rc6 | `1ba0860346` | a correction only (set operations and column pruning, see [`corrections/`](corrections/)) |
| rc7 | `75208b708d` | null join keys, batch second pass, window top-n |
| rc8 | `ef92fca4cd` | narrow value aggregates, distributed union, spill on memory wait and accounting fixes, cardinality learning, width-aware join cost |
| rc15 | head of `integration/v3.1.2-plan-reduction` at rc15 | locality backfill refinements (prefix, constant columns, shares, monotone expressions), no provider below an aggregation with materialized inputs (opt-in), injective functions and extended unique keys (opt-in), no state reads for new hash aggregation groups |
| rc16 | head of `integration/v3.1.2-plan-reduction` at rc16 | the exact plan reductions on by default (see [Defaults since rc16](#defaults-since-rc16)); an upsert Postgres sink sends only the last operation of a batch on each key |
| rc17 | head of `integration/v3.1.2-plan-reduction` at rc17 | cross joins with a small side copied to every actor or task, cross joins and uncorrelated `EXISTS` in streaming jobs (one-row gate), distribution of materialized views over joins (all opt-in) |
| rc18 | head of `integration/v3.1.2-plan-reduction` at rc18 | semi and anti joins whose correlation is fixed to the same constant on both sides test the one-row gate, column facts through `ProjectSet`, batch copies the proven one-row side of an inner nested loop join (within the rc17 variables); unique keys through `Expand` branches and of full outer joins, functional dependencies of materialized views in the catalog (opt-in); Postgres sink `write_mode = 'batch'` (opt-in); fix: a join without equality over scans shared by `streaming_share_union_scans` is no longer refused as a nested-loop join |
| rc19 | head of `integration/v3.1.2-plan-reduction` at rc19 | on by default: cross joins and uncorrelated `EXISTS` in streaming jobs (`streaming_allow_cross_join`), transitive predicates (`streaming_transitive_predicates`, `batch_transitive_predicates`), which no longer copy a predicate that may raise an error (see [Defaults since rc16](#defaults-since-rc16)) |
| rc20 | head of `integration/v3.1.2-plan-reduction` at rc20 | on by default: a correlated aggregating subquery compared with expressions of the outer row becomes a left join (`streaming_subquery_agg_left_join`; `batch_subquery_agg_left_join` off); off by default: join inputs narrowed to the jsonb fields read above (`streaming_narrow_join_inputs`), outer joins whose preserved rows all match (`streaming_reduce_covered_outer_joins`, `batch_reduce_covered_outer_joins`), the optional side of a left join restricted to the rows that read it (`streaming_restrict_optional_side`, with `streaming_restrict_optional_side_max_selectivity_percent` (10), `selectivity_probe_max_rows` (5000000), `selectivity_probe_timeout_ms` (2000)), scans of the same table shared in one streaming job (`streaming_share_table_scans`, with `streaming_share_table_scans_min_mb` (100)) |
| rc21 | head of `integration/v3.1.2-plan-reduction` at rc21 | on by default: join inputs narrowed to the jsonb fields read above (`streaming_narrow_join_inputs`); off by default: uncorrelated `EXISTS` gates of sinks as dynamic filters (`streaming_exists_gate_dynamic_filter`), no shuffle before a sink whose input is already sharded by a function of its key (`streaming_sink_derived_key_shard`) |
| rc22 | head of `integration/v3.1.2-planner` at rc22 (first release on the branch-per-rule layout) | on by default: union branches read from one scan without useless copies (`streaming_merge_disjoint_union_scans`, `batch_merge_disjoint_union_scans`, `streaming_merge_union_scans_conditional_copies`, `batch_merge_union_scans_conditional_copies`, `streaming_expand_branch_column_key`, `streaming_project_set_element_key`); Postgres sinks hold their writes while the RisingWave CDC slots of the target database retain more than `wal_retention.max_bytes` (default 32 GB; later releases use 95 % of `max_slot_wal_keep_size` of the target server instead); CDC slots confirmed sooner (heartbeat 60 s, offset flush 30 s, both settable per source); Postgres CDC table backfill: splits computed outside the DDL lock and from Postgres statistics, text keys read in byte order (a non-C collation needs a `COLLATE "C"` index, otherwise the table is refused), no per-row conflict check during the initial load |

### Enabling a session variable

The plan-reduction variables carry the `SESSION_INIT` flag: they can be set per session (`SET`), as
a default for every session (`ALTER SYSTEM SET`), or in the `[session_init]` section of
`risingwave.toml` (values quoted; only seeds parameters not yet persisted). Streaming variables act
when a streaming job is created: existing jobs keep their plan until they are recreated.

### Defaults since rc16

A rule is on by default when it is exact for every input (`NULL`s, duplicates, empty inputs,
retractions, watermarks; no fallible expression evaluated on rows the original plan did not
evaluate) and its plan is never worse than the original one: it only removes operators, state,
scans, exchanges or rows, or replaces an operator by a cheaper one, without any choice made on
estimates, widths or learned ratios (deterministic, infallible predicates derived or pushed below
a join count as removing rows). The other rules trade one cost for another, rely on estimates, or
evaluate expressions on more rows, and stay off.

On by default since rc16:

- streaming: `streaming_prune_empty_relation`, `streaming_simplify_on_unique_key`,
  `streaming_preserve_mv_key`, `streaming_merge_lookups_under_dedup`,
  `streaming_merge_union_scans`, `streaming_status_ladder_case`,
  `streaming_simplify_null_join_keys`, `streaming_distributed_union`,
  `streaming_null_safe_eq_to_eq`, `streaming_simplify_exists_subquery`,
  `streaming_reduce_outer_joins`, `streaming_inline_values_join`,
  `streaming_derive_or_restrictions`, `streaming_or_join_to_union` (a join it rewrites could not be
  planned in streaming otherwise), `streaming_set_operation_to_count`,
  `streaming_merge_set_operation_filters`, `streaming_prune_null_union_branches`,
  `streaming_fold_null_contradictions`, `streaming_push_filters_below_group_topn`;
- batch: `batch_simplify_column_facts`, `batch_simplify_on_unique_key`,
  `batch_status_ladder_case`, `batch_rewrite_lag_duplicates`, `batch_simplify_null_join_keys`,
  `batch_null_safe_eq_to_eq`, `batch_simplify_exists_subquery`, `batch_reduce_outer_joins`,
  `batch_inline_values_join`, `batch_derive_or_restrictions`,
  `batch_merge_set_operation_filters`, `batch_prune_null_union_branches`,
  `batch_join_keys_not_null`, `batch_date_range_predicates`, `batch_fold_null_contradictions`,
  `batch_streaming_unordered_group_topn`, `batch_push_filters_below_group_topn`.

Examined for rc16 and left off although exact in their main case: `*_simplify_in_lists_and_coalesce`
(an empty intersection in a join condition folds the condition into `FALSE`, which loses its
equalities: a full join or a temporal join that planned before no longer plans in streaming, and a
batch full join becomes a nested loop join), and `*_reduce_group_keys` (a `numeric` group column
read through `internal_last_seen_value` keeps the scale of the stored value, `219709.60`, where the
group key printed it normalized, `219709.6`: equal values, different text; seen on TPC-H Q18), and
`batch_reduce_keys_after_conversions` (its second pass of the key reductions changes the plan of a
status ladder so that `batch_status_ladder_case` no longer applies).

#### Changes in rc19

The rc19 review kept the criterion above and accepted, in addition, a rule whose trade-off is
**proven positive in every case where it fires** (not on estimates). It covered the rules added in
rc17 and rc18, re-examined every rule kept off in rc16, and the engine and scheduler switches.

On by default since rc19:

- `streaming_allow_cross_join`: it only plans the joins that a streaming job refused (a join
  without equality that is neither a dynamic filter nor a temporal join, an uncorrelated `EXISTS`
  or `NOT EXISTS`): an error becomes a plan, exact for every join type, as for
  `streaming_or_join_to_union` in rc16. The job is created with a notice that names the cross join
  and whether a side is copied to every actor. A cross join written by mistake between two large
  relations is now created instead of refused: its state and output grow with the product of
  their sizes. Set the variable to `false` to keep the refusal.
- `streaming_transitive_predicates`, `batch_transitive_predicates`: a predicate that holds on every
  row of one side of a join and reads only its equi-join columns is copied to the other side (a
  deterministic row filter below the join: fewer rows in the join state, the exchanges and the
  hash tables, and key ranges for the scans). Kept off in rc16 because a copy could be fallible
  (`100 / k > 1`, a cast) and be evaluated on rows that the original plan never evaluated: since
  rc19, only predicates that cannot raise an error are copied (comparisons, `IN` lists, null and
  boolean tests, `AND`, `OR`, `NOT`, `CASE`, `COALESCE`, casts that cannot fail), the same guard as
  the filters pushed below a top-n with an offset.

On a planner replay of a real workload of about 450 streaming jobs, `streaming_allow_cross_join`
changes no plan (its cross joins are written `ON 1 = 1`), and the transitive predicates change about
2 % of the plans, which only gain filters below their joins (rc20). No plan
loses or gains a join, aggregation, scan or exchange. In the planner tests, two batch lookup joins carry a redundant copy of their key
predicate (one more comparison per row looked up).

Examined for rc19 and left off:

- `streaming_broadcast_small_join_side` and `batch_broadcast_cross_join`, even with only the
  proven bound on rows (`..._max_proven_rows`, the estimate thresholds set to 0): the copies are
  bounded in rows, not in bytes (one row of a `string_agg` or `array_agg` is copied to every actor
  or task), and the output of the join leaves the actors or tasks of the large side through one
  more exchange or gather where the single-actor plan already had it in one place. For a side of
  10 rows the output is ten times the large side, so moving it costs more than moving the large
  side once. At a parallelism of 1 the copies cost and gain nothing. The gains are large when the
  large side is large and the job parallel, but not in every case.
- `streaming_mv_distribution_guard`: one more exchange of every output row, a gain only when the
  join key has few values; not decidable from the plan.
- `locality_backfill_skip_provider_below_materialized_agg`: measured faster on small joins and
  slower on large unions.
- `streaming_extended_unique_keys`, `batch_extended_unique_keys`: exact, but their new functional
  dependencies also feed the upstream `AggGroupBySimplifyRule`, which reads a dependent group
  column through `internal_last_seen_value`: the text of a `numeric` value then keeps its stored
  scale, the difference that keeps `*_reduce_group_keys` off. Left to the review of the key rules.
- The rules kept off in rc16 as trade-offs: none has a trade proven positive in every case. Parts
  that could be split off as provably no worse, with code changes not done: the plain `LIMIT`
  (without order) of `batch_push_down_limit`, `batch_merge_union_scans` when no branch has a key
  range or an index to use.
- `streaming_exact_not_in_without_equality`: with `streaming_allow_cross_join` the exact anti join
  now plans (on a constant key, in one actor), but it trades the parallel hash join on `=` for
  exactness with `NULL`s: a choice of semantics, not a gain.
- Engine and scheduler switches (`batch_cardinality_feedback*`, `batch_spill_on_memory_wait`,
  `batch_spill_group_topn`, `batch_compact_shuffle_output`, `batch_phased_stages`,
  `batch_admission_by_estimate`): each can make some query slower (observation overhead, spilling
  where waiting would have been shorter, a reservation at admission, a copy of each row, less
  pipelining, waiting at admission).
- The Postgres sink option `write_mode = 'batch'` stays opt-in (`row` by default): it refuses array
  and composite columns at creation, and its single `INSERT .. ON CONFLICT DO UPDATE` per chunk
  fails (`cannot affect row a second time`) when two keys that are distinct in RisingWave become
  equal in the target column (a `numeric(p, s)` or `timestamp(0)` key that rounds, a `citext` or a
  case-insensitive collation, `char(n)`), where the row statements overwrite each other; its error
  names the statement and the number of rows, not the row.

#### Proposed after rc19

With `work/subquery-agg-left-join-and-narrow-join-inputs`:

- On: `streaming_subquery_agg_left_join` (a correlated aggregating subquery compared with
  expressions of the outer row becomes a left join with the aggregation grouped by the inner
  expressions): exact, nothing moved can raise an error, and in a streaming job it only removes the
  domain, two joins, an aggregation and a second read of the outer side (a streaming join already
  keeps every inner row). `batch_subquery_agg_left_join` stays off: a batch query with few outer
  rows aggregates every group of the inner table instead of the referenced ones.
- On: `streaming_narrow_join_inputs` (the jsonb fields read above a join are computed below it).
  Exact, and much narrower on the real cases; a small document read through several array
  elements, missing fields or numbers read as text can take a few bytes more per row.

A new default only reaches a **new cluster**: the meta node stores every session parameter at
startup and the stored value wins over the built-in default, so a cluster that already ran an
earlier image keeps `false` until `ALTER SYSTEM SET <variable> = true` (or `= DEFAULT`).

#### Added after rc19

Off by default:

- `streaming_reduce_covered_outer_joins`, `batch_reduce_covered_outer_joins`
  ([outer joins whose preserved rows all match](evolutions/covered-outer-joins.md)): exact, and the
  plan only loses state and rows (a join type, and infallible conjuncts moved below the join).
  But a materialized view created with the streaming variable on records inclusions in its
  catalog, and `ALTER MATERIALIZED VIEW .. AS` is then refused on it while other objects read it
  (their plans may rely on the inclusions; the view must be recreated). A restriction of a user
  action is not a gain without compromise, so the variables stay off.
- `streaming_restrict_optional_side`
  ([restricting the optional side of a left join](evolutions/restrict-optional-side.md)): exact,
  but it adds a semi join state to save the state of the operators of the optional side for the
  rows that do not read it. It fires on an estimated selectivity (a probe when the view is
  created) and a cost condition, and the plan is frozen: not a gain in every case.

## Index

Kinds: feature, engine, optimizer rule, operations, tooling. Statuses: **integrated** (in a `fork/*`
branch merged into `integration/v3.1.2`, hence also in every plan-reduction image), **prototype in
rcN** (first image that contains it, present in rc8), **candidate** (code on a published branch, not
in any image), **in progress** (no published code).

| Evolution | Kind | Branch | Status | Variables or configuration (default) |
|---|---|---|---|---|
| [Selective barriers](evolutions/selective-barriers.md) | engine | `fork/selective-barriers` | integrated | `[meta.developer] enable_selective_barrier` (false) |
| [Native Postgres CDC engine](evolutions/pg-cdc-native-engine.md) | feature | `fork/pg-cdc-native-engine` | integrated | source option `cdc.engine` (`native` for new sources, written at creation; `debezium` for sources without it) |
| [Cut of an environment clone](evolutions/environment-clone-cut.md) | operations | `work/env-clone-cut` | candidate | source option `cdc.fence.lsn` (none), `rw_catalog.rw_sink_pause_status`, `scripts/fork/clone_cut.py` |
| [Deadline of the fence and of the sink pause of a clone cut](evolutions/environment-clone-cut-deadline.md) | operations | `work/clone-cut-deadline` | candidate | source option `cdc.fence.deadline` (none), `SINK_RATE_LIMIT ... UNTIL`, `rw_catalog.rw_cdc_fence_status`, `scripts/fork/clone_cut.py --deadline-seconds` (0) |
| [Clone of an environment, clone side](evolutions/environment-clone-tool.md) | operations | `work/env-clone-tool` | candidate | `restore-meta --clone-overrides`, `--clone-overrides-template`, source option `scan.resume.require.saved.offset` (none), `scripts/fork/clone_env.py` |
| [Clone of an environment, bootstrap of the meta node](evolutions/environment-clone-bootstrap.md) | operations | `work/clone-meta-bootstrap` | candidate | meta node `--bootstrap-restore-*` (none), system parameter `restore_status` (empty), `rw_catalog.rw_clone_bootstrap_status` |
| [Clone of an environment, protection of the parent's backup](evolutions/environment-clone-backup-protection.md) | operations | `work/clone-backup-protection` | candidate | `risectl meta protect-meta-snapshot`, `risectl meta release-meta-snapshot [--all-holders]`, `risectl meta backup-meta --protect-for`, `rw_catalog.rw_meta_snapshot.protected_by`, `restore-meta --clone-base-allow-unprotected` / `--bootstrap-restore-allow-unprotected` (false: a restore as a clone refuses an unprotected backup), `clone_cut.py --clone-name`, `clone_cut.py release` |
| [Clone of an environment, progress of the repatriation of the base layer](evolutions/environment-clone-repatriation-progress.md) | operations | `work/clone-repatriation-progress` | candidate | `risectl hummock repatriate-clone-base --background --max-bytes-per-second` (0), `risectl hummock clone-base-repatriation-status [--wait]`, `rw_catalog.rw_clone_base_repatriation_status` |
| [Postgres sink groups](evolutions/postgres-sink-group.md) | feature | `fork/postgres-sink-group` | integrated | `postgres` connection, `sink_order = 'last'`, `pool.max_size` (4), `log_function` (none) |
| [Sooner confirmation of CDC slots](evolutions/postgres-sink-wal-retention-budget.md#new-defaults-forkcdc-slot-advance-defaults) | feature | `fork/cdc-slot-advance-defaults` | candidate | source options `debezium.heartbeat.interval.ms` (Postgres: 60000, upstream 300000), `debezium.offset.flush.interval.ms` (30000, upstream 60000 and not settable) |
| [Budget of retained WAL for Postgres sinks](evolutions/postgres-sink-wal-retention-budget.md) | feature | `fork/postgres-sink-wal-retention-budget` | candidate | threshold 95 % of `max_slot_wal_keep_size` of the target server (none when `-1`; not applied to non-decoupled sinks); sink or connection options `wal_retention.max_bytes` (stricter threshold, none by default; `off` or `0` disables), `wal_retention.resume_bytes` (80 % of the threshold), `wal_retention.poll_interval` (`5s`) |
| [`force_compaction` for `force_append_only` sinks](evolutions/sink-append-only-force-compaction.md) | feature | `fork/sink-append-only-force-compaction` | integrated | sink option `force_compaction` (false) |
| [UDF purity](evolutions/udf-purity.md) (upstream mechanism, replaces UDF volatility; [upgrade note](upgrades/udf-purity.md)) | feature | `fork/upstream-udf-purity` | candidate (rc12) | `IMMUTABLE`, `WITH (unsafe_skip_materializing_exprs = true)` (false) |
| [Batch resource governance](evolutions/batch-resource-governance.md) | engine | `fork/batch-resource-governance` | integrated | `[batch]` memory ratios and limits, `overflow_memory_wait_secs` (300), `[storage] batch_read_stale_snapshot_from_meta` (false) |
| [Resource journal and open file limit](evolutions/resource-journal-and-nofile-limit.md) | operations | `fork/resource-journal-and-nofile-limit` | integrated | `RW_RESOURCE_JOURNAL_INTERVAL_SECS` (60) |
| [Barrier stall warning](evolutions/barrier-stall-warning.md) | operations | `fork/barrier-stall-warning` | candidate | `[streaming.developer] barrier_stall_warn_threshold_secs` (120, 0 disables) |
| [Snapshot backfill lag warning](evolutions/snapshot-backfill-lag-warning.md) | operations | `fork/fix-snapshot-backfill` | candidate | `[meta.developer] snapshot_backfill_lag_warn_threshold_secs` (300, 0 disables), `snapshot_backfill_lag_warn_max_interval_secs` (1800) |
| [Block cache read buffers](evolutions/block-cache-read-buffers.md) | engine | `fork/block-cache-exact-buffers` | candidate | none |
| [Memory manager exhausted warning](evolutions/memory-manager-exhausted-warning.md) | operations | `fork/memory-manager-exhausted-warning` | candidate | `[streaming.developer] memory_manager_exhausted_warn_threshold_secs` (60, 0 disables) |
| [Postgres CDC table backfill: splits outside the DDL locks, split bounds from statistics, initial load without conflict check](evolutions/cdc-table-backfill-postgres.md) | engine | `fork/cdc-split-outside-ddl-lock`, `fork/cdc-split-bounds-from-statistics`, `fork/cdc-initial-load-conflict-check` | candidate | none |
| [Multi-arch image workflow](evolutions/ci-multiarch-image.md) | tooling | `fork/ci-multiarch-image` | integrated | workflow inputs |
| [Validation workflows and rebuild script](evolutions/ci-validation.md) | tooling | `fork/ci-validation` | integrated | `check/**`, `validate/**` |
| [Column facts and empty relations](evolutions/column-facts-and-empty-relations.md) | optimizer rule | `planner/column-facts-and-empty-relations` | prototype in rc4 (batch rc5), facts through `ProjectSet` in rc18 | `streaming_prune_empty_relation`, `batch_simplify_column_facts` (true since rc16) |
| [Unique-key simplifications](evolutions/unique-key-simplifications.md) | optimizer rule | `planner/unique-key-simplifications` | prototype in rc4 (batch rc5) | `streaming_simplify_on_unique_key`, `batch_simplify_on_unique_key` (true since rc16) |
| [Repeated lookup merge](evolutions/repeated-lookup-merge.md) | optimizer rule | `proto/streaming-merge-repeated-lookups`, `proto/plan-reduction-flat-lookups`, `proto/plan-reduction-batch-keys` | prototype in rc4 (batch rc5) | `streaming_merge_repeated_lookups`, `batch_merge_repeated_lookups` (false) |
| [Duplicates a consumer does not see](evolutions/lookups-under-dedup.md) | optimizer rule | `planner/lookups-under-dedup` | prototype in rc4 | `streaming_merge_lookups_under_dedup` (true since rc16) |
| [Union join factoring](evolutions/union-join-factoring.md) | optimizer rule | `proto/streaming-merge-repeated-lookups`, `proto/plan-reduction-union-derived`, `proto/plan-reduction-batch-unnest` | prototype in rc4 (batch rc5) | `streaming_factor_union_join`, `batch_factor_union_join` (false) |
| [Union scans](evolutions/union-scans.md) | optimizer rule | `planner/union-scans-merge-and-share` | prototype in rc4 (batch rc5) | `streaming_merge_union_scans` (true since rc16), `streaming_share_union_scans`, `batch_merge_union_scans` (false) |
| [Union branches read without useless copies](evolutions/union-scans-without-copies.md) | optimizer rule, engine (`Expand` with conditional copies) | `planner/union-scans-without-copies`, `fork/conditional-expand` | candidate, on by default | `streaming_merge_disjoint_union_scans`, `batch_merge_disjoint_union_scans`, `streaming_merge_union_scans_conditional_copies`, `batch_merge_union_scans_conditional_copies`, `streaming_expand_branch_column_key`, `streaming_project_set_element_key` (true) |
| [Status ladder with one `CASE`](evolutions/status-ladder-case.md) | optimizer rule | `planner/status-ladder-case` | prototype in rc5 | `streaming_status_ladder_case`, `batch_status_ladder_case` (true since rc16) |
| [Aggregating subquery unnesting](evolutions/aggregating-subquery-unnesting.md) | optimizer rule | `proto/streaming-simplify-subquery-unnesting`, `proto/plan-reduction-batch-unnest` | prototype in rc4 (batch rc5) | `streaming_simplify_subquery_unnesting`, `batch_simplify_subquery_unnesting` (false) |
| [Lateral table functions, self-aggregate join](evolutions/lateral-table-functions.md) | optimizer rule | `planner/lateral-table-functions-and-key-self-joins` | prototype in rc4 (batch rc5); extended form on its branch | `streaming_unnest_lateral_functions`, `batch_unnest_lateral_functions`, `streaming_fold_key_self_join`, `batch_fold_key_self_join` (false) |
| [Stacked aggregations](evolutions/stacked-aggregations.md) | optimizer rule | `proto/plan-reduction-shared-aggs` | prototype in rc4 | `streaming_merge_stacked_aggregations` (false) |
| [Identical sub-plan sharing (streaming)](evolutions/identical-subplan-sharing.md) | optimizer rule | `proto/plan-reduction-shared-aggs` | prototype in rc4 | `streaming_share_identical_subplans` (false) |
| [Null join keys](evolutions/null-join-keys.md) | optimizer rule | `planner/null-join-keys` | prototype in rc7 | `streaming_simplify_null_join_keys`, `batch_simplify_null_join_keys` (true since rc16) |
| [Narrow value aggregates](evolutions/narrow-value-aggregates.md) | optimizer rule | `proto/plan-reduction-narrow-value` | prototype in rc8 | `streaming_narrow_value_aggregates`, `batch_narrow_value_aggregates` (false) |
| [`lag` duplicates](evolutions/lag-duplicates.md) | optimizer rule | `planner/batch-lag-duplicate-detection` | prototype in rc5 | `batch_rewrite_lag_duplicates` (true since rc16) |
| [Batch second pass, window top-n](evolutions/batch-second-pass-and-window-topn.md) | optimizer rule | `planner/batch-second-pass-and-window-topn` | prototype in rc7 | `batch_reduce_keys_after_conversions`, `batch_over_window_to_topn` (false) |
| [Distributed union](evolutions/distributed-union.md) | optimizer rule | `proto/plan-reduction-batch-union-dist` | prototype in rc8 | `batch_distributed_union` (false) |
| [Cost-based join ordering with widths](evolutions/cost-based-join-ordering.md) | optimizer rule | `proto/plan-reduction-batch-joinorder` | prototype in rc5 (widths rc8) | `batch_cost_based_join_ordering` (false) |
| [Cardinality feedback and learning](evolutions/cardinality-feedback.md) | optimizer rule | `proto/batch-cardinality-feedback`, `proto/batch-cardinality-feedback-learning` | prototype in rc5 (learning rc8) | `batch_cardinality_feedback`, `batch_cardinality_feedback_learning` (false) |
| [Batch memory safety, spill on memory wait](evolutions/batch-memory-safety.md) | engine | `proto/plan-reduction-batch-mem-safety` | prototype in rc8 | `batch_spill_on_memory_wait` (false) |
| [Exchange buffer accounting](evolutions/exchange-buffer-accounting.md) | engine | `fork/batch-resource-governance` | candidate | `batch_exchange_buffer_max_mb` (0), `batch_compact_shuffle_output` (false) |
| [Shared sub-plan spool](evolutions/batch-spool.md) | optimizer rule | `proto/plan-reduction-batch-spool` | candidate | `batch_share_identical_subplans` (false) |
| [Limit / top-n pushdown](evolutions/limit-pushdown.md) | optimizer rule | `proto/plan-reduction-batch-limit` | candidate | `batch_push_down_limit` (false) |
| [Locality backfill through joins and computed columns](evolutions/locality-backfill-rules.md) | optimizer rule | `planner/locality-backfill-rules` | prototype in rc14 (refinements rc15) | `locality_backfill_through_joins` (true), `locality_backfill_through_expressions` (`order_preserving`), `locality_backfill_through_monotone_expressions` (true), `locality_backfill_skip_provider_below_materialized_agg` (false) |
| [Distribution of materialized views over joins](evolutions/mv-distribution-guard.md) | optimizer rule | `planner/materialized-view-distribution-guard` | prototype in rc17 | `streaming_mv_distribution_guard` (false) |
| [Injective functions and extended unique keys](evolutions/injective-functions-and-extended-unique-keys.md) | optimizer rule | `planner/extended-unique-keys` | prototype in rc15 | `streaming_extended_unique_keys`, `batch_extended_unique_keys` (false), `CREATE FUNCTION ... WITH (unsafe_assume_injective = true)` |
| [Unique keys through the branches of an `Expand`](evolutions/expand-branch-keys.md) | optimizer rule | `planner/expand-branch-keys` | prototype in rc18 | `streaming_expand_branch_keys`, `batch_expand_branch_keys` (true: derive keys only; inert while `*_extended_unique_keys` is off) |
| [Unique keys of full outer joins](evolutions/full-outer-join-keys.md) | optimizer rule | `planner/full-outer-join-keys` | prototype in rc18 | `streaming_full_outer_join_keys`, `batch_full_outer_join_keys` (true: derive keys only) |
| [Functional dependencies of materialized views in the catalog](evolutions/mv-functional-dependencies.md) | optimizer rule, catalog | `planner/materialized-view-functional-dependencies` | prototype in rc18 | `streaming_mv_functional_dependencies`, `batch_mv_functional_dependencies` (false: the recorded facts of a view are not refreshed in the jobs that read it when its query is replaced) |
| [Outer joins whose preserved rows all match](evolutions/covered-outer-joins.md) | optimizer rule, catalog | `planner/covered-outer-joins` | prototype in rc20 | `streaming_reduce_covered_outer_joins`, `batch_reduce_covered_outer_joins` (false: new catalog fact; once recorded, `ALTER MATERIALIZED VIEW .. AS` is refused on a view that other objects read) |
| [Restricting the optional side of a left join](evolutions/restrict-optional-side.md) | optimizer rule, estimates at creation | `planner/restrict-optional-join-side` | prototype in rc20 | `streaming_restrict_optional_side` (false: a trade decided on an estimated selectivity, frozen with the plan), `streaming_restrict_optional_side_max_selectivity_percent` (10), `selectivity_probe_max_rows` (5000000), `selectivity_probe_timeout_ms` (2000) |
| [Scans of the same table shared in one job](evolutions/share-table-scans.md) | optimizer rule | `planner/share-table-scans` | prototype in rc20 | `streaming_share_table_scans` (false: one backfill instead of one per scan, for one more fragment per shared table), `streaming_share_table_scans_min_mb` (100: only tables stored on at least that many megabytes) |
| [Reduced stream key of materialized views](evolutions/stream-key-reduction.md) | optimizer rule, catalog | `planner/stream-key-reduction` | prototype | `streaming_reduce_stream_key` (true: never a wider key, never more columns, never one more exchange), `streaming_reduce_stream_key_with_exchange` (false: one more exchange for a narrower key) |
| [Stream key of a join whose side is read by a constant key](evolutions/join-stream-key-constants.md) | optimizer rule | `planner/join-stream-key-constant-side` | prototype | `streaming_reduce_join_stream_key` (true: same message classes, only removes key columns) |
| [Union inputs shuffled once by a key outside the stream key](evolutions/distributed-union-widen-key.md) | optimizer rule | `planner/streaming-distributed-union-widen-key` | prototype | `streaming_distributed_union_widen_key` (true: one exchange and one fragment fewer per union, nothing added) |
| [Correlated aggregating subquery on expressions of the outer row](evolutions/subquery-agg-left-join.md) | optimizer rule | `planner/subquery-agg-left-join` | prototype in rc20 | `streaming_subquery_agg_left_join` (true), `batch_subquery_agg_left_join` (false) |
| [Join inputs narrowed to the jsonb fields read above](evolutions/narrow-join-inputs.md) | optimizer rule | `planner/narrow-join-inputs` | prototype in rc20, on by default in rc21 | `streaming_narrow_join_inputs` (true since rc21) |
| [Transitive predicates](../dev/src/design/streaming-plan-reduction.md) (design note, section "Transitive predicates and implied equalities") | optimizer rule | `planner/transitive-predicates` | prototype in rc14, infallibility guard in rc19 | `streaming_transitive_predicates`, `batch_transitive_predicates` (true since rc19) |
| [State reads of new hash aggregation groups](evolutions/hash-agg-new-group-state-reads.md) | engine | `fork/hash-agg-new-group-state-reads` | prototype in rc15 | none |
| [Cross joins with a small side copied to every actor or task](evolutions/broadcast-small-join-side.md) | optimizer rule | `planner/broadcast-small-join-side-and-cross-joins` | prototype in rc17, extended in rc18 (constant correlations, facts through `ProjectSet`) | `streaming_allow_cross_join` (true since rc19), `streaming_broadcast_small_join_side` (false), `streaming_broadcast_small_join_side_max_proven_rows` (10), `streaming_broadcast_small_join_side_max_estimated_rows` (0), `batch_broadcast_cross_join_max_proven_rows` (10), `batch_broadcast_cross_join_max_bytes` (8 MiB) |
| [Fewer fragments in sinks: `EXISTS` gates as dynamic filters, no shuffle by a function of the key](evolutions/sink-fragment-reduction.md) | optimizer rule | `planner/sink-fragment-reduction` | prototype in rc21 | `streaming_exists_gate_dynamic_filter` (false), `streaming_sink_derived_key_shard` (false: only removes an exchange, candidate for the defaults once validated) |
| [Rules in progress](evolutions/in-progress-rules.md) (limit-distinct, null-safe equality, `EXISTS` simplification, outer join reduction) | optimizer rule | none published | in progress | not defined |

### Key reductions on by default

On by default since the release candidate that follows rc18 (the argument for each is in the table
below and in section 14 of `docs/dev/src/design/streaming-stream-key-reduction.md`):
`streaming_distributed_union_widen_key`, `streaming_reduce_join_stream_key`,
`streaming_reduce_stream_key`, `streaming_full_outer_join_keys`, `batch_full_outer_join_keys`,
`streaming_expand_branch_keys`, `batch_expand_branch_keys`. Left off:
`streaming_reduce_stream_key_with_exchange` (a trade-off) and `*_mv_functional_dependencies`
(facts recorded for a view are not refreshed downstream when its query is replaced). As for every
default, they only reach a new cluster.

## Known divergences

Behaviours of upstream that differ between streaming and batch, found by the tests of the fork and
not fixed, are described in [`divergences/`](divergences/):

- [A streaming full outer join drops the rows whose stream key is all `NULL`](divergences/streaming-full-outer-join-null-keys.md).

## Validation

The plan-reduction rules were validated on a validation set taken from a real production codebase:

- **batch**: about a thousand data quality tests (dbt data tests) over non-materialized views;
- **streaming**: several hundred materialized views and sinks.

The figures below compare the plans with every rc20 optimizer rule on against every rule off (the
upstream planner). They are **planner-level counts**
(operators in the plans), not run times. Six rules that trade one cost for another stay off in both
modes (table scan sharing, stream key reduction through an exchange, the materialized view
distribution guard, the two broadcast rules, the exact `NOT IN`). Cross joins are allowed in both
modes, since the upstream planner refuses a few views otherwise; this changes no other plan.

| Operators in the plans | Batch (data quality tests) | Streaming (materialized views and sinks) |
|---|---|---|
| All operators | -27% | -2% |
| Joins | -49% | -8% |
| Aggregations | -44% | -9% |
| Scans | -29% | -12% |
| Exchanges | -40% | -10% |
| Gathers of a whole input into one task (`Exchange Single`) | -48% | 0% |
| Sorts and over windows | -90% | 0% |

In a streaming job, a sub-plan shared by several readers is counted once (`EXPLAIN` prints it again
under every reader; those copies are not counted). Batch plans have no shared sub-plans. The rules
add shared sub-plans: about +75% of `Share` operators in the streaming jobs.

Rule-specific figures are in the files of the rules concerned
([narrow value aggregates](evolutions/narrow-value-aggregates.md),
[distributed union](evolutions/distributed-union.md), [shared sub-plan spool](evolutions/batch-spool.md)).
Every rule is written as a general algebraic rewrite with its own correctness argument; the
validation set only serves to find candidate patterns and measure gains. Each rule also has
synthetic differential end-to-end tests (every query run with and without its variable, results
compared as multisets after rounds of inserts, updates and deletes).

## Corrections

Fixes of upstream code are not evolutions and are documented in [`corrections/`](corrections/),
one file per fix. The fix branches are:

| Branch | Subject (from its commit) | In `integration/v3.1.2` |
|---|---|---|
| `fork/fix-snapshot-backfill` | snapshot backfill deadlock, scan stream key, `now()` epoch | yes |
| `fork/fix-batch-hash-agg-spill` | spill of the batch hash aggregation | yes |
| `fork/optimizer` | first/last value pruning, empty group key, empty relations in batch | yes |
| `fork/fix-last-seen-value-null` | `internal_last_seen_value` and `NULL` inputs | yes |
| `fork/fix-webhook-unready-worker` | webhook request during recovery answers 503 | yes |
| `fork/cdc-backfill-collation-safe-order` | Postgres CDC backfill of text keys in a non-byte collation (backport of the upstream key ordering checks) | no (candidate) |

Fixes made inside the plan-reduction line (for example the column pruning of set operations shipped
in rc6) are documented there too.
