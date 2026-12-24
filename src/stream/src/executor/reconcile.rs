// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Reconciliation of a high cut when a view is altered in place.
//!
//! See `docs/fork/alter-view-in-place.md`, sections 6.2 and 7. The executor sits on the edge of
//! a high cut. When its actor is newly added (the switch barrier `B`), it reads two stored
//! copies of the flow at the committed snapshot `B.prev`:
//!
//! - the old copy (the table that stored the flow before the alteration: MV table, join side,
//!   agg result...),
//! - the new copy (the staging table written by the shadow),
//!
//! and merges them vnode by vnode, in primary key order, emitting the changelog that turns the
//! old copy into the new one. Only then does it read its live input, which it passes through.
//!
//! # Changelog convention
//!
//! For each primary key, compared on the projected output columns:
//!
//! | old copy | new copy | emitted |
//! |---|---|---|
//! | absent | present | `Insert(new)` |
//! | present | absent | `Delete(old)` |
//! | present | present, different | `UpdateDelete(old)`, `UpdateInsert(new)`, in the same chunk |
//! | present | present, identical | nothing |
//!
//! A key present on both sides never produces a `Delete` + `Insert` pair. "Identical" means
//! the same value encoding of the projected output row, which is stricter than datum equality
//! (for example `1.0` and `1.00` decimals, or `0.0` and `-0.0` floats, differ). A stricter test
//! may only emit a harmless extra update, never miss a visible change.
//!
//! # Recomputed copies
//!
//! The edge into a sink whose job stores nothing has no old copy. When only projections and
//! filters separate the sink from its upstream table, both versions are computed instead
//! ([`Recompute`]): the upstream table is scanned at `B.prev`, which is exactly what the
//! replaced fragments had consumed, and the old and the new expressions are evaluated on each
//! row. The table above applies with "absent" meaning "filtered out". The live input holds the
//! changes of the table since `B`, so none is lost nor counted twice.
//!
//! # Memory
//!
//! Vnodes are merged one after the other. For each vnode, the merge holds two storage
//! iterators, the current row of each side with its encoded key, and one chunk builder of at
//! most `chunk_size + 1` rows (an update pair is never split). Emitted chunks go through the
//! permit-based channel to the consumer, so a slow consumer applies backpressure to the merge.
//! Nothing proportional to the table or to the diff is kept in memory.

use std::cmp::Ordering;

use anyhow::anyhow;
use futures::TryStreamExt;
use risingwave_common::array::DataChunk;
use risingwave_common::array::stream_record::Record;
use risingwave_common::hash::VnodeBitmapExt;
use risingwave_common::row::RowExt;
use risingwave_common::util::chunk_coalesce::DataChunkBuilder;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_expr::expr::NonStrictExpression;
use risingwave_hummock_sdk::HummockReadEpoch;
use risingwave_storage::store::PrefetchOptions;
use risingwave_storage::table::batch_table::BatchTable;

use crate::executor::prelude::*;

/// One side of the reconciliation: a stored copy of the flow.
pub struct ReconcileSide<S: StateStore> {
    /// The table holding the copy. Its output columns must include the primary key.
    table: BatchTable<S>,
    /// Positions, in the rows read from `table`, of the columns emitted by the executor.
    output_indices: Vec<usize>,
    /// Positions, in the rows read from `table`, of the primary key columns.
    pk_in_output_indices: Vec<usize>,
    /// Types to convert the emitted values to (lossless widenings), for the old copy of a
    /// rewiring whose read columns widen. `None`: emitted as read.
    widen_to: Option<Vec<DataType>>,
}

impl<S: StateStore> ReconcileSide<S> {
    pub fn new(table: BatchTable<S>, output_indices: Vec<usize>) -> StreamResult<Self> {
        let pk_in_output_indices = table.pk_in_output_indices().ok_or_else(|| {
            anyhow!(
                "reconcile: the columns read from table {} must include its primary key",
                table.table_id()
            )
        })?;
        let read_len = table.schema().len();
        if let Some(&bad) = output_indices.iter().find(|&&i| i >= read_len) {
            return Err(anyhow!(
                "reconcile: output index {bad} out of range for table {} ({read_len} columns read)",
                table.table_id()
            )
            .into());
        }
        Ok(Self {
            table,
            output_indices,
            pk_in_output_indices,
            widen_to: None,
        })
    }

    fn output_data_types(&self) -> Vec<DataType> {
        if let Some(types) = &self.widen_to {
            return types.clone();
        }
        let types = self.table.schema().data_types();
        self.output_indices
            .iter()
            .map(|&i| types[i].clone())
            .collect()
    }

    /// Makes the side emit its values converted to `types`, each the type it reads or a lossless
    /// widening of it.
    fn widen_to(&mut self, types: Vec<DataType>) -> StreamResult<()> {
        let read = self.output_data_types();
        if read.len() != types.len()
            || read.iter().zip_eq_fast(&types).any(|(from, to)| {
                from != to && !risingwave_common::util::widening::is_exact_widening(from, to)
            })
        {
            return Err(anyhow!(
                "reconcile: types {read:?} of table {} do not widen losslessly to {types:?}",
                self.table.table_id()
            )
            .into());
        }
        self.widen_to = Some(types);
        Ok(())
    }

    /// The emitted columns of `row`, read from the table, converted if needed.
    fn emitted(&self, row: OwnedRow) -> StreamExecutorResult<OwnedRow> {
        let projected = row.project(&self.output_indices).into_owned_row();
        let Some(types) = &self.widen_to else {
            return Ok(projected);
        };
        let datums = projected
            .into_inner()
            .into_vec()
            .into_iter()
            .zip_eq_fast(types)
            .zip_eq_fast(&self.output_indices)
            .map(|((datum, to), &i)| {
                // Only the widened columns are converted: the others have any type.
                if self.table.schema().fields()[i].data_type == *to {
                    return Ok(datum);
                }
                risingwave_common::util::widening::widen_datum(datum, to).ok_or_else(|| {
                    StreamExecutorError::from(anyhow!(
                        "reconcile: a value of table {} does not convert to {to}",
                        self.table.table_id()
                    ))
                })
            })
            .collect::<StreamExecutorResult<Vec<_>>>()?;
        Ok(OwnedRow::new(datums))
    }

    /// Reads the next row of `stream` and writes its memcomparable primary key into `key`.
    async fn next_row(
        &self,
        stream: &mut (impl Stream<Item = risingwave_storage::error::StorageResult<OwnedRow>> + Unpin),
        key: &mut Vec<u8>,
    ) -> StreamExecutorResult<Option<OwnedRow>> {
        let row = stream.try_next().await?;
        if let Some(row) = &row {
            key.clear();
            row.project(&self.pk_in_output_indices)
                .memcmp_serialize_into(self.table.pk_serializer(), &mut *key);
        }
        Ok(row)
    }
}

/// Counters of the emitted changelog, for logging and tests.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileStats {
    pub inserts: u64,
    pub deletes: u64,
    pub updates: u64,
    pub unchanged: u64,
}

/// See the module documentation.
pub struct ReconcileExecutor<S: StateStore> {
    actor_ctx: ActorContextRef,
    input: Executor,
    versions: Versions<S>,
    chunk_size: usize,
    output_data_types: Vec<DataType>,
    merge_at_first_barrier: bool,
}

/// Where the old and the new version of the flow come from.
enum Versions<S: StateStore> {
    Stored {
        old_copy: ReconcileSide<S>,
        new_copy: ReconcileSide<S>,
    },
    Recomputed(Recompute<S>),
}

/// An operator between the scan of the upstream table and the edge.
pub enum RecomputeStep {
    Filter(NonStrictExpression),
    Project(Vec<NonStrictExpression>),
}

/// One version of the flow, as a function of the rows of the upstream table.
pub struct RecomputeChain {
    /// Positions, in the rows read from the table, of the output of the scan.
    pub scan_output_indices: Vec<usize>,
    pub steps: Vec<RecomputeStep>,
}

impl RecomputeChain {
    /// The version of each row of `rows`, invisible when a filter drops it. The rows keep their
    /// positions.
    async fn eval(&self, rows: &DataChunk) -> StreamExecutorResult<DataChunk> {
        let mut chunk = rows.project(&self.scan_output_indices);
        for step in &self.steps {
            chunk = match step {
                RecomputeStep::Filter(condition) => {
                    let result = condition.eval_infallible(&chunk).await;
                    let visibility = chunk.visibility() & &result.as_bool().to_bitmap();
                    chunk.with_visibility(visibility)
                }
                RecomputeStep::Project(exprs) => {
                    let mut columns = Vec::with_capacity(exprs.len());
                    for expr in exprs {
                        columns.push(expr.eval_infallible(&chunk).await);
                    }
                    DataChunk::new(columns, chunk.visibility().clone())
                }
            };
        }
        Ok(chunk)
    }
}

/// Both versions of the flow, computed from one table.
pub struct Recompute<S: StateStore> {
    pub table: BatchTable<S>,
    pub old_chain: RecomputeChain,
    pub new_chain: RecomputeChain,
}

impl<S: StateStore> ReconcileExecutor<S> {
    /// Checks that both copies can be merged and that their output matches the live input.
    pub fn new(
        actor_ctx: ActorContextRef,
        input: Executor,
        mut old_copy: ReconcileSide<S>,
        new_copy: ReconcileSide<S>,
        chunk_size: usize,
        merge_at_first_barrier: bool,
        widen_old_copy: bool,
    ) -> StreamResult<Self> {
        if widen_old_copy {
            old_copy.widen_to(new_copy.output_data_types())?;
        }
        let old_pk = old_copy.table.pk_serializer();
        let new_pk = new_copy.table.pk_serializer();
        if old_pk.get_data_types() != new_pk.get_data_types()
            || old_pk.get_order_types() != new_pk.get_order_types()
        {
            return Err(anyhow!(
                "reconcile: tables {} and {} have different primary keys",
                old_copy.table.table_id(),
                new_copy.table.table_id()
            )
            .into());
        }
        if old_copy.table.vnodes() != new_copy.table.vnodes() {
            return Err(anyhow!(
                "reconcile: tables {} and {} are read on different vnodes",
                old_copy.table.table_id(),
                new_copy.table.table_id()
            )
            .into());
        }
        let output_data_types = old_copy.output_data_types();
        if output_data_types != new_copy.output_data_types() {
            return Err(anyhow!(
                "reconcile: old output types {:?} differ from new output types {:?}",
                output_data_types,
                new_copy.output_data_types()
            )
            .into());
        }
        if output_data_types != input.schema().data_types() {
            return Err(anyhow!(
                "reconcile: output types {:?} differ from input types {:?}",
                output_data_types,
                input.schema().data_types()
            )
            .into());
        }
        Ok(Self {
            actor_ctx,
            input,
            versions: Versions::Stored { old_copy, new_copy },
            chunk_size: chunk_size.max(1),
            output_data_types,
            merge_at_first_barrier,
        })
    }

    /// Both versions are computed from an upstream table instead of being read. The output types
    /// are those of the live input.
    pub fn new_recompute(
        actor_ctx: ActorContextRef,
        input: Executor,
        recompute: Recompute<S>,
        chunk_size: usize,
        merge_at_first_barrier: bool,
    ) -> StreamResult<Self> {
        let read_types = recompute.table.schema().data_types();
        let output_data_types = input.schema().data_types();
        for (version, chain) in [("old", &recompute.old_chain), ("new", &recompute.new_chain)] {
            let mut types = vec![];
            for &i in &chain.scan_output_indices {
                types.push(read_types.get(i).cloned().ok_or_else(|| {
                    anyhow!(
                        "reconcile: the {version} version reads column {i} of table {}, which has \
                         {} columns read",
                        recompute.table.table_id(),
                        read_types.len()
                    )
                })?);
            }
            for step in &chain.steps {
                if let RecomputeStep::Project(exprs) = step {
                    types = exprs.iter().map(|e| e.return_type()).collect();
                }
            }
            if types != output_data_types {
                return Err(anyhow!(
                    "reconcile: types {types:?} of the {version} version differ from input types \
                     {output_data_types:?}"
                )
                .into());
            }
        }
        Ok(Self {
            actor_ctx,
            input,
            versions: Versions::Recomputed(recompute),
            chunk_size: chunk_size.max(1),
            output_data_types,
            merge_at_first_barrier,
        })
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn execute_inner(self) {
        let Self {
            actor_ctx,
            input,
            versions,
            chunk_size,
            output_data_types,
            merge_at_first_barrier,
        } = self;
        let mut input = input.execute();

        let first_barrier = expect_first_barrier(&mut input).await?;
        // The merge runs only when the actor is created by the switch. After a recovery the
        // switch is either committed (the changelog was absorbed) or rolled back (this actor
        // does not exist any more), so a restarted actor only passes its input through.
        // The in-place switch creates the actor with an update mutation instead of an add
        // mutation and sets `merge_at_first_barrier`: the meta never persists such a node, so
        // a recovery never rebuilds it.
        let newly_added = merge_at_first_barrier || first_barrier.is_newly_added(actor_ctx.id);
        let mut paused = first_barrier.is_pause_on_startup();
        let mut snapshot_barrier = (first_barrier.epoch, first_barrier.is_checkpoint());
        yield Message::Barrier(first_barrier);

        if newly_added {
            // Nothing may be emitted while the stream is paused. The input does not carry data
            // either, so the stored copies do not change and the merge reads the snapshot
            // before the resume barrier instead.
            let mut held_watermarks = vec![];
            while paused {
                match input.next().await.transpose()? {
                    Some(Message::Barrier(barrier)) => {
                        if barrier.is_resume() {
                            paused = false;
                            snapshot_barrier = (barrier.epoch, barrier.is_checkpoint());
                        }
                        yield Message::Barrier(barrier);
                    }
                    Some(Message::Watermark(watermark)) => held_watermarks.push(watermark),
                    Some(Message::Chunk(_)) => {
                        return Err(anyhow!(
                            "reconcile: received a chunk while paused, before the merge"
                        )
                        .into());
                    }
                    None => return Ok(()),
                }
            }

            let (epoch, is_checkpoint) = snapshot_barrier;
            // Reading at `epoch.prev` waits for its commit, which needs a checkpoint barrier
            // that this executor already let through. Otherwise the wait would never end.
            if !is_checkpoint {
                return Err(anyhow!(
                    "reconcile: the switch barrier {epoch:?} must be a checkpoint"
                )
                .into());
            }

            let rebuild_interval = actor_ctx.config.developer.snapshot_iter_rebuild_interval();
            let mut stats = ReconcileStats::default();
            let snapshot = HummockReadEpoch::Committed(epoch.prev);
            let (old_table_id, new_table_id) = match &versions {
                Versions::Stored { old_copy, new_copy } => {
                    #[for_await]
                    for chunk in reconcile_changelog(
                        old_copy,
                        new_copy,
                        snapshot,
                        chunk_size,
                        output_data_types,
                        rebuild_interval,
                        &mut stats,
                    ) {
                        yield Message::Chunk(chunk?);
                    }
                    (old_copy.table.table_id(), new_copy.table.table_id())
                }
                Versions::Recomputed(recompute) => {
                    #[for_await]
                    for chunk in recompute_changelog(
                        recompute,
                        snapshot,
                        chunk_size,
                        output_data_types,
                        rebuild_interval,
                        &mut stats,
                    ) {
                        yield Message::Chunk(chunk?);
                    }
                    (recompute.table.table_id(), recompute.table.table_id())
                }
            };
            tracing::info!(
                actor_id = %actor_ctx.id,
                %old_table_id,
                %new_table_id,
                snapshot_epoch = epoch.prev,
                ?stats,
                "reconcile: merge finished"
            );

            for watermark in held_watermarks {
                yield Message::Watermark(watermark);
            }

            // Test hook of the simulation tests that kill a node between the two barriers of a
            // switch-over: the changelog is emitted and the switch barrier can be committed,
            // but the barrier that ends the switch-over waits here.
            test_pause_at("alter_in_place_reconcile_after_merge").await;
        }

        // Live input, read only after the merge.
        #[for_await]
        for msg in input {
            yield msg?;
        }
    }
}

/// Test hook of the simulation tests that kill a node during a switch-over: pauses at the fail
/// point `name` for the number of milliseconds it returns, after evaluating the fail point
/// `<name>_hit`, which tells the test that the pause has begun. A no-op unless the `failpoints`
/// feature of `fail` is enabled.
#[allow(unused_variables)]
async fn test_pause_at(name: &str) {
    fn pause_ms(name: &str) -> Option<u64> {
        fail::fail_point!(name, |ms: Option<String>| ms
            .and_then(|ms| ms.parse::<u64>().ok()));
        None
    }
    if let Some(ms) = pause_ms(name) {
        tracing::warn!(
            fail_point = name,
            ms,
            "reconcile: paused at a test fail point"
        );
        let hit = format!("{name}_hit");
        fail::fail_point!(hit.as_str());
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
    }
}

impl<S: StateStore> Execute for ReconcileExecutor<S> {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        self.execute_inner().boxed()
    }
}

/// Whether two projected rows are identical: same value encoding.
fn identical_rows(
    old: impl Row,
    new: impl Row,
    old_buf: &mut Vec<u8>,
    new_buf: &mut Vec<u8>,
) -> bool {
    old_buf.clear();
    new_buf.clear();
    old.value_serialize_into(&mut *old_buf);
    new.value_serialize_into(&mut *new_buf);
    old_buf == new_buf
}

/// Merges both copies at `epoch`, vnode by vnode, and yields the changelog in chunks of at most
/// `chunk_size + 1` rows. See the module documentation for the convention.
#[try_stream(ok = StreamChunk, error = StreamExecutorError)]
async fn reconcile_changelog<'a, S: StateStore>(
    old_copy: &'a ReconcileSide<S>,
    new_copy: &'a ReconcileSide<S>,
    epoch: HummockReadEpoch,
    chunk_size: usize,
    output_data_types: Vec<DataType>,
    rebuild_interval: std::time::Duration,
    stats: &'a mut ReconcileStats,
) {
    let mut builder = StreamChunkBuilder::new(chunk_size, output_data_types);
    let (mut old_key, mut new_key) = (Vec::new(), Vec::new());
    let (mut old_buf, mut new_buf) = (Vec::new(), Vec::new());

    for vnode in old_copy.table.vnodes().iter_vnodes() {
        let old_stream = old_copy
            .table
            .batch_iter_vnode(
                epoch,
                None,
                vnode,
                PrefetchOptions::prefetch_for_large_range_scan(),
                rebuild_interval,
            )
            .await?;
        let new_stream = new_copy
            .table
            .batch_iter_vnode(
                epoch,
                None,
                vnode,
                PrefetchOptions::prefetch_for_large_range_scan(),
                rebuild_interval,
            )
            .await?;
        pin_mut!(old_stream, new_stream);

        let mut old_row = old_copy.next_row(&mut old_stream, &mut old_key).await?;
        let mut new_row = new_copy.next_row(&mut new_stream, &mut new_key).await?;
        loop {
            let ordering = match (&old_row, &new_row) {
                (None, None) => break,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), Some(_)) => old_key.cmp(&new_key),
            };
            let record = match ordering {
                Ordering::Less => {
                    let old = old_row.take().unwrap();
                    old_row = old_copy.next_row(&mut old_stream, &mut old_key).await?;
                    stats.deletes += 1;
                    Some(Record::Delete {
                        old_row: old_copy.emitted(old)?,
                    })
                }
                Ordering::Greater => {
                    let new = new_row.take().unwrap();
                    new_row = new_copy.next_row(&mut new_stream, &mut new_key).await?;
                    stats.inserts += 1;
                    Some(Record::Insert {
                        new_row: new_copy.emitted(new)?,
                    })
                }
                Ordering::Equal => {
                    let old = old_row.take().unwrap();
                    let new = new_row.take().unwrap();
                    old_row = old_copy.next_row(&mut old_stream, &mut old_key).await?;
                    new_row = new_copy.next_row(&mut new_stream, &mut new_key).await?;
                    let old = old_copy.emitted(old)?;
                    let new = new_copy.emitted(new)?;
                    if identical_rows(&old, &new, &mut old_buf, &mut new_buf) {
                        stats.unchanged += 1;
                        None
                    } else {
                        stats.updates += 1;
                        Some(Record::Update {
                            old_row: old,
                            new_row: new,
                        })
                    }
                }
            };
            if let Some(record) = record
                && let Some(chunk) = builder.append_record(record)
            {
                yield chunk;
            }
        }
    }
    if let Some(chunk) = builder.take() {
        yield chunk;
    }
}

/// Scans the upstream table at `epoch`, computes both versions of each row, and yields the
/// changelog in chunks of at most `chunk_size + 1` rows. Holds at most `chunk_size` rows of the
/// table with both versions of them.
#[try_stream(ok = StreamChunk, error = StreamExecutorError)]
async fn recompute_changelog<'a, S: StateStore>(
    recompute: &'a Recompute<S>,
    epoch: HummockReadEpoch,
    chunk_size: usize,
    output_data_types: Vec<DataType>,
    rebuild_interval: std::time::Duration,
    stats: &'a mut ReconcileStats,
) {
    let table = &recompute.table;
    let mut builder = StreamChunkBuilder::new(chunk_size, output_data_types);
    let mut rows = DataChunkBuilder::new(table.schema().data_types(), chunk_size);
    let (mut old_buf, mut new_buf) = (Vec::new(), Vec::new());

    for vnode in table.vnodes().iter_vnodes() {
        let stream = table
            .batch_iter_vnode(
                epoch,
                None,
                vnode,
                PrefetchOptions::prefetch_for_large_range_scan(),
                rebuild_interval,
            )
            .await?;
        pin_mut!(stream);
        loop {
            let row = stream.try_next().await?;
            let end_of_vnode = row.is_none();
            let batch = match row {
                Some(row) => rows.append_one_row(row),
                // No row waits for the next vnode: its iterator may take long to open.
                None => rows.consume_all(),
            };
            if let Some(batch) = batch {
                let old = recompute.old_chain.eval(&batch).await?;
                let new = recompute.new_chain.eval(&batch).await?;
                for i in 0..batch.capacity() {
                    let (old_row, old_visible) = old.row_at(i);
                    let (new_row, new_visible) = new.row_at(i);
                    let record = match (old_visible, new_visible) {
                        (false, false) => None,
                        (true, false) => {
                            stats.deletes += 1;
                            Some(Record::Delete { old_row })
                        }
                        (false, true) => {
                            stats.inserts += 1;
                            Some(Record::Insert { new_row })
                        }
                        (true, true)
                            if identical_rows(old_row, new_row, &mut old_buf, &mut new_buf) =>
                        {
                            stats.unchanged += 1;
                            None
                        }
                        (true, true) => {
                            stats.updates += 1;
                            Some(Record::Update { old_row, new_row })
                        }
                    };
                    if let Some(record) = record
                        && let Some(chunk) = builder.append_record(record)
                    {
                        yield chunk;
                    }
                }
            }
            if end_of_vnode {
                break;
            }
        }
    }
    if let Some(chunk) = builder.take() {
        yield chunk;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::str::FromStr;

    use itertools::Itertools;
    use rand::rngs::SmallRng;
    use rand::seq::SliceRandom;
    use rand::{Rng, SeedableRng};
    use risingwave_common::array::Op;
    use risingwave_common::array::stream_chunk::StreamChunkTestExt;
    use risingwave_common::bitmap::Bitmap;
    use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, TableId};
    use risingwave_common::types::{Decimal, F64};
    use risingwave_common::util::epoch::{EpochPair, test_epoch};
    use risingwave_common::util::sort_util::OrderType;
    use risingwave_expr::expr::build_from_pretty;
    use risingwave_pb::catalog::PbTable;
    use risingwave_pb::common::PbColumnOrder;
    use risingwave_pb::plan_common::{ColumnCatalog, StorageTableDesc};
    use risingwave_storage::memory::MemoryStateStore;

    use super::*;
    use crate::executor::test_utils::{MessageSender, MockSource, StreamExecutorTestExt};
    use crate::executor::{AddMutation, Barrier, Mutation};

    const ACTOR_ID: u32 = 7;

    /// A table used as one copy of the flow.
    struct TestTable {
        pb: PbTable,
        desc: StorageTableDesc,
        vnodes: Option<Arc<Bitmap>>,
    }

    impl TestTable {
        /// `columns` are `(column id, type)` in physical order, `pk` are physical positions.
        /// With more than one vnode, the first pk column is the distribution key.
        fn new(
            table_id: u32,
            columns: &[(i32, DataType)],
            pk: &[(usize, OrderType)],
            vnode_count: usize,
        ) -> Self {
            let column_descs = columns
                .iter()
                .map(|(id, ty)| ColumnDesc::unnamed(ColumnId::new(*id), ty.clone()))
                .collect_vec();
            let pb_pk = pk
                .iter()
                .map(|(idx, order)| PbColumnOrder {
                    column_index: *idx as _,
                    order_type: Some(order.to_protobuf()),
                })
                .collect_vec();
            let distribution_key = if vnode_count > 1 {
                vec![pk[0].0 as i32]
            } else {
                vec![]
            };
            let pb = PbTable {
                id: TableId::new(table_id),
                columns: column_descs
                    .iter()
                    .map(|c| ColumnCatalog {
                        column_desc: Some(c.to_protobuf()),
                        is_hidden: false,
                    })
                    .collect(),
                pk: pb_pk.clone(),
                value_indices: (0..columns.len() as i32).collect(),
                distribution_key,
                maybe_vnode_count: Some(vnode_count as u32),
                ..Default::default()
            };
            let desc = StorageTableDesc {
                table_id: TableId::new(table_id),
                columns: column_descs.iter().map(|c| c.to_protobuf()).collect(),
                pk: pb_pk,
                dist_key_in_pk_indices: if vnode_count > 1 { vec![0] } else { vec![] },
                value_indices: (0..columns.len() as u32).collect(),
                maybe_vnode_count: Some(vnode_count as u32),
                ..Default::default()
            };
            let vnodes = (vnode_count > 1).then(|| Arc::new(Bitmap::ones(vnode_count)));
            Self { pb, desc, vnodes }
        }

        /// Writes rows in the epoch `epoch` and commits it.
        async fn write(
            &self,
            store: &MemoryStateStore,
            epoch: u64,
            inserts: &[OwnedRow],
            deletes: &[OwnedRow],
        ) {
            let mut state =
                StateTable::from_table_catalog(&self.pb, store.clone(), self.vnodes.clone()).await;
            state
                .init_epoch(EpochPair::new_test_epoch(epoch))
                .await
                .unwrap();
            for row in inserts {
                state.insert(row);
            }
            for row in deletes {
                state.delete(row);
            }
            let mut next = EpochPair::new_test_epoch(epoch);
            next.inc_for_test();
            state.commit_for_test(next).await.unwrap();
        }

        fn side(
            &self,
            store: &MemoryStateStore,
            read_column_ids: &[i32],
            output_indices: &[usize],
        ) -> ReconcileSide<MemoryStateStore> {
            let table = BatchTable::new_partial(
                store.clone(),
                read_column_ids
                    .iter()
                    .map(|&id| ColumnId::new(id))
                    .collect(),
                self.vnodes.clone(),
                &self.desc,
            );
            ReconcileSide::new(table, output_indices.to_vec()).unwrap()
        }
    }

    fn switch_barrier(epoch: u64, pause: bool) -> Barrier {
        Barrier::new_test_barrier(epoch).with_mutation(Mutation::Add(AddMutation {
            added_actors: maplit::hashset! {ACTOR_ID.into()},
            pause,
            ..Default::default()
        }))
    }

    fn new_executor(
        old_copy: ReconcileSide<MemoryStateStore>,
        new_copy: ReconcileSide<MemoryStateStore>,
        chunk_size: usize,
    ) -> (MessageSender, BoxedMessageStream) {
        new_executor_with_flag(old_copy, new_copy, chunk_size, false)
    }

    fn new_executor_with_flag(
        old_copy: ReconcileSide<MemoryStateStore>,
        new_copy: ReconcileSide<MemoryStateStore>,
        chunk_size: usize,
        merge_at_first_barrier: bool,
    ) -> (MessageSender, BoxedMessageStream) {
        let types = old_copy.output_data_types();
        let (tx, source) = MockSource::channel();
        let schema = Schema::new(types.into_iter().map(Field::unnamed).collect());
        let input = source.into_executor(schema, vec![]);
        let executor = ReconcileExecutor::new(
            ActorContext::for_test(ACTOR_ID),
            input,
            old_copy,
            new_copy,
            chunk_size,
            merge_at_first_barrier,
            false,
        )
        .unwrap();
        (tx, Box::new(executor).execute())
    }

    /// Collects the messages up to and including the barrier of epoch `last_epoch`.
    async fn collect_until(stream: &mut BoxedMessageStream, last_epoch: u64) -> Vec<Message> {
        let mut messages = vec![];
        loop {
            let msg = stream.next().await.unwrap().unwrap();
            let done = matches!(&msg, Message::Barrier(b) if b.epoch.curr == last_epoch);
            messages.push(msg);
            if done {
                return messages;
            }
        }
    }

    /// The chunks between the first barrier and the next message that is not a chunk.
    fn diff_chunks(messages: &[Message]) -> Vec<StreamChunk> {
        assert!(matches!(messages[0], Message::Barrier(_)));
        messages[1..]
            .iter()
            .map_while(|m| match m {
                Message::Chunk(chunk) => Some(chunk.clone()),
                _ => None,
            })
            .collect()
    }

    /// Checks the shape of the emitted chunks and returns their records.
    fn records(chunks: &[StreamChunk], chunk_size: usize) -> Vec<Record<OwnedRow>> {
        let mut records = vec![];
        for chunk in chunks {
            assert!(chunk.cardinality() > 0);
            assert!(
                chunk.capacity() <= chunk_size + 1,
                "chunk of {} rows for chunk size {chunk_size}",
                chunk.capacity()
            );
            assert_eq!(chunk.cardinality(), chunk.capacity(), "no invisible rows");
            // An update pair is never split across chunks.
            for record in chunk.records() {
                records.push(match record {
                    Record::Insert { new_row } => Record::Insert {
                        new_row: new_row.into_owned_row(),
                    },
                    Record::Delete { old_row } => Record::Delete {
                        old_row: old_row.into_owned_row(),
                    },
                    Record::Update { old_row, new_row } => Record::Update {
                        old_row: old_row.into_owned_row(),
                        new_row: new_row.into_owned_row(),
                    },
                });
            }
            let ops = chunk.ops();
            for (i, op) in ops.iter().enumerate() {
                match op {
                    Op::UpdateDelete => assert_eq!(ops.get(i + 1), Some(&Op::UpdateInsert)),
                    Op::UpdateInsert => assert_eq!(ops[i - 1], Op::UpdateDelete),
                    _ => {}
                }
            }
        }
        records
    }

    fn int(v: i32) -> Datum {
        Some(v.into())
    }

    fn text(v: &str) -> Datum {
        Some(v.to_owned().into())
    }

    fn row(datums: Vec<Datum>) -> OwnedRow {
        OwnedRow::new(datums)
    }

    /// Old and new tables with the layout `(k int, v varchar)`, pk `k`.
    fn kv_tables(vnode_count: usize) -> (TestTable, TestTable) {
        let columns = [(0, DataType::Int32), (1, DataType::Varchar)];
        let pk = [(0, OrderType::ascending())];
        (
            TestTable::new(1, &columns, &pk, vnode_count),
            TestTable::new(2, &columns, &pk, vnode_count),
        )
    }

    /// Runs the merge of `old_rows` and `new_rows` in `(k, v)` tables and returns its records.
    async fn run_kv(
        old_rows: &[(i32, &str)],
        new_rows: &[(i32, &str)],
        vnode_count: usize,
        chunk_size: usize,
    ) -> Vec<Record<OwnedRow>> {
        let store = MemoryStateStore::new();
        let (old_table, new_table) = kv_tables(vnode_count);
        let to_rows = |rows: &[(i32, &str)]| {
            rows.iter()
                .map(|(k, v)| row(vec![int(*k), text(v)]))
                .collect_vec()
        };
        old_table
            .write(&store, test_epoch(1), &to_rows(old_rows), &[])
            .await;
        new_table
            .write(&store, test_epoch(1), &to_rows(new_rows), &[])
            .await;
        let (tx, mut stream) = new_executor(
            old_table.side(&store, &[0, 1], &[0, 1]),
            new_table.side(&store, &[0, 1], &[0, 1]),
            chunk_size,
        );
        tx.send_barrier(switch_barrier(test_epoch(2), false));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        let messages = collect_until(&mut stream, test_epoch(3)).await;
        let chunks = diff_chunks(&messages);
        assert_eq!(messages.len(), chunks.len() + 2);
        records(&chunks, chunk_size)
    }

    /// `Record` has no `PartialEq`: records are compared through their debug output.
    fn debug(records: &[Record<OwnedRow>]) -> Vec<String> {
        records.iter().map(|r| format!("{r:?}")).collect_vec()
    }

    fn sorted_debug(records: &[Record<OwnedRow>]) -> Vec<String> {
        let mut out = debug(records);
        out.sort();
        out
    }

    fn ins(k: i32, v: &str) -> Record<OwnedRow> {
        Record::Insert {
            new_row: row(vec![int(k), text(v)]),
        }
    }

    fn del(k: i32, v: &str) -> Record<OwnedRow> {
        Record::Delete {
            old_row: row(vec![int(k), text(v)]),
        }
    }

    fn upd(k: i32, old: &str, new: &str) -> Record<OwnedRow> {
        Record::Update {
            old_row: row(vec![int(k), text(old)]),
            new_row: row(vec![int(k), text(new)]),
        }
    }

    #[tokio::test]
    async fn test_empty_old() {
        let records = run_kv(&[], &[(1, "a"), (2, "b")], 1, 16).await;
        assert_eq!(debug(&records), debug(&[ins(1, "a"), ins(2, "b")]));
    }

    #[tokio::test]
    async fn test_empty_new() {
        let records = run_kv(&[(1, "a"), (2, "b")], &[], 1, 16).await;
        assert_eq!(debug(&records), debug(&[del(1, "a"), del(2, "b")]));
    }

    #[tokio::test]
    async fn test_both_empty() {
        assert!(run_kv(&[], &[], 4, 16).await.is_empty());
    }

    #[tokio::test]
    async fn test_identical() {
        let rows = (0..50).map(|k| (k, "same")).collect_vec();
        assert!(run_kv(&rows, &rows, 4, 7).await.is_empty());
    }

    #[tokio::test]
    async fn test_disjoint() {
        let records = run_kv(&[(1, "a"), (3, "c")], &[(2, "b"), (4, "d")], 1, 16).await;
        // Singleton: the changelog follows the key order.
        assert_eq!(
            debug(&records),
            debug(&[del(1, "a"), ins(2, "b"), del(3, "c"), ins(4, "d")])
        );
    }

    #[tokio::test]
    async fn test_mixed() {
        let records = run_kv(
            &[(1, "a"), (2, "b"), (3, "c"), (5, "e")],
            &[(1, "a"), (2, "B"), (4, "d"), (5, "e")],
            1,
            16,
        )
        .await;
        assert_eq!(
            debug(&records),
            debug(&[upd(2, "b", "B"), del(3, "c"), ins(4, "d")])
        );
    }

    #[tokio::test]
    async fn test_multiple_vnodes() {
        let old_rows = (0..40).map(|k| (k, "old")).collect_vec();
        let new_rows = (20..60)
            .map(|k| (k, if k % 2 == 0 { "old" } else { "new" }))
            .collect_vec();
        let records = run_kv(&old_rows, &new_rows, 8, 5).await;
        let mut expected = vec![];
        expected.extend((0..20).map(|k| del(k, "old")));
        expected.extend(
            (20..40)
                .filter(|k| k % 2 == 1)
                .map(|k| upd(k, "old", "new")),
        );
        expected.extend((40..60).map(|k| ins(k, if k % 2 == 0 { "old" } else { "new" })));
        assert_eq!(sorted_debug(&records), sorted_debug(&expected));
    }

    #[tokio::test]
    async fn test_chunk_size_boundaries() {
        // Only updates: with an odd chunk size, an update pair straddles the size limit and the
        // chunk grows to `chunk_size + 1` instead of splitting the pair.
        let old_rows = (0..10).map(|k| (k, "a")).collect_vec();
        let new_rows = (0..10).map(|k| (k, "b")).collect_vec();
        for chunk_size in [1, 2, 3, 4, 19, 20, 21, 100] {
            let records = run_kv(&old_rows, &new_rows, 1, chunk_size).await;
            assert_eq!(
                debug(&records),
                debug(&(0..10).map(|k| upd(k, "a", "b")).collect_vec())
            );
        }
        // Exactly one full chunk, then one row more.
        for n in [4, 5] {
            let new_rows = (0..n).map(|k| (k, "x")).collect_vec();
            let records = run_kv(&[], &new_rows, 1, 4).await;
            assert_eq!(records.len(), n as usize);
        }
    }

    #[tokio::test]
    async fn test_reads_committed_snapshot_before_switch() {
        // Changes written in the switch epoch itself are not part of the snapshot `B.prev`.
        let store = MemoryStateStore::new();
        let (old_table, new_table) = kv_tables(4);
        old_table
            .write(&store, test_epoch(1), &[row(vec![int(1), text("a")])], &[])
            .await;
        new_table
            .write(&store, test_epoch(1), &[row(vec![int(1), text("b")])], &[])
            .await;
        old_table
            .write(
                &store,
                test_epoch(2),
                &[row(vec![int(2), text("later")])],
                &[row(vec![int(1), text("a")])],
            )
            .await;
        let (tx, mut stream) = new_executor(
            old_table.side(&store, &[0, 1], &[0, 1]),
            new_table.side(&store, &[0, 1], &[0, 1]),
            16,
        );
        tx.send_barrier(switch_barrier(test_epoch(2), false));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        let messages = collect_until(&mut stream, test_epoch(3)).await;
        assert_eq!(
            debug(&records(&diff_chunks(&messages), 16)),
            debug(&[upd(1, "a", "b")])
        );
    }

    #[tokio::test]
    async fn test_live_input_after_merge() {
        let store = MemoryStateStore::new();
        let (old_table, new_table) = kv_tables(4);
        let old_rows = (0..30).map(|k| row(vec![int(k), text("a")])).collect_vec();
        old_table.write(&store, test_epoch(1), &old_rows, &[]).await;
        new_table.write(&store, test_epoch(1), &[], &[]).await;
        let (mut tx, mut stream) = new_executor(
            old_table.side(&store, &[0, 1], &[0, 1]),
            new_table.side(&store, &[0, 1], &[0, 1]),
            4,
        );
        // The live chunk and the next barrier are already waiting when the merge starts.
        tx.send_barrier(switch_barrier(test_epoch(2), false));
        tx.push_chunk(StreamChunk::from_pretty(
            " i T
            + 100 live",
        ));
        tx.push_int64_watermark(0, 5);
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        tx.push_chunk(StreamChunk::from_pretty(
            " i T
            + 101 live",
        ));

        let messages = collect_until(&mut stream, test_epoch(3)).await;
        // The 30 deletes of the changelog come first, the live chunk only after them.
        let mut diff = vec![];
        let mut emitted = 0;
        for msg in &messages[1..] {
            if emitted == 30 {
                break;
            }
            let Message::Chunk(chunk) = msg else {
                panic!("expect a changelog chunk, got {msg:?}");
            };
            emitted += chunk.cardinality();
            diff.push(chunk.clone());
        }
        let deletes = records(&diff, 4);
        assert_eq!(deletes.len(), 30);
        assert!(deletes.iter().all(|r| matches!(r, Record::Delete { .. })));
        let rest = &messages[1 + diff.len()..];
        assert_eq!(rest.len(), 3);
        let Message::Chunk(live) = &rest[0] else {
            panic!("expect the live chunk");
        };
        assert_eq!(
            live.clone().compact_vis(),
            StreamChunk::from_pretty(
                " i T
                + 100 live",
            )
        );
        assert!(matches!(rest[1], Message::Watermark(_)));
        assert!(matches!(&rest[2], Message::Barrier(b) if b.epoch.curr == test_epoch(3)));
        // Afterwards the executor is a plain pass-through.
        let chunk = stream.next_unwrap_ready_chunk().unwrap();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " i T
                + 101 live",
            )
        );
    }

    #[tokio::test]
    async fn test_not_newly_added_passes_through() {
        // After a recovery, the actor is not newly added: no merge, input passed through.
        let store = MemoryStateStore::new();
        let (old_table, new_table) = kv_tables(1);
        old_table
            .write(&store, test_epoch(1), &[row(vec![int(1), text("a")])], &[])
            .await;
        new_table.write(&store, test_epoch(1), &[], &[]).await;
        let (mut tx, mut stream) = new_executor(
            old_table.side(&store, &[0, 1], &[0, 1]),
            new_table.side(&store, &[0, 1], &[0, 1]),
            16,
        );
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(2)));
        tx.push_chunk(StreamChunk::from_pretty(
            " i T
            + 100 live",
        ));
        stream.next_unwrap_ready_barrier().unwrap();
        let chunk = stream.next_unwrap_ready_chunk().unwrap();
        assert_eq!(chunk.cardinality(), 1);
        stream.next_unwrap_pending();
    }

    #[tokio::test]
    async fn test_merge_at_first_barrier_with_update_mutation() {
        // The in-place switch creates the actor with an update mutation: the flag of the node
        // triggers the merge instead of the add mutation.
        let store = MemoryStateStore::new();
        let (old_table, new_table) = kv_tables(1);
        old_table
            .write(&store, test_epoch(1), &[row(vec![int(1), text("a")])], &[])
            .await;
        new_table
            .write(&store, test_epoch(1), &[row(vec![int(1), text("b")])], &[])
            .await;
        let (tx, mut stream) = new_executor_with_flag(
            old_table.side(&store, &[0, 1], &[0, 1]),
            new_table.side(&store, &[0, 1], &[0, 1]),
            16,
            true,
        );
        tx.send_barrier(
            Barrier::new_test_barrier(test_epoch(2))
                .with_mutation(Mutation::Update(Default::default())),
        );
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        let messages = collect_until(&mut stream, test_epoch(3)).await;
        assert!(matches!(&messages[0], Message::Barrier(b) if b.epoch.curr == test_epoch(2)));
        assert_eq!(
            debug(&records(&diff_chunks(&messages), 16)),
            debug(&[upd(1, "a", "b")])
        );
    }

    /// Runs the switch of a sink fed by `SELECT <projection> FROM (k int, v int) WHERE <filter>`,
    /// both versions being computed from the upstream table, and returns the executor.
    fn recompute_executor(
        store: &MemoryStateStore,
        table: &TestTable,
        old: (&str, &str),
        new: (&str, &str),
        chunk_size: usize,
    ) -> (MessageSender, BoxedMessageStream) {
        let chain = |(filter, value): (&str, &str)| RecomputeChain {
            scan_output_indices: vec![0, 1],
            steps: vec![
                RecomputeStep::Filter(NonStrictExpression::for_test(build_from_pretty(filter))),
                RecomputeStep::Project(vec![
                    NonStrictExpression::for_test(build_from_pretty("$0:int4")),
                    NonStrictExpression::for_test(build_from_pretty(value)),
                ]),
            ],
        };
        let recompute = Recompute {
            table: BatchTable::new_partial(
                store.clone(),
                vec![ColumnId::new(0), ColumnId::new(1)],
                table.vnodes.clone(),
                &table.desc,
            ),
            old_chain: chain(old),
            new_chain: chain(new),
        };
        let (tx, source) = MockSource::channel();
        let schema = Schema::new(vec![Field::unnamed(DataType::Int32); 2]);
        let executor = ReconcileExecutor::new_recompute(
            ActorContext::for_test(ACTOR_ID),
            source.into_executor(schema, vec![0]),
            recompute,
            chunk_size,
            true,
        )
        .unwrap();
        (tx, Box::new(executor).execute())
    }

    /// Both versions computed from the upstream table: only the rows whose version differs are
    /// emitted, whatever the vnodes and the chunk size.
    #[tokio::test]
    async fn test_recompute_emits_only_the_differences() {
        let pair = |k: i32, v: i32| row(vec![int(k), int(v)]);
        for (vnode_count, chunk_size) in [(1, 1), (1, 3), (16, 4), (16, 1024)] {
            let store = MemoryStateStore::new();
            let table = TestTable::new(
                1,
                &[(0, DataType::Int32), (1, DataType::Int32)],
                &[(0, OrderType::ascending())],
                vnode_count,
            );
            let rows = (0..40).map(|k| pair(k, k)).collect_vec();
            table.write(&store, test_epoch(1), &rows, &[]).await;
            // `v` where v < 30 becomes `greatest(v, 20)` where v >= 10.
            let (tx, mut stream) = recompute_executor(
                &store,
                &table,
                ("(less_than:boolean $1:int4 30:int4)", "$1:int4"),
                (
                    "(greater_than_or_equal:boolean $1:int4 10:int4)",
                    "(greatest:int4 $1:int4 20:int4)",
                ),
                chunk_size,
            );
            tx.send_barrier(switch_barrier(test_epoch(2), false));
            tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
            let messages = collect_until(&mut stream, test_epoch(3)).await;
            let got = records(&diff_chunks(&messages), chunk_size);
            let expected = (0..40)
                .filter_map(|k| match k {
                    0..10 => Some(Record::Delete {
                        old_row: pair(k, k),
                    }),
                    10..20 => Some(Record::Update {
                        old_row: pair(k, k),
                        new_row: pair(k, 20),
                    }),
                    20..30 => None,
                    _ => Some(Record::Insert {
                        new_row: pair(k, k),
                    }),
                })
                .collect_vec();
            assert_eq!(
                sorted_debug(&got),
                sorted_debug(&expected),
                "{vnode_count} vnodes, chunks of {chunk_size}"
            );
        }
    }

    /// The rows written after the switch barrier are not read by the scan: they only come through
    /// the live input, after the diff.
    #[tokio::test]
    async fn test_recompute_does_not_count_live_rows_twice() {
        let pair = |k: i32, v: i32| row(vec![int(k), int(v)]);
        let store = MemoryStateStore::new();
        let table = TestTable::new(
            1,
            &[(0, DataType::Int32), (1, DataType::Int32)],
            &[(0, OrderType::ascending())],
            1,
        );
        table
            .write(&store, test_epoch(1), &[pair(1, 1), pair(2, 50)], &[])
            .await;
        table
            .write(&store, test_epoch(2), &[pair(3, 60)], &[pair(2, 50)])
            .await;
        let (mut tx, mut stream) = recompute_executor(
            &store,
            &table,
            ("(less_than:boolean $1:int4 10:int4)", "$1:int4"),
            ("(less_than:boolean $1:int4 100:int4)", "$1:int4"),
            1024,
        );
        tx.send_barrier(switch_barrier(test_epoch(2), false));
        let live = StreamChunk::from_pretty(
            " i i
            - 2 50
            + 3 60",
        );
        tx.push_chunk(live.clone());
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        let messages = collect_until(&mut stream, test_epoch(3)).await;
        let chunks = diff_chunks(&messages);
        assert_eq!(chunks.len(), 2);
        assert_eq!(
            chunks[0],
            StreamChunk::from_pretty(
                " i i
                + 2 50"
            )
        );
        assert_eq!(chunks[1], live);
    }

    #[tokio::test]
    async fn test_paused_on_startup_merges_after_resume() {
        let store = MemoryStateStore::new();
        let (old_table, new_table) = kv_tables(1);
        old_table
            .write(&store, test_epoch(1), &[row(vec![int(1), text("a")])], &[])
            .await;
        new_table
            .write(&store, test_epoch(1), &[row(vec![int(1), text("b")])], &[])
            .await;
        let (tx, mut stream) = new_executor(
            old_table.side(&store, &[0, 1], &[0, 1]),
            new_table.side(&store, &[0, 1], &[0, 1]),
            16,
        );
        tx.send_barrier(switch_barrier(test_epoch(2), true));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(4)).with_mutation(Mutation::Resume));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(5)));
        let messages = collect_until(&mut stream, test_epoch(5)).await;
        // Barriers 2, 3 and 4 (resume) pass first, then the changelog, then barrier 5.
        assert_eq!(messages.len(), 5);
        assert!(matches!(&messages[2], Message::Barrier(b) if b.epoch.curr == test_epoch(4)));
        assert!(matches!(&messages[3], Message::Chunk(_)));
        assert_eq!(
            debug(&records(&diff_chunks(&messages[2..]), 16)),
            debug(&[upd(1, "a", "b")])
        );
    }

    #[tokio::test]
    async fn test_switch_barrier_must_be_checkpoint() {
        let store = MemoryStateStore::new();
        let (old_table, new_table) = kv_tables(1);
        old_table.write(&store, test_epoch(1), &[], &[]).await;
        new_table.write(&store, test_epoch(1), &[], &[]).await;
        let (tx, mut stream) = new_executor(
            old_table.side(&store, &[0, 1], &[0, 1]),
            new_table.side(&store, &[0, 1], &[0, 1]),
            16,
        );
        // The first barrier is always a checkpoint: check the resume barrier of a paused start.
        tx.send_barrier(switch_barrier(test_epoch(2), true));
        let mut resume = Barrier::new_test_barrier(test_epoch(3)).with_mutation(Mutation::Resume);
        resume.kind = crate::executor::BarrierKind::Barrier;
        tx.send_barrier(resume);
        assert!(stream.next().await.unwrap().is_ok());
        assert!(stream.next().await.unwrap().is_ok());
        assert!(stream.next().await.unwrap().is_err());
    }

    #[tokio::test]
    async fn test_mismatched_tables_rejected() {
        let store = MemoryStateStore::new();
        let (old_table, _) = kv_tables(1);
        let other_pk = TestTable::new(
            3,
            &[(0, DataType::Int32), (1, DataType::Varchar)],
            &[(0, OrderType::descending())],
            1,
        );
        let types = vec![DataType::Int32, DataType::Varchar];
        let (_tx, source) = MockSource::channel();
        let input = source.into_executor(
            Schema::new(types.into_iter().map(Field::unnamed).collect()),
            vec![],
        );
        assert!(
            ReconcileExecutor::new(
                ActorContext::for_test(ACTOR_ID),
                input,
                old_table.side(&store, &[0, 1], &[0, 1]),
                other_pk.side(&store, &[0, 1], &[0, 1]),
                16,
                false,
                false,
            )
            .is_err()
        );
        // The primary key must be read.
        let table = BatchTable::new_partial(store, vec![ColumnId::new(1)], None, &old_table.desc);
        assert!(ReconcileSide::new(table, vec![0]).is_err());
    }

    /// Projected differential, column subset and reordering, with different physical layouts.
    ///
    /// Old copy: `(k int, a int, b varchar, c bigint)`, pk `k`.
    /// New copy: `(x int, c bigint, k int, b varchar, a int)`, pk `k`: other order, extra column.
    /// The consumer reads `(b, k, a)` only.
    #[tokio::test]
    async fn test_projected_differential() {
        let store = MemoryStateStore::new();
        let old_table = TestTable::new(
            1,
            &[
                (0, DataType::Int32),
                (1, DataType::Int32),
                (2, DataType::Varchar),
                (3, DataType::Int64),
            ],
            &[(0, OrderType::ascending())],
            4,
        );
        let new_table = TestTable::new(
            2,
            &[
                (10, DataType::Int32),
                (3, DataType::Int64),
                (0, DataType::Int32),
                (2, DataType::Varchar),
                (1, DataType::Int32),
            ],
            &[(2, OrderType::ascending())],
            4,
        );
        let big = |v: i64| -> Datum { Some(v.into()) };
        let old_rows = vec![
            // Only `c` changes: identical after projection.
            row(vec![int(1), int(10), text("x"), big(100)]),
            // `a` changes.
            row(vec![int(2), int(20), text("y"), big(200)]),
            // Only the new extra column differs: identical.
            row(vec![int(3), int(30), text("z"), big(300)]),
            // Deleted.
            row(vec![int(4), int(40), text("w"), big(400)]),
        ];
        let new_rows = vec![
            row(vec![int(0), big(111), int(1), text("x"), int(10)]),
            row(vec![int(0), big(200), int(2), text("y"), int(21)]),
            row(vec![int(99), big(300), int(3), text("z"), int(30)]),
            // Inserted.
            row(vec![int(0), big(500), int(5), text("v"), None]),
        ];
        old_table.write(&store, test_epoch(1), &old_rows, &[]).await;
        new_table.write(&store, test_epoch(1), &new_rows, &[]).await;

        // Old side reads `(a, k, b)` (no `c`), new side reads everything in another order.
        let old_side = old_table.side(&store, &[1, 0, 2], &[2, 1, 0]);
        let new_side = new_table.side(&store, &[0, 1, 2, 3, 10], &[2, 0, 1]);
        let (tx, mut stream) = new_executor(old_side, new_side, 16);
        tx.send_barrier(switch_barrier(test_epoch(2), false));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        let messages = collect_until(&mut stream, test_epoch(3)).await;
        let records = records(&diff_chunks(&messages), 16);
        let expected = vec![
            Record::Update {
                old_row: row(vec![text("y"), int(2), int(20)]),
                new_row: row(vec![text("y"), int(2), int(21)]),
            },
            Record::Delete {
                old_row: row(vec![text("w"), int(4), int(40)]),
            },
            Record::Insert {
                new_row: row(vec![text("v"), int(5), None]),
            },
        ];
        assert_eq!(sorted_debug(&records), sorted_debug(&expected));
    }

    // ---- Randomized property test ----

    /// Logical columns of the random tables: `k1 int` and `k2 varchar` form the pk, then
    /// `v1 bigint`, `v2 varchar`, `v3 double`, `v4 decimal`.
    fn logical_types() -> Vec<DataType> {
        vec![
            DataType::Int32,
            DataType::Varchar,
            DataType::Int64,
            DataType::Varchar,
            DataType::Float64,
            DataType::Decimal,
        ]
    }

    fn random_value(rng: &mut SmallRng, column: usize) -> Datum {
        if rng.random_ratio(1, 6) {
            return None;
        }
        match column {
            2 => Some(rng.random_range(-3i64..3).into()),
            3 => Some(
                ["", "a", "b", "long value ✓"][rng.random_range(0..4)]
                    .to_owned()
                    .into(),
            ),
            4 => {
                let v = [0.0, -0.0, 1.5, f64::NAN, f64::INFINITY][rng.random_range(0..5)];
                Some(F64::from(v).into())
            }
            5 => {
                let v = ["1.0", "1.00", "2.5", "-7"][rng.random_range(0..4)];
                Some(Decimal::from_str(v).unwrap().into())
            }
            _ => unreachable!(),
        }
    }

    fn random_pk_order(rng: &mut SmallRng) -> OrderType {
        [
            OrderType::ascending_nulls_first(),
            OrderType::ascending_nulls_last(),
            OrderType::descending_nulls_first(),
            OrderType::descending_nulls_last(),
        ][rng.random_range(0..4)]
    }

    fn key_space() -> Vec<(Datum, Datum)> {
        let k1s = [None, int(-1), int(0), int(1), int(2), int(3), int(17)];
        let k2s = [None, text(""), text("a"), text("b")];
        let mut keys = vec![];
        for k1 in &k1s {
            for k2 in &k2s {
                keys.push((k1.clone(), k2.clone()));
            }
        }
        keys
    }

    /// One random case: random contents, physical layouts, pk orders, vnode count, chunk size
    /// and projection. Panics with the seed on failure.
    async fn run_random_case(seed: u64) {
        let mut rng = SmallRng::seed_from_u64(seed);
        let types = logical_types();
        let n = types.len();
        let vnode_count = [1, 3, 16][rng.random_range(0..3)];
        let chunk_size = rng.random_range(1..10);
        let pk_orders = [random_pk_order(&mut rng), random_pk_order(&mut rng)];

        // Contents, as logical rows.
        let mut old_rows = vec![];
        let mut new_rows = vec![];
        for (k1, k2) in key_space() {
            let random_row = |rng: &mut SmallRng| {
                let mut r = vec![k1.clone(), k2.clone()];
                r.extend((2..n).map(|c| random_value(rng, c)));
                r
            };
            match rng.random_range(0..10) {
                0..=2 => {}
                3..=4 => old_rows.push(random_row(&mut rng)),
                5..=6 => new_rows.push(random_row(&mut rng)),
                _ => {
                    let old = random_row(&mut rng);
                    let mut new = old.clone();
                    if rng.random_bool(0.5) {
                        let c = rng.random_range(2..n);
                        new[c] = random_value(&mut rng, c);
                    }
                    old_rows.push(old);
                    new_rows.push(new);
                }
            }
        }

        // Physical layouts. Logical column `i` has column id `i` in both tables. The new table
        // has its columns shuffled and an extra column (id 100) the consumer never reads.
        let old_layout = (0..n).collect_vec();
        let mut new_layout = (0..=n).collect_vec(); // `n` stands for the extra column.
        new_layout.shuffle(&mut rng);
        let physical = |layout: &[usize]| {
            layout
                .iter()
                .map(|&c| {
                    if c == n {
                        (100, DataType::Int32)
                    } else {
                        (c as i32, types[c].clone())
                    }
                })
                .collect_vec()
        };
        let pk_of = |layout: &[usize]| {
            (0..2)
                .map(|c| (layout.iter().position(|&p| p == c).unwrap(), pk_orders[c]))
                .collect_vec()
        };
        let old_table = TestTable::new(1, &physical(&old_layout), &pk_of(&old_layout), vnode_count);
        let new_table = TestTable::new(2, &physical(&new_layout), &pk_of(&new_layout), vnode_count);
        let to_physical = |layout: &[usize], logical: &Vec<Datum>, rng: &mut SmallRng| {
            row(layout
                .iter()
                .map(|&c| {
                    if c == n {
                        int(rng.random_range(0..3))
                    } else {
                        logical[c].clone()
                    }
                })
                .collect())
        };
        let store = MemoryStateStore::new();
        let old_physical = old_rows
            .iter()
            .map(|r| to_physical(&old_layout, r, &mut rng))
            .collect_vec();
        let new_physical = new_rows
            .iter()
            .map(|r| to_physical(&new_layout, r, &mut rng))
            .collect_vec();
        old_table
            .write(&store, test_epoch(1), &old_physical, &[])
            .await;
        new_table
            .write(&store, test_epoch(1), &new_physical, &[])
            .await;

        // Projection: the pk plus a random subset of the values, in a random order.
        let mut output = vec![0, 1];
        output.extend((2..n).filter(|_| rng.random_bool(0.5)));
        output.shuffle(&mut rng);
        // Each side reads the output columns plus random extra columns, in a random order.
        let read_columns = |rng: &mut SmallRng, all: usize| {
            let mut read = output.clone();
            read.extend((0..all).filter(|c| !output.contains(c) && rng.random_bool(0.5)));
            read.shuffle(rng);
            read
        };
        let id_of = |c: usize| if c == n { 100 } else { c as i32 };
        let old_read = read_columns(&mut rng, n);
        let new_read = read_columns(&mut rng, n + 1);
        let indices_in = |read: &[usize]| {
            output
                .iter()
                .map(|c| read.iter().position(|r| r == c).unwrap())
                .collect_vec()
        };
        let old_side = old_table.side(
            &store,
            &old_read.iter().map(|&c| id_of(c)).collect_vec(),
            &indices_in(&old_read),
        );
        let new_side = new_table.side(
            &store,
            &new_read.iter().map(|&c| id_of(c)).collect_vec(),
            &indices_in(&new_read),
        );

        let (tx, mut stream) = new_executor(old_side, new_side, chunk_size);
        tx.send_barrier(switch_barrier(test_epoch(2), false));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        let messages = collect_until(&mut stream, test_epoch(3)).await;
        let chunks = diff_chunks(&messages);
        assert_eq!(messages.len(), chunks.len() + 2, "seed {seed}");
        let records = records(&chunks, chunk_size);

        // Model: projected rows by key, compared on their value encoding.
        let k1_pos = output.iter().position(|&c| c == 0).unwrap();
        let k2_pos = output.iter().position(|&c| c == 1).unwrap();
        let key_of =
            |r: &OwnedRow| row(vec![r[k1_pos].clone(), r[k2_pos].clone()]).value_serialize();
        let project = |rows: &[Vec<Datum>]| {
            rows.iter()
                .map(|r| row(output.iter().map(|&c| r[c].clone()).collect()))
                .map(|r| (key_of(&r), r))
                .collect::<BTreeMap<_, _>>()
        };
        let old_map = project(&old_rows);
        let new_map = project(&new_rows);

        // Apply the changelog to the old copy.
        let mut applied = old_map.clone();
        let mut touched = BTreeMap::new();
        for record in &records {
            let key = match record {
                Record::Insert { new_row } => {
                    let key = key_of(new_row);
                    assert!(
                        applied.insert(key.clone(), new_row.clone()).is_none(),
                        "seed {seed}"
                    );
                    key
                }
                Record::Delete { old_row } => {
                    let key = key_of(old_row);
                    let removed = applied.remove(&key).expect("delete of a missing key");
                    assert_eq!(
                        removed.value_serialize(),
                        old_row.value_serialize(),
                        "seed {seed}"
                    );
                    key
                }
                Record::Update { old_row, new_row } => {
                    let key = key_of(old_row);
                    assert_eq!(key, key_of(new_row), "update changes the key, seed {seed}");
                    let current = applied.get_mut(&key).expect("update of a missing key");
                    assert_eq!(
                        current.value_serialize(),
                        old_row.value_serialize(),
                        "seed {seed}"
                    );
                    *current = new_row.clone();
                    key
                }
            };
            // Minimality: at most one record per key.
            assert!(
                touched.insert(key, ()).is_none(),
                "key touched twice, seed {seed}"
            );
        }

        // Exactness: the result is the new copy.
        let serialize = |m: &BTreeMap<Vec<u8>, OwnedRow>| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.value_serialize()))
                .collect_vec()
        };
        assert_eq!(serialize(&applied), serialize(&new_map), "seed {seed}");

        // Minimality: one insert per new-only key, one delete per old-only key, one update per
        // common key whose projected rows differ, nothing else.
        let mut expected = ReconcileStats::default();
        for (key, old) in &old_map {
            match new_map.get(key) {
                None => expected.deletes += 1,
                Some(new) if new.value_serialize() != old.value_serialize() => {
                    expected.updates += 1
                }
                Some(_) => expected.unchanged += 1,
            }
        }
        expected.inserts = new_map.keys().filter(|k| !old_map.contains_key(*k)).count() as u64;
        let count =
            |f: fn(&Record<OwnedRow>) -> bool| records.iter().filter(|r| f(r)).count() as u64;
        assert_eq!(
            count(|r| matches!(r, Record::Insert { .. })),
            expected.inserts,
            "seed {seed}"
        );
        assert_eq!(
            count(|r| matches!(r, Record::Delete { .. })),
            expected.deletes,
            "seed {seed}"
        );
        assert_eq!(
            count(|r| matches!(r, Record::Update { .. })),
            expected.updates,
            "seed {seed}"
        );
    }

    #[tokio::test]
    async fn test_random_changelog_is_exact_and_minimal() {
        // Seeded and reproducible: a failure names its seed, rerun it with `run_random_case`.
        for seed in 0..400 {
            run_random_case(seed).await;
        }
    }
}
