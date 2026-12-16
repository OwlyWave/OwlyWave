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

//! Fork: delivery after the commit of the switch epoch of an in-place alteration, for decoupled
//! sinks (`docs/fork/alter-view-in-place.md`, section 7.3, decision of 2026-12-15).
//!
//! The reader of the kv log store reads the in-memory buffer of the writer: it gets the chunks of
//! an epoch as they are written, before the epoch is committed. A sink without transaction would
//! then send the diff of a switch-over before its commit, and a rollback of the switch-over by a
//! recovery would leave the target with changes that never happened in the database.
//!
//! The install barrier of a switch-over lists the decoupled sinks downstream
//! (`sinks_held_until_committed`). On that barrier, the writer side of the sink executor marks
//! the epoch it starts as held, before any chunk of that epoch is written. The reader is wrapped
//! by [`HoldUntilCommittedLogReader`]: it does not return any item of a held epoch, or of a
//! later one, before the epoch is committed in the state store. After a rollback, the actors are
//! rebuilt and the log store is read again from what was committed, without the switch epoch:
//! nothing of it has been delivered.
//!
//! The wait cannot block the barriers: the writer of the kv log store never waits for the reader
//! on the barriers of a switch-over (it only does for a schema change or a log store flush, which
//! the switch-over does not carry), and the barrier that ends the switch epoch is a checkpoint.

use std::collections::BTreeSet;
use std::sync::Arc;

use await_tree::InstrumentAwait;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use risingwave_connector::sink::log_store::{
    LogReader, LogStoreReadItem, LogStoreResult, TruncateOffset,
};

/// Waits until an epoch is committed in the state store.
pub type WaitEpochCommitted =
    Arc<dyn Fn(u64) -> BoxFuture<'static, LogStoreResult<()>> + Send + Sync>;

/// Epochs whose items the reader holds until they are committed, filled by the writer side.
#[derive(Clone, Default)]
pub struct HeldEpochs(Arc<Mutex<BTreeSet<u64>>>);

impl HeldEpochs {
    /// Holds `epoch`. Must be called before any item of `epoch` is written to the log store.
    pub fn hold(&self, epoch: u64) {
        self.0.lock().insert(epoch);
    }

    /// The oldest held epoch at or before `epoch`, if any.
    fn first_held_up_to(&self, epoch: u64) -> Option<u64> {
        self.0.lock().first().copied().filter(|held| *held <= epoch)
    }

    fn release(&self, epoch: u64) {
        self.0.lock().remove(&epoch);
    }
}

/// A log reader that returns no item of a held epoch, or of a later epoch, before the held epoch
/// is committed.
pub struct HoldUntilCommittedLogReader<R: LogReader> {
    inner: R,
    held: HeldEpochs,
    wait_committed: Option<WaitEpochCommitted>,
    /// The item read from `inner` and not returned yet, kept across a cancellation of
    /// `next_item` while waiting for the commit.
    pending: Option<(u64, LogStoreReadItem)>,
}

impl<R: LogReader> HoldUntilCommittedLogReader<R> {
    /// Without `wait_committed` (a log store that cannot wait for commits), no epoch can be
    /// held: the writer side does not hold any.
    pub fn new(inner: R, held: HeldEpochs, wait_committed: Option<WaitEpochCommitted>) -> Self {
        Self {
            inner,
            held,
            wait_committed,
            pending: None,
        }
    }
}

impl<R: LogReader> LogReader for HoldUntilCommittedLogReader<R> {
    async fn init(&mut self) -> LogStoreResult<()> {
        self.inner.init().await
    }

    async fn start_from(&mut self, start_offset: Option<u64>) -> LogStoreResult<()> {
        self.pending = None;
        self.inner.start_from(start_offset).await
    }

    async fn next_item(&mut self) -> LogStoreResult<(u64, LogStoreReadItem)> {
        let (epoch, item) = match self.pending.take() {
            Some(pending) => pending,
            None => self.inner.next_item().await?,
        };
        self.pending = Some((epoch, item));
        while let Some(held) = self.held.first_held_up_to(epoch) {
            let Some(wait_committed) = &self.wait_committed else {
                return Err(anyhow::anyhow!(
                    "epoch {held} is held until committed, but the log store cannot wait for \
                     commits"
                ));
            };
            wait_committed(held)
                .instrument_await("sink_hold_switch_epoch_until_committed")
                .await?;
            tracing::info!(
                epoch = held,
                "switch epoch committed: the decoupled sink delivers it"
            );
            self.held.release(held);
        }
        Ok(self.pending.take().expect("set above"))
    }

    fn truncate(&mut self, offset: TruncateOffset) -> LogStoreResult<()> {
        self.inner.truncate(offset)
    }

    async fn rewind(&mut self) -> LogStoreResult<()> {
        // The pending item is read again after the rewind.
        self.pending = None;
        self.inner.rewind().await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::Duration;

    use futures::FutureExt;
    use risingwave_common::util::epoch::{EpochExt, EpochPair};
    use risingwave_connector::sink::log_store::{
        LogReader, LogStoreFactory, LogStoreReadItem, LogWriter,
    };
    use risingwave_hummock_sdk::HummockReadEpoch;
    use risingwave_hummock_test::test_utils::{HummockTestEnv, prepare_hummock_test_env};
    use risingwave_pb::catalog::PbTable;
    use risingwave_storage::StateStore;
    use risingwave_storage::store::TryWaitEpochOptions;

    use super::*;
    use crate::common::log_store_impl::kv_log_store::test_utils::{
        LogWriterTestExt, calculate_vnode_bitmap, check_stream_chunk_eq,
        gen_stream_chunk_with_info, gen_test_log_store_table,
    };
    use crate::common::log_store_impl::kv_log_store::{
        KV_LOG_STORE_V2_INFO, KvLogStoreFactory, KvLogStoreMetrics,
    };

    fn wait_committed(test_env: &HummockTestEnv, table: &PbTable) -> WaitEpochCommitted {
        let storage = test_env.storage.clone();
        let table_id = table.id;
        Arc::new(move |epoch| {
            let storage = storage.clone();
            async move {
                storage
                    .try_wait_epoch(
                        HummockReadEpoch::Committed(epoch),
                        TryWaitEpochOptions { table_id },
                    )
                    .await?;
                Ok::<_, anyhow::Error>(())
            }
            .boxed()
        })
    }

    /// The reader does not return within a short delay.
    async fn assert_blocked<R: LogReader>(reader: &mut R) {
        assert!(
            tokio::time::timeout(Duration::from_millis(300), reader.next_item())
                .await
                .is_err(),
            "an item of the held epoch was returned before its commit"
        );
    }

    async fn next_chunk<R: LogReader>(
        reader: &mut R,
    ) -> (u64, risingwave_common::array::StreamChunk) {
        match tokio::time::timeout(Duration::from_secs(10), reader.next_item())
            .await
            .expect("the reader should not hang")
            .unwrap()
        {
            (epoch, LogStoreReadItem::StreamChunk { chunk, .. }) => (epoch, chunk),
            (epoch, item) => panic!("expected a chunk at epoch {epoch}, got {item:?}"),
        }
    }

    async fn next_barrier<R: LogReader>(reader: &mut R) -> u64 {
        match tokio::time::timeout(Duration::from_secs(10), reader.next_item())
            .await
            .expect("the reader should not hang")
            .unwrap()
        {
            (epoch, LogStoreReadItem::Barrier { .. }) => epoch,
            (epoch, item) => panic!("expected a barrier at epoch {epoch}, got {item:?}"),
        }
    }

    /// The switch epoch is written to the kv log store and sealed by a checkpoint barrier, as the
    /// sink executor does on the install and finish barriers of a switch-over. The reader returns
    /// the epoch before it, then nothing of the switch epoch until the epoch is committed (also
    /// after a cancelled `next_item`), then all of it.
    #[tokio::test]
    async fn test_switch_epoch_delivered_after_commit() {
        let pk_info = &KV_LOG_STORE_V2_INFO;
        let test_env = prepare_hummock_test_env().await;
        let table = gen_test_log_store_table(pk_info);
        test_env.register_table(table.clone()).await;

        let before = gen_stream_chunk_with_info(0, pk_info);
        let diff = gen_stream_chunk_with_info(10, pk_info);
        let bitmap = Arc::new(calculate_vnode_bitmap(before.rows().chain(diff.rows())));
        let factory = KvLogStoreFactory::new(
            test_env.storage.clone(),
            table.clone(),
            Some(bitmap),
            1024,
            1024,
            KvLogStoreMetrics::for_test(),
            "test",
            None,
            pk_info,
        );
        let (reader, mut writer) = factory.build().await;
        let held = HeldEpochs::default();
        let mut reader = HoldUntilCommittedLogReader::new(
            reader,
            held.clone(),
            Some(wait_committed(&test_env, &table)),
        );

        let epoch1 = test_env
            .storage
            .get_pinned_version()
            .table_committed_epoch(table.id)
            .unwrap()
            .next_epoch();
        test_env
            .storage
            .start_epoch(epoch1, HashSet::from_iter([table.id]));
        writer
            .init(EpochPair::new_test_epoch(epoch1), false)
            .await
            .unwrap();
        writer.write_chunk(before.clone()).await.unwrap();

        // Install barrier: the switch epoch `epoch2` is held before anything of it is written.
        let epoch2 = epoch1.next_epoch();
        held.hold(epoch2);
        test_env
            .storage
            .start_epoch(epoch2, HashSet::from_iter([table.id]));
        writer
            .flush_current_epoch_for_test(epoch2, true)
            .await
            .unwrap();
        writer.write_chunk(diff.clone()).await.unwrap();
        // Finish barrier, a checkpoint.
        let epoch3 = epoch2.next_epoch();
        test_env
            .storage
            .start_epoch(epoch3, HashSet::from_iter([table.id]));
        writer
            .flush_current_epoch_for_test(epoch3, true)
            .await
            .unwrap();

        reader.init().await.unwrap();
        reader.start_from(None).await.unwrap();
        let (epoch, chunk) = next_chunk(&mut reader).await;
        assert_eq!(epoch, epoch1);
        assert!(check_stream_chunk_eq(&before, &chunk));
        assert_eq!(next_barrier(&mut reader).await, epoch1);

        // Nothing of the switch epoch before its commit, even once the epoch before is committed.
        assert_blocked(&mut reader).await;
        test_env.commit_epoch(epoch1).await;
        assert_blocked(&mut reader).await;

        test_env.commit_epoch(epoch2).await;
        let (epoch, chunk) = next_chunk(&mut reader).await;
        assert_eq!(epoch, epoch2);
        assert!(check_stream_chunk_eq(&diff, &chunk));
        assert_eq!(next_barrier(&mut reader).await, epoch2);
    }

    /// A crash during the switch-over rolls the switch epoch back: the reader returned nothing of
    /// it before the crash, and the log store rebuilt by the recovery does not have it either.
    #[tokio::test]
    async fn test_switch_epoch_never_delivered_after_rollback() {
        let pk_info = &KV_LOG_STORE_V2_INFO;
        let test_env = prepare_hummock_test_env().await;
        let table = gen_test_log_store_table(pk_info);
        test_env.register_table(table.clone()).await;

        let before = gen_stream_chunk_with_info(0, pk_info);
        let diff = gen_stream_chunk_with_info(10, pk_info);
        let after = gen_stream_chunk_with_info(20, pk_info);
        let bitmap = Arc::new(calculate_vnode_bitmap(
            before.rows().chain(diff.rows()).chain(after.rows()),
        ));
        let new_factory = || {
            KvLogStoreFactory::new(
                test_env.storage.clone(),
                table.clone(),
                Some(bitmap.clone()),
                1024,
                1024,
                KvLogStoreMetrics::for_test(),
                "test",
                None,
                pk_info,
            )
        };
        let (reader, mut writer) = new_factory().build().await;
        let held = HeldEpochs::default();
        let mut reader = HoldUntilCommittedLogReader::new(
            reader,
            held.clone(),
            Some(wait_committed(&test_env, &table)),
        );

        let epoch1 = test_env
            .storage
            .get_pinned_version()
            .table_committed_epoch(table.id)
            .unwrap()
            .next_epoch();
        test_env
            .storage
            .start_epoch(epoch1, HashSet::from_iter([table.id]));
        writer
            .init(EpochPair::new_test_epoch(epoch1), false)
            .await
            .unwrap();
        writer.write_chunk(before.clone()).await.unwrap();
        let epoch2 = epoch1.next_epoch();
        held.hold(epoch2);
        test_env
            .storage
            .start_epoch(epoch2, HashSet::from_iter([table.id]));
        writer
            .flush_current_epoch_for_test(epoch2, true)
            .await
            .unwrap();
        writer.write_chunk(diff.clone()).await.unwrap();

        reader.init().await.unwrap();
        reader.start_from(None).await.unwrap();
        assert_eq!(next_chunk(&mut reader).await.0, epoch1);
        assert_eq!(next_barrier(&mut reader).await, epoch1);
        test_env.commit_epoch(epoch1).await;
        // The finish barrier never comes: the reader holds the diff.
        assert_blocked(&mut reader).await;

        // Crash and recovery: the switch epoch is not committed and is dropped.
        drop(reader);
        drop(writer);
        test_env.storage.clear_shared_buffer().await;

        let (reader, mut writer) = new_factory().build().await;
        let mut reader = HoldUntilCommittedLogReader::new(
            reader,
            HeldEpochs::default(),
            Some(wait_committed(&test_env, &table)),
        );
        let epoch3 = epoch2.next_epoch();
        test_env
            .storage
            .start_epoch(epoch3, HashSet::from_iter([table.id]));
        writer
            .init(EpochPair::new(epoch3, epoch1), false)
            .await
            .unwrap();
        writer.write_chunk(after.clone()).await.unwrap();
        let epoch4 = epoch3.next_epoch();
        test_env
            .storage
            .start_epoch(epoch4, HashSet::from_iter([table.id]));
        writer
            .flush_current_epoch_for_test(epoch4, true)
            .await
            .unwrap();

        reader.init().await.unwrap();
        reader.start_from(None).await.unwrap();
        // The committed epoch before the switch-over is replayed (at-least-once), then the epoch
        // after the recovery: never the diff.
        let (epoch, chunk) = next_chunk(&mut reader).await;
        assert_eq!(epoch, epoch1);
        assert!(check_stream_chunk_eq(&before, &chunk));
        assert_eq!(next_barrier(&mut reader).await, epoch1);
        let (epoch, chunk) = next_chunk(&mut reader).await;
        assert_eq!(epoch, epoch3);
        assert!(check_stream_chunk_eq(&after, &chunk));
    }
}
