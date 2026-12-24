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

//! Compaction of a large epoch by the sink executor, with bounded memory.
//!
//! When a sink reorders the records of an epoch (`force_compaction`, or a sink pk that does not
//! cover the stream key), [`super::SinkExecutor`] keeps every chunk of the epoch in memory until
//! the barrier, then compacts them. With `stream_sink_compaction_spill_threshold_bytes` set, an
//! epoch whose buffered chunks go past the threshold is moved into external sorts that write
//! sorted runs to local files, and the barrier emits the same chunks as the in-memory path:
//!
//! 1. Rows are sorted by (hash of the stream key, position in the epoch). The rows of a hash are
//!    folded key by key, as `ChangeBuffer` does, which gives the rows that survive the
//!    compaction on the stream key: deletes, and inserts.
//! 2. With a sink pk, the survivors are sorted by (hash of the sink pk, side, position), so that
//!    deletes come before inserts as in the in-memory concatenation, and folded again. Each key
//!    records the position at which it entered the buffer, which is where the in-memory
//!    insertion-ordered map emits it. Without compaction on the sink pk, the deletes of keys that
//!    are inserted again are dropped instead (upsert sinks only), as in the in-memory path.
//! 3. The output is sorted by that position and built into chunks of `chunk_size` rows.
//!
//! Memory: each sort keeps at most about the threshold in memory, and a fold keeps one entry per
//! distinct key of a single hash. Upsert inputs are always compacted in memory.
//!
//! The folds mirror the per-key transitions of `ChangeBuffer` (`common/change_buffer.rs`),
//! including the inconsistency reports. A change of those transitions must be reported here:
//! the randomized test of this module compares both paths.

use std::cmp::Reverse;
use std::collections::hash_map::Entry;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, anyhow};
use futures::Stream;
use futures_async_stream::try_stream;
use risingwave_common::array::stream_record::Record;
use risingwave_common::array::{Op, StreamChunk, StreamChunkBuilder};
use risingwave_common::row::{OwnedRow, Row, RowDeserializer, RowExt};
use risingwave_common::types::DataType;
use risingwave_common::util::batch_spill_config::batch_spill_base_dir;
use risingwave_common::util::hash_util::XxHash64Builder;
use risingwave_common_estimate_size::EstimateSize;
use risingwave_common_estimate_size::collections::EstimatedVec;
use risingwave_connector::sink::catalog::SinkType;
use risingwave_pb::stream_plan::stream_node::StreamKind;

use super::compact_output_kind;
use crate::common::change_buffer::{OutputKind, output_kind};
use crate::common::compact_chunk::InconsistencyBehavior;
use crate::executor::{StreamExecutorError, StreamExecutorResult};

/// Sub-directory of the spill directory where the runs are written.
const SPILL_SUB_DIR: &str = "rw_stream_sink_spill";

/// Maximum number of runs merged at once, which bounds the open files and read buffers.
const MAX_MERGE_FAN_IN: usize = 64;

/// Buffer size of each run reader and writer.
const RUN_IO_BUFFER_SIZE: usize = 64 << 10;

const TAG_INSERT: u8 = 0;
const TAG_DELETE: u8 = 1;
const TAG_UPDATE: u8 = 2;

const SIDE_DELETE: u8 = 0;
const SIDE_INSERT: u8 = 1;

/// Spill settings of a sink executor.
#[derive(Clone, Debug)]
pub(super) struct SpillConfig {
    threshold: usize,
    dir: PathBuf,
}

impl SpillConfig {
    /// Returns `None` when spilling is disabled (`threshold` is 0), or for an upsert input,
    /// which is always compacted in memory.
    pub(super) fn new(threshold: usize, input_kind: StreamKind) -> Option<Self> {
        if threshold == 0 || input_kind == StreamKind::Upsert {
            return None;
        }
        Some(Self {
            threshold,
            dir: batch_spill_base_dir().join(SPILL_SUB_DIR),
        })
    }
}

/// What follows the compaction on the stream key, as in the in-memory path.
#[derive(Debug)]
enum SecondStage {
    /// Compaction on the sink pk.
    Compact { downstream_pk: Vec<usize> },
    /// The deletes of the sink pks that are inserted again are dropped.
    DropReinsertedDeletes { downstream_pk: Vec<usize> },
    /// The deletes, then the inserts.
    Concat,
}

#[derive(Debug)]
struct Params {
    threshold: usize,
    dir: PathBuf,
    data_types: Arc<[DataType]>,
    stream_key: Vec<usize>,
    /// Output kind of the compaction on the stream key.
    first_kind: OutputKind,
    /// Output kind of the sink.
    sink_kind: OutputKind,
    second: SecondStage,
    chunk_size: usize,
}

/// The spill state of the reordering path of a sink executor, kept across epochs.
pub(super) struct EpochSpill {
    params: Arc<Params>,
    /// Set while the current epoch spills.
    sorter: Option<ExternalSorter>,
    next_seq: u64,
}

impl EpochSpill {
    /// The choices are those of the in-memory path of `SinkExecutor::process_msg` for an input
    /// that is not an upsert stream.
    pub(super) fn new(
        config: SpillConfig,
        sink_type: SinkType,
        stream_key: &[usize],
        downstream_pk: Option<&[usize]>,
        chunk_size: usize,
        data_types: &[DataType],
        preserve_row_level_changes: bool,
    ) -> Self {
        let sink_kind = compact_output_kind(sink_type);
        // With a sink pk, the old row of an update is kept, since the update may change the pk.
        let first_kind = if downstream_pk.is_some() {
            output_kind::RETRACT
        } else {
            sink_kind
        };
        let second = match downstream_pk {
            Some(pk) if !preserve_row_level_changes => SecondStage::Compact {
                downstream_pk: pk.to_vec(),
            },
            Some(pk) if sink_kind == output_kind::UPSERT => SecondStage::DropReinsertedDeletes {
                downstream_pk: pk.to_vec(),
            },
            _ => SecondStage::Concat,
        };
        Self {
            params: Arc::new(Params {
                threshold: config.threshold,
                dir: config.dir,
                data_types: data_types.into(),
                stream_key: stream_key.to_vec(),
                first_kind,
                sink_kind,
                second,
                chunk_size: chunk_size.max(1),
            }),
            sorter: None,
            next_seq: 0,
        }
    }

    /// Called after each chunk added to `buffer`. Once the buffered chunks of the epoch go past
    /// the threshold, they are moved into the external sort, and so are all the next chunks of
    /// the epoch.
    pub(super) async fn on_chunk(
        &mut self,
        buffer: &mut EstimatedVec<StreamChunk>,
    ) -> StreamExecutorResult<()> {
        if self.sorter.is_none() {
            if buffer.estimated_size() <= self.params.threshold {
                return Ok(());
            }
            tracing::info!(
                buffered_bytes = buffer.estimated_size(),
                threshold = self.params.threshold,
                "sink compaction of the epoch spills to disk"
            );
            self.sorter = Some(ExternalSorter::new(&self.params));
        }
        self.move_buffer(buffer);
        if self.sorter.as_ref().is_some_and(|s| s.is_full()) {
            let mut sorter = self.sorter.take().unwrap();
            let sorter = run_blocking(move || {
                sorter.spill_run()?;
                Ok(sorter)
            })
            .await?;
            self.sorter = Some(sorter);
        }
        Ok(())
    }

    /// Whether the current epoch spills, in which case the barrier must call [`Self::finish_epoch`].
    pub(super) fn is_spilling(&self) -> bool {
        self.sorter.is_some()
    }

    /// Returns the compacted chunks of the epoch, and resets the state for the next epoch.
    pub(super) fn finish_epoch(
        &mut self,
        buffer: &mut EstimatedVec<StreamChunk>,
    ) -> impl Stream<Item = StreamExecutorResult<StreamChunk>> + Send + 'static + use<> {
        self.move_buffer(buffer);
        let sorter = self.sorter.take().expect("the epoch should spill");
        tracing::info!(
            rows = self.next_seq,
            runs = sorter.runs.len(),
            "sink compaction of a spilled epoch"
        );
        self.next_seq = 0;
        #[cfg(test)]
        tests::SPILLED_EPOCHS.fetch_add(1, Ordering::Relaxed);
        compact_spilled(self.params.clone(), sorter)
    }

    fn move_buffer(&mut self, buffer: &mut EstimatedVec<StreamChunk>) {
        let sorter = self.sorter.as_mut().expect("the epoch should spill");
        for chunk in std::mem::take(buffer).into_inner() {
            for (op, row) in chunk.rows() {
                let row = row.into_owned_row();
                sorter.push(Item {
                    hash: key_hash(&row, &self.params.stream_key),
                    side: SIDE_DELETE,
                    seq: self.next_seq,
                    tag: if is_insert(op) {
                        TAG_INSERT
                    } else {
                        TAG_DELETE
                    },
                    rows: vec![row],
                });
                self.next_seq += 1;
            }
        }
    }
}

fn is_insert(op: Op) -> bool {
    match op {
        Op::Insert | Op::UpdateInsert => true,
        Op::Delete | Op::UpdateDelete => false,
    }
}

fn key_hash(row: impl Row, key_indices: &[usize]) -> u64 {
    row.project(key_indices).hash(XxHash64Builder).value()
}

/// Whether an update changes nothing, in which case the compaction drops it. Same test as
/// `ChangeBuffer::into_records`.
fn is_no_op_update(old_row: &OwnedRow, new_row: &OwnedRow) -> bool {
    risingwave_common::row::identical(old_row, new_row)
}

async fn run_blocking<T: Send + 'static>(
    f: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> StreamExecutorResult<T> {
    let result = tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| anyhow!(e).context("sink compaction spill task failed"))?;
    Ok(result?)
}

#[try_stream(ok = StreamChunk, error = StreamExecutorError)]
async fn compact_spilled(params: Arc<Params>, sorter: ExternalSorter) {
    let stage_params = params.clone();
    let mut output = run_blocking(move || run_stages(&stage_params, sorter)).await?;
    let batch_size = params.chunk_size;
    let mut builder = StreamChunkBuilder::new(params.chunk_size, params.data_types.to_vec());
    loop {
        let (rest, batch) = run_blocking(move || {
            let batch = output.next_batch(batch_size)?;
            Ok((output, batch))
        })
        .await?;
        output = rest;
        if batch.is_empty() {
            break;
        }
        for item in batch {
            let mut record = item.into_record();
            if params.sink_kind == output_kind::UPSERT {
                record = record.into_upsert();
            }
            if let Some(chunk) = builder.append_record(record) {
                yield chunk;
            }
        }
    }
    if let Some(chunk) = builder.take() {
        yield chunk;
    }
}

/// Runs the compaction stages on the sorted input rows, and returns the sorted output records.
fn run_stages(params: &Params, input: ExternalSorter) -> anyhow::Result<SortedIter> {
    let mut input = input.into_sorted()?;

    // Stage 1: compaction on the stream key.
    let mut survivors = ExternalSorter::new(params);
    let mut fold = KeyFold::new(InconsistencyBehavior::Panic);
    let mut group = None;
    while let Some(item) = input.next()? {
        if group != Some(item.hash) {
            drain_first_stage(params, &mut fold, &mut survivors)?;
            group = Some(item.hash);
        }
        let mut rows = item.rows;
        let row = rows.pop().expect("one row");
        let key = (&row).project(&params.stream_key).into_owned_row();
        fold.apply(
            item.tag == TAG_INSERT,
            key,
            SIDE_DELETE,
            Tagged { seq: item.seq, row },
        );
    }
    drain_first_stage(params, &mut fold, &mut survivors)?;
    drop(input);

    // Stage 2, then the order of the output.
    match &params.second {
        SecondStage::Concat => survivors.into_sorted(),
        SecondStage::Compact { downstream_pk } => {
            let mut input = survivors.into_sorted()?;
            let mut output = ExternalSorter::new(params);
            let mut fold = KeyFold::new(InconsistencyBehavior::Warn);
            let mut group = None;
            while let Some(item) = input.next()? {
                if group != Some(item.hash) {
                    drain_second_stage(&mut fold, &mut output)?;
                    group = Some(item.hash);
                }
                let mut rows = item.rows;
                let row = rows.pop().expect("one row");
                let key = (&row).project(downstream_pk).into_owned_row();
                fold.apply(
                    item.tag == TAG_INSERT,
                    key,
                    item.side,
                    Tagged { seq: item.seq, row },
                );
            }
            drain_second_stage(&mut fold, &mut output)?;
            drop(input);
            output.into_sorted()
        }
        SecondStage::DropReinsertedDeletes { downstream_pk } => {
            // The survivors of a hash come inserts first (see `drain_first_stage`).
            let mut input = survivors.into_sorted()?;
            let mut output = ExternalSorter::new(params);
            let mut inserted_keys = HashSet::new();
            let mut group = None;
            while let Some(item) = input.next()? {
                if group != Some(item.hash) {
                    inserted_keys.clear();
                    group = Some(item.hash);
                }
                let key = (&item.rows[0]).project(downstream_pk).into_owned_row();
                let side = if item.tag == TAG_INSERT {
                    inserted_keys.insert(key);
                    SIDE_INSERT
                } else if inserted_keys.contains(&key) {
                    continue;
                } else {
                    SIDE_DELETE
                };
                output.push_blocking(Item {
                    hash: 0,
                    side,
                    ..item
                })?;
            }
            drop(input);
            output.into_sorted()
        }
    }
}

/// Moves the survivors of the compaction on the stream key to the input of the second stage.
fn drain_first_stage(
    params: &Params,
    fold: &mut KeyFold,
    survivors: &mut ExternalSorter,
) -> anyhow::Result<()> {
    for slot in fold.drain() {
        match slot.acc {
            Acc::Insert(new) => push_survivor(params, survivors, SIDE_INSERT, new)?,
            Acc::Delete(old) => push_survivor(params, survivors, SIDE_DELETE, old)?,
            Acc::Update(old, new) => {
                if is_no_op_update(&old.row, &new.row) {
                    continue;
                }
                if params.first_kind == output_kind::RETRACT {
                    push_survivor(params, survivors, SIDE_DELETE, old)?;
                }
                push_survivor(params, survivors, SIDE_INSERT, new)?;
            }
        }
    }
    Ok(())
}

fn push_survivor(
    params: &Params,
    survivors: &mut ExternalSorter,
    side: u8,
    tagged: Tagged,
) -> anyhow::Result<()> {
    let tag = if side == SIDE_INSERT {
        TAG_INSERT
    } else {
        TAG_DELETE
    };
    let (hash, sort_side) = match &params.second {
        SecondStage::Compact { downstream_pk } => (key_hash(&tagged.row, downstream_pk), side),
        // Inserts first, so that the deletes of a hash know which keys are inserted again.
        SecondStage::DropReinsertedDeletes { downstream_pk } => {
            (key_hash(&tagged.row, downstream_pk), SIDE_INSERT - side)
        }
        SecondStage::Concat => (0, side),
    };
    survivors.push_blocking(Item {
        hash,
        side: sort_side,
        seq: tagged.seq,
        tag,
        rows: vec![tagged.row],
    })
}

/// Moves the records of the compaction on the sink pk to the output, sorted by the position at
/// which each key entered the buffer.
fn drain_second_stage(fold: &mut KeyFold, output: &mut ExternalSorter) -> anyhow::Result<()> {
    for slot in fold.drain() {
        let (side, seq) = slot.created;
        let (tag, rows) = match slot.acc {
            Acc::Insert(new) => (TAG_INSERT, vec![new.row]),
            Acc::Delete(old) => (TAG_DELETE, vec![old.row]),
            Acc::Update(old, new) => {
                if is_no_op_update(&old.row, &new.row) {
                    continue;
                }
                (TAG_UPDATE, vec![old.row, new.row])
            }
        };
        output.push_blocking(Item {
            hash: 0,
            side,
            seq,
            tag,
            rows,
        })?;
    }
    Ok(())
}

/// A row and its position in the epoch.
#[derive(Debug)]
struct Tagged {
    seq: u64,
    row: OwnedRow,
}

/// The accumulated change of a key.
#[derive(Debug)]
enum Acc {
    Insert(Tagged),
    Delete(Tagged),
    Update(Tagged, Tagged),
}

#[derive(Debug)]
struct Slot {
    acc: Acc,
    /// Side and position of the change that created the entry.
    created: (u8, u64),
}

/// Folds the changes of the keys of one hash, with the transitions of `ChangeBuffer`.
struct KeyFold {
    ib: InconsistencyBehavior,
    slots: HashMap<OwnedRow, Slot>,
}

impl KeyFold {
    fn new(ib: InconsistencyBehavior) -> Self {
        Self {
            ib,
            slots: HashMap::new(),
        }
    }

    fn apply(&mut self, insert: bool, key: OwnedRow, side: u8, tagged: Tagged) {
        let (key, slot) = match self.slots.entry(key) {
            Entry::Vacant(e) => {
                let created = (side, tagged.seq);
                let acc = if insert {
                    Acc::Insert(tagged)
                } else {
                    Acc::Delete(tagged)
                };
                e.insert(Slot { acc, created });
                return;
            }
            Entry::Occupied(e) => e.remove_entry(),
        };
        let acc = if insert {
            match slot.acc {
                Acc::Delete(old) => Some(Acc::Update(old, tagged)),
                Acc::Insert(_) => {
                    self.ib.report("inconsistent changes: double-inserting");
                    Some(Acc::Insert(tagged))
                }
                Acc::Update(old, _) => {
                    self.ib.report("inconsistent changes: double-inserting");
                    Some(Acc::Update(old, tagged))
                }
            }
        } else {
            match slot.acc {
                Acc::Insert(_) => None,
                Acc::Update(old, _) => Some(Acc::Delete(old)),
                Acc::Delete(_) => {
                    self.ib.report("inconsistent changes: double-deleting");
                    Some(Acc::Delete(tagged))
                }
            }
        };
        if let Some(acc) = acc {
            self.slots.insert(
                key,
                Slot {
                    acc,
                    created: slot.created,
                },
            );
        }
    }

    fn drain(&mut self) -> impl Iterator<Item = Slot> + '_ {
        self.slots.drain().map(|(_, slot)| slot)
    }
}

/// An entry of an external sort.
#[derive(Debug)]
struct Item {
    /// Hash of the key that groups the items, or 0.
    hash: u64,
    side: u8,
    /// Position in the epoch.
    seq: u64,
    tag: u8,
    /// One row, or the old and new rows of an update.
    rows: Vec<OwnedRow>,
}

type SortKey = (u64, u8, u64);

impl Item {
    fn sort_key(&self) -> SortKey {
        (self.hash, self.side, self.seq)
    }

    fn estimated_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .rows
                .iter()
                .map(|row| row.estimated_size())
                .sum::<usize>()
    }

    fn into_record(self) -> Record<OwnedRow> {
        let mut rows = self.rows.into_iter();
        let mut next = || rows.next().expect("missing row");
        match self.tag {
            TAG_INSERT => Record::Insert { new_row: next() },
            TAG_DELETE => Record::Delete { old_row: next() },
            _ => {
                let old_row = next();
                let new_row = next();
                Record::Update { old_row, new_row }
            }
        }
    }

    fn write_to(&self, writer: &mut impl Write) -> std::io::Result<()> {
        writer.write_all(&self.hash.to_le_bytes())?;
        writer.write_all(&[self.side, self.tag, self.rows.len() as u8])?;
        writer.write_all(&self.seq.to_le_bytes())?;
        for row in &self.rows {
            let bytes = row.value_serialize();
            writer.write_all(&(bytes.len() as u32).to_le_bytes())?;
            writer.write_all(&bytes)?;
        }
        Ok(())
    }
}

/// A sort that keeps at most about `threshold` bytes in memory, and writes sorted runs to
/// unlinked local files beyond.
struct ExternalSorter {
    threshold: usize,
    dir: PathBuf,
    data_types: Arc<[DataType]>,
    items: Vec<Item>,
    mem_bytes: usize,
    runs: Vec<Run>,
}

/// A sorted run in a file.
struct Run {
    file: File,
    len: usize,
}

impl ExternalSorter {
    fn new(params: &Params) -> Self {
        Self {
            threshold: params.threshold,
            dir: params.dir.clone(),
            data_types: params.data_types.clone(),
            items: Vec::new(),
            mem_bytes: 0,
            runs: Vec::new(),
        }
    }

    fn push(&mut self, item: Item) {
        self.mem_bytes += item.estimated_size();
        self.items.push(item);
    }

    fn is_full(&self) -> bool {
        self.mem_bytes > self.threshold
    }

    /// Pushes an item, from a blocking context.
    fn push_blocking(&mut self, item: Item) -> anyhow::Result<()> {
        self.push(item);
        if self.is_full() {
            self.spill_run()?;
        }
        Ok(())
    }

    /// Writes the items in memory as a sorted run.
    fn spill_run(&mut self) -> anyhow::Result<()> {
        let mut items = std::mem::take(&mut self.items);
        self.mem_bytes = 0;
        items.sort_unstable_by_key(Item::sort_key);
        let len = items.len();
        let file = write_run(&self.dir, items.into_iter().map(Ok))?;
        self.runs.push(Run { file, len });
        Ok(())
    }

    fn into_sorted(mut self) -> anyhow::Result<SortedIter> {
        if self.runs.is_empty() {
            let mut items = std::mem::take(&mut self.items);
            items.sort_unstable_by_key(Item::sort_key);
            return SortedIter::new(vec![Source::Memory(items.into_iter())]);
        }
        if !self.items.is_empty() {
            self.spill_run()?;
        }
        // Merge the runs in several passes when there are too many of them.
        let mut runs = std::mem::take(&mut self.runs);
        while runs.len() > MAX_MERGE_FAN_IN {
            let batch = runs.drain(..MAX_MERGE_FAN_IN).collect::<Vec<_>>();
            let len = batch.iter().map(|run| run.len).sum();
            let mut merged = self.merge(batch)?;
            let file = write_run(&self.dir, std::iter::from_fn(|| merged.next().transpose()))?;
            runs.push(Run { file, len });
        }
        self.merge(runs)
    }

    fn merge(&self, runs: Vec<Run>) -> anyhow::Result<SortedIter> {
        let sources = runs
            .into_iter()
            .map(|run| Source::Run(RunReader::new(run, self.data_types.clone())))
            .collect();
        SortedIter::new(sources)
    }
}

/// Writes the items to a new run file, and returns the file positioned at its start.
fn write_run(
    dir: &Path,
    items: impl Iterator<Item = anyhow::Result<Item>>,
) -> anyhow::Result<File> {
    let file = create_unlinked_file(dir)?;
    let mut writer = BufWriter::with_capacity(RUN_IO_BUFFER_SIZE, file);
    for item in items {
        item?
            .write_to(&mut writer)
            .context("failed to write a sink compaction spill file")?;
    }
    let mut file = writer
        .into_inner()
        .map_err(|e| e.into_error())
        .context("failed to write a sink compaction spill file")?;
    file.seek(SeekFrom::Start(0))?;
    Ok(file)
}

/// Creates a file in `dir` and removes its name at once: its space is freed when it is closed,
/// even if the process crashes.
fn create_unlinked_file(dir: &Path) -> anyhow::Result<File> {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    std::fs::create_dir_all(dir)
        .with_context(|| format!("failed to create spill directory {}", dir.display()))?;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let path = dir.join(format!(
        "sink-compaction-{}-{}-{}",
        std::process::id(),
        nanos,
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .with_context(|| format!("failed to create spill file {}", path.display()))?;
    std::fs::remove_file(&path)
        .with_context(|| format!("failed to unlink spill file {}", path.display()))?;
    Ok(file)
}

struct RunReader {
    reader: BufReader<File>,
    remaining: usize,
    deserializer: RowDeserializer<Arc<[DataType]>>,
    buf: Vec<u8>,
}

impl RunReader {
    fn new(run: Run, data_types: Arc<[DataType]>) -> Self {
        Self {
            reader: BufReader::with_capacity(RUN_IO_BUFFER_SIZE, run.file),
            remaining: run.len,
            deserializer: RowDeserializer::new(data_types),
            buf: Vec::new(),
        }
    }

    fn next(&mut self) -> anyhow::Result<Option<Item>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        self.remaining -= 1;
        let mut header = [0u8; 19];
        self.reader
            .read_exact(&mut header)
            .context("failed to read a sink compaction spill file")?;
        let hash = u64::from_le_bytes(header[0..8].try_into().unwrap());
        let (side, tag, row_count) = (header[8], header[9], header[10]);
        let seq = u64::from_le_bytes(header[11..19].try_into().unwrap());
        let mut rows = Vec::with_capacity(row_count as usize);
        for _ in 0..row_count {
            let mut len = [0u8; 4];
            self.reader.read_exact(&mut len)?;
            self.buf.resize(u32::from_le_bytes(len) as usize, 0);
            self.reader.read_exact(&mut self.buf)?;
            rows.push(self.deserializer.deserialize(&self.buf[..])?);
        }
        Ok(Some(Item {
            hash,
            side,
            seq,
            tag,
            rows,
        }))
    }
}

enum Source {
    Memory(std::vec::IntoIter<Item>),
    Run(RunReader),
}

impl Source {
    fn next(&mut self) -> anyhow::Result<Option<Item>> {
        match self {
            Source::Memory(iter) => Ok(iter.next()),
            Source::Run(reader) => reader.next(),
        }
    }
}

/// A k-way merge of sorted sources.
struct SortedIter {
    sources: Vec<Source>,
    heads: Vec<Option<Item>>,
    heap: BinaryHeap<Reverse<(SortKey, usize)>>,
}

impl SortedIter {
    fn new(mut sources: Vec<Source>) -> anyhow::Result<Self> {
        let mut heads = Vec::with_capacity(sources.len());
        let mut heap = BinaryHeap::with_capacity(sources.len());
        for (i, source) in sources.iter_mut().enumerate() {
            let head = source.next()?;
            if let Some(item) = &head {
                heap.push(Reverse((item.sort_key(), i)));
            }
            heads.push(head);
        }
        Ok(Self {
            sources,
            heads,
            heap,
        })
    }

    fn next(&mut self) -> anyhow::Result<Option<Item>> {
        let Some(Reverse((_, i))) = self.heap.pop() else {
            return Ok(None);
        };
        let item = self.heads[i].take().expect("head of a source in the heap");
        if let Some(next) = self.sources[i].next()? {
            self.heap.push(Reverse((next.sort_key(), i)));
            self.heads[i] = Some(next);
        }
        Ok(Some(item))
    }

    fn next_batch(&mut self, size: usize) -> anyhow::Result<Vec<Item>> {
        let mut batch = Vec::with_capacity(size);
        while batch.len() < size
            && let Some(item) = self.next()?
        {
            batch.push(item);
        }
        Ok(batch)
    }
}

#[cfg(test)]
mod tests;
