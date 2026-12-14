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

//! The spilled compaction must emit exactly the chunks of the in-memory compaction.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::AtomicUsize;

use futures::StreamExt;
use itertools::Itertools;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use risingwave_common::array::{Op, StreamChunk};
use risingwave_common::catalog::{ColumnCatalog, ColumnDesc, ColumnId, Field, Schema};
use risingwave_common::config::StreamingConfig;
use risingwave_common::row::OwnedRow;
use risingwave_common::types::{DataType, Decimal, ScalarImpl};
use risingwave_common::util::epoch::test_epoch;
use risingwave_connector::sink::catalog::SinkType;
use risingwave_connector::sink::{
    SINK_USER_FORCE_COMPACTION, SINK_USER_PRESERVE_ROW_LEVEL_CHANGES, SinkParam, SinkWriterParam,
    build_sink,
};
use risingwave_pb::stream_plan::stream_node::StreamKind;

use super::super::SinkExecutor;
use super::*;
use crate::common::log_store_impl::in_mem::BoundedInMemLogStoreFactory;
use crate::executor::test_utils::MockSource;
use crate::executor::{ActorContext, Barrier, Execute, Executor, ExecutorInfo, Message};

/// Number of epochs compacted from disk, to check that the tests do spill.
pub(super) static SPILLED_EPOCHS: AtomicUsize = AtomicUsize::new(0);

/// Small output chunks, to cover chunk boundaries and update pairs across them.
const CHUNK_SIZE: usize = 5;

fn data_types() -> Vec<DataType> {
    vec![
        DataType::Int64,
        DataType::Int64,
        DataType::Int64,
        DataType::Decimal,
        DataType::Varchar,
    ]
}

#[derive(Clone, Debug)]
struct Case {
    sink_type: SinkType,
    stream_key: Vec<usize>,
    downstream_pk: Option<Vec<usize>>,
    force_compaction: bool,
    preserve_row_level_changes: bool,
}

/// Every configuration of the sink executor that reorders the records of an epoch.
fn cases() -> Vec<Case> {
    let case =
        |sink_type, stream_key: &[usize], downstream_pk: Option<&[usize]>, force, keep| Case {
            sink_type,
            stream_key: stream_key.to_vec(),
            downstream_pk: downstream_pk.map(<[usize]>::to_vec),
            force_compaction: force,
            preserve_row_level_changes: keep,
        };
    let mut cases = vec![];
    for sink_type in [SinkType::Upsert, SinkType::Retract] {
        // The sink pk does not cover the stream key, and an update may change it.
        cases.push(case(sink_type, &[0, 1], Some(&[0, 2]), false, false));
        // The sink pk is not unique: inconsistencies are reported and tolerated.
        cases.push(case(sink_type, &[0, 1], Some(&[2]), false, false));
        // `force_compaction` with a sink pk that covers the stream key.
        cases.push(case(sink_type, &[0], Some(&[0]), true, false));
        cases.push(case(sink_type, &[0], Some(&[0, 1]), true, false));
        // The target table keeps its own conflict semantics.
        cases.push(case(sink_type, &[0, 1], Some(&[0, 2]), false, true));
        cases.push(case(sink_type, &[0, 1], Some(&[2]), true, true));
        // No sink pk.
        cases.push(case(sink_type, &[0, 1], None, false, false));
    }
    cases
}

fn decimal(s: &str) -> ScalarImpl {
    ScalarImpl::Decimal(Decimal::from_str(s).unwrap())
}

/// A random row for the given stream key values. The values are drawn from small domains, so
/// that sink pks collide and updates are sometimes no-ops, including `1.0` to `1.00`, which are
/// equal.
fn random_row(rng: &mut StdRng, stream_key: &[usize], key: &[i64]) -> OwnedRow {
    let mut datums = vec![
        Some(ScalarImpl::Int64(rng.random_range(0..6))),
        Some(ScalarImpl::Int64(rng.random_range(0..3))),
        Some(ScalarImpl::Int64(rng.random_range(0..3))),
        match rng.random_range(0..4) {
            0 => None,
            1 => Some(decimal("1.0")),
            2 => Some(decimal("1.00")),
            _ => Some(decimal("-2.5")),
        },
        match rng.random_range(0..3) {
            0 => None,
            1 => Some(ScalarImpl::Utf8("a".into())),
            _ => Some(ScalarImpl::Utf8("long value ✓".into())),
        },
    ];
    for (i, &col) in stream_key.iter().enumerate() {
        datums[col] = Some(ScalarImpl::Int64(key[i]));
    }
    OwnedRow::new(datums)
}

/// A random stream, consistent on the stream key, of `epochs` epochs.
fn random_input(rng: &mut StdRng, stream_key: &[usize], epochs: u64) -> Vec<Message> {
    let data_types = data_types();
    let mut state: BTreeMap<Vec<i64>, OwnedRow> = BTreeMap::new();
    let mut messages = vec![Message::Barrier(Barrier::new_test_barrier(test_epoch(1)))];
    for epoch in 2..epochs + 2 {
        for _ in 0..rng.random_range(1..10) {
            let mut rows: Vec<(Op, OwnedRow)> = vec![];
            for _ in 0..rng.random_range(1..12) {
                let key = (0..stream_key.len())
                    .map(|_| rng.random_range(0..6))
                    .collect_vec();
                match state.get(&key).cloned() {
                    None => {
                        let row = random_row(rng, stream_key, &key);
                        state.insert(key, row.clone());
                        rows.push((Op::Insert, row));
                    }
                    Some(old) if rng.random_bool(0.4) => {
                        state.remove(&key);
                        rows.push((Op::Delete, old));
                    }
                    Some(old) => {
                        let new = if rng.random_bool(0.2) {
                            old.clone()
                        } else {
                            random_row(rng, stream_key, &key)
                        };
                        state.insert(key, new.clone());
                        rows.push((Op::UpdateDelete, old));
                        rows.push((Op::UpdateInsert, new));
                    }
                }
            }
            messages.push(Message::Chunk(StreamChunk::from_rows(&rows, &data_types)));
        }
        messages.push(Message::Barrier(Barrier::new_test_barrier(test_epoch(
            epoch,
        ))));
    }
    messages
}

/// Runs a sink executor and returns its output chunks, epoch by epoch.
async fn run_sink(case: &Case, input: Vec<Message>, threshold: usize) -> Vec<Vec<StreamChunk>> {
    let data_types = data_types();
    let columns = data_types
        .iter()
        .enumerate()
        .map(|(i, data_type)| ColumnCatalog {
            column_desc: ColumnDesc::unnamed(ColumnId::new(i as i32), data_type.clone()),
            is_hidden: false,
        })
        .collect_vec();
    let schema: Schema = columns
        .iter()
        .map(|column| Field::from(column.column_desc.clone()))
        .collect();
    let num_barriers = input.iter().filter(|msg| msg.is_barrier()).count();

    let source = Executor::new(
        ExecutorInfo {
            stream_kind: StreamKind::Retract,
            ..ExecutorInfo::for_test(
                schema.clone(),
                case.stream_key.clone(),
                "MockSource".to_owned(),
                0,
            )
        },
        MockSource::with_messages(input).boxed(),
    );
    let mut properties = maplit::btreemap! { "connector".into() => "blackhole".into() };
    if case.force_compaction {
        properties.insert(SINK_USER_FORCE_COMPACTION.into(), "true".into());
    }
    if case.preserve_row_level_changes {
        properties.insert(SINK_USER_PRESERVE_ROW_LEVEL_CHANGES.into(), "true".into());
    }
    let sink_param = SinkParam {
        sink_id: 0.into(),
        sink_name: "test".into(),
        properties,
        columns: columns.iter().map(|col| col.column_desc.clone()).collect(),
        downstream_pk: case.downstream_pk.clone(),
        sink_type: case.sink_type,
        ignore_delete: false,
        format_desc: None,
        db_name: "test".into(),
        sink_from_name: "test".into(),
    };
    let info = ExecutorInfo::for_test(
        schema,
        case.stream_key.clone(),
        "SinkExecutor".to_owned(),
        0,
    );
    let sink = build_sink(sink_param.clone()).unwrap();
    let mut config = StreamingConfig::default();
    config.developer.sink_compaction_spill_threshold_bytes = threshold;
    let mut executor = SinkExecutor::new(
        ActorContext::for_test_with_config(0, config),
        info,
        source,
        SinkWriterParam::for_test(),
        sink,
        sink_param,
        columns,
        BoundedInMemLogStoreFactory::for_test(1),
        CHUNK_SIZE,
        data_types,
        None,
    )
    .unwrap()
    .boxed()
    .execute();

    let mut output = vec![];
    for _ in 0..num_barriers {
        let mut epoch = vec![];
        loop {
            match executor.next().await.unwrap().unwrap() {
                Message::Chunk(chunk) => epoch.push(chunk),
                Message::Barrier(_) => break,
                Message::Watermark(_) => unreachable!(),
            }
        }
        output.push(epoch);
    }
    output
}

async fn assert_same_output(case: &Case, input: Vec<Message>, threshold: usize) {
    let expected = run_sink(case, input.clone(), 0).await;
    let actual = run_sink(case, input, threshold).await;
    assert_eq!(
        expected.len(),
        actual.len(),
        "{case:?}, threshold {threshold}"
    );
    for (epoch, (expected, actual)) in expected.iter().zip_eq(&actual).enumerate() {
        assert_eq!(
            expected,
            actual,
            "{case:?}, threshold {threshold}, epoch {epoch}\nexpected:\n{}\nactual:\n{}",
            expected
                .iter()
                .map(|c| c.to_pretty().to_string())
                .join("\n"),
            actual.iter().map(|c| c.to_pretty().to_string()).join("\n"),
        );
    }
}

/// Seeded random streams, compacted in memory and from disk: same chunks. The thresholds range
/// from one run per row to a few runs per epoch.
#[tokio::test]
async fn test_spilled_compaction_matches_in_memory() {
    let spilled_before = SPILLED_EPOCHS.load(Ordering::Relaxed);
    let mut rng = StdRng::seed_from_u64(0x5eed_c0de);
    let mut runs = 0;
    for case in cases() {
        for seed in 0..24 {
            let threshold = match seed % 3 {
                0 => 1,
                1 => 2 << 10,
                _ => 16 << 10,
            };
            let input = random_input(&mut rng, &case.stream_key, 3);
            assert_same_output(&case, input, threshold).await;
            runs += 1;
        }
    }
    assert!(runs > 0);
    assert!(SPILLED_EPOCHS.load(Ordering::Relaxed) > spilled_before);
}

/// An epoch with more runs than one merge pass takes (`MAX_MERGE_FAN_IN`).
#[tokio::test]
async fn test_spilled_compaction_multi_pass_merge() {
    let mut rng = StdRng::seed_from_u64(7);
    for case in cases().into_iter().take(2) {
        let mut input = vec![Message::Barrier(Barrier::new_test_barrier(test_epoch(1)))];
        let mut epoch = random_input(&mut rng, &case.stream_key, 30);
        // Merge the 30 epochs into one: the stream stays consistent on the stream key.
        epoch.retain(|msg| !msg.is_barrier());
        assert!(epoch.len() > MAX_MERGE_FAN_IN);
        input.extend(epoch);
        input.push(Message::Barrier(Barrier::new_test_barrier(test_epoch(2))));
        assert_same_output(&case, input, 1).await;
    }
}

/// Below the threshold, nothing spills.
#[tokio::test]
async fn test_no_spill_below_threshold() {
    let config = SpillConfig::new(1 << 30, StreamKind::Retract).unwrap();
    let mut spill = EpochSpill::new(
        config,
        SinkType::Upsert,
        &[0],
        Some(&[0]),
        CHUNK_SIZE,
        &data_types(),
        false,
    );
    let mut buffer = EstimatedVec::new();
    let mut rng = StdRng::seed_from_u64(1);
    for msg in random_input(&mut rng, &[0], 1) {
        if let Message::Chunk(chunk) = msg {
            buffer.push(chunk);
            spill.on_chunk(&mut buffer).await.unwrap();
        }
    }
    assert!(!spill.is_spilling());
    assert!(buffer.estimated_size() > 0);
}

/// Spilling is disabled by a zero threshold and for upsert inputs.
#[test]
fn test_spill_config() {
    assert!(SpillConfig::new(0, StreamKind::Retract).is_none());
    assert!(SpillConfig::new(1, StreamKind::Upsert).is_none());
    assert!(SpillConfig::new(1, StreamKind::Retract).is_some());
    assert!(SpillConfig::new(1, StreamKind::AppendOnly).is_some());
}
