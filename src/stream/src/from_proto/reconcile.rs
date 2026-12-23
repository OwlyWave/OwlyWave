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

use std::sync::Arc;

use risingwave_common::bitmap::Bitmap;
use risingwave_common::catalog::ColumnId;
use risingwave_pb::stream_plan::{ReconcileNode, ReconcileSide as PbReconcileSide};
use risingwave_storage::StateStore;
use risingwave_storage::table::batch_table::BatchTable;

use super::ExecutorBuilder;
use crate::error::StreamResult;
use crate::executor::{Executor, ReconcileExecutor, ReconcileSide};
use crate::task::ExecutorParams;

pub struct ReconcileExecutorBuilder;

impl_stream_node_body!(Reconcile(ReconcileNode) => ReconcileExecutorBuilder);

fn build_side<S: StateStore>(
    side: &PbReconcileSide,
    store: S,
    vnodes: Option<Arc<Bitmap>>,
) -> StreamResult<ReconcileSide<S>> {
    let column_ids = side.column_ids.iter().map(ColumnId::from).collect();
    let table = BatchTable::new_partial(store, column_ids, vnodes, side.get_table_desc()?);
    let output_indices = side.output_indices.iter().map(|&i| i as usize).collect();
    ReconcileSide::new(table, output_indices)
}

impl ExecutorBuilder for ReconcileExecutorBuilder {
    type Node = ReconcileNode;

    async fn new_boxed_executor(
        params: ExecutorParams,
        node: &Self::Node,
        store: impl StateStore,
    ) -> StreamResult<Executor> {
        let [input]: [_; 1] = params.input.try_into().unwrap();
        let vnodes = Some(Arc::new(params.vnode_bitmap));
        let old_copy = build_side(node.get_old_copy()?, store.clone(), vnodes.clone())?;
        let new_copy = build_side(node.get_new_copy()?, store, vnodes)?;
        let exec = ReconcileExecutor::new(
            params.actor_context,
            input,
            old_copy,
            new_copy,
            params.config.developer.chunk_size,
            node.merge_at_first_barrier,
            node.widen_old_copy,
        )?;
        Ok((params.info, exec).into())
    }
}
