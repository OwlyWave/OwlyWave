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

//! The high cut into a sink whose job stores no copy of its input (`CREATE SINK s FROM v`, with
//! projections and filters only between the scan of the upstream table and the sink).
//!
//! There is nothing to compare the new version of the stream with, and storing one only for the
//! alteration would cost a copy of the table. Both versions are pure functions of one row of the
//! upstream table: during the switch epoch, the reconcile fragment reads that table at the
//! committed snapshot of the previous epoch, which is what the job in place has consumed,
//! computes both versions of each row and emits the difference, then passes the live input, which
//! holds the changes of the table after that snapshot, through the new expressions.

use std::collections::HashSet;

use risingwave_pb::catalog::PbTable;
use risingwave_pb::common::PbColumnOrder;
use risingwave_pb::expr::PbExprNode;
use risingwave_pb::expr::expr_node::RexNode;
use risingwave_pb::plan_common::PbColumnCatalog;
use risingwave_pb::stream_plan::reconcile_recompute::{PbChain, PbStep, step};
use risingwave_pb::stream_plan::stream_node::{NodeBody, StreamKind};
use risingwave_pb::stream_plan::{ReconcileRecompute, StreamScanNode, StreamScanType};

use super::canonical::{has_non_deterministic_function, is_cleaned};
use super::graph::{OpIdx, PlanGraph};
use crate::catalog::{ColumnDesc, ColumnId};
use crate::types::DataType;
use crate::util::sort_util::OrderType;

/// The operators between the scan of an upstream table and the input of a sink.
struct Chain<'a> {
    scan: &'a StreamScanNode,
    /// In the order of the stream.
    steps: Vec<step::Step>,
}

/// The chain that ends with the operator `top`, or why the stream is not a function of the rows
/// of one upstream table.
fn chain_of(graph: &PlanGraph, top: OpIdx) -> Result<Chain<'_>, String> {
    let mut steps = vec![];
    let mut cur = top;
    loop {
        let op = &graph.ops[cur];
        if op.node.stream_kind != StreamKind::Retract as i32 {
            return Err(format!(
                "{} does not emit a stream of inserts and deletes that a diff can follow",
                op.name
            ));
        }
        if has_non_deterministic_function(&op.node) {
            return Err(format!(
                "{} evaluates a non-deterministic function: what the sink received cannot be \
                 computed again",
                op.name
            ));
        }
        let (step, exprs): (_, Vec<&PbExprNode>) = match op.node.node_body.as_ref() {
            Some(NodeBody::Project(p)) => (
                step::Step::Project((**p).clone()),
                p.select_list.iter().collect(),
            ),
            Some(NodeBody::Filter(f)) => (
                step::Step::Filter((**f).clone()),
                f.search_condition.iter().collect(),
            ),
            Some(NodeBody::StreamScan(scan)) => {
                check_scan(scan)?;
                steps.reverse();
                return Ok(Chain { scan, steps });
            }
            _ => {
                return Err(format!(
                    "{} separates the sink from the upstream table: only projections and filters \
                     can be computed again row by row",
                    op.name
                ));
            }
        };
        if let Some(reason) = exprs.into_iter().find_map(expr_refusal) {
            return Err(format!("{} {reason}", op.name));
        }
        steps.push(step);
        let [input] = op.inputs.as_slice() else {
            return Err(format!("{} does not have one input", op.name));
        };
        cur = input.from;
    }
}

/// Why the result of an expression may differ from the one computed when the sink received the
/// row, or cannot be computed during a switch-over.
fn expr_refusal(expr: &PbExprNode) -> Option<String> {
    match expr.rex_node.as_ref()? {
        RexNode::InputRef(_) | RexNode::Constant(_) | RexNode::SecretRef(_) => None,
        RexNode::FuncCall(call) => call.children.iter().find_map(expr_refusal),
        RexNode::Udf(udf) if udf.link.is_some() => Some(format!(
            "calls the function {} of an external service: what the sink received cannot be \
             computed again reliably",
            udf.name
        )),
        RexNode::Udf(udf) => udf.children.iter().find_map(expr_refusal),
        RexNode::Now(_) => Some("depends on now()".to_owned()),
    }
}

fn check_scan(scan: &StreamScanNode) -> Result<(), String> {
    #[expect(deprecated)]
    let supported = matches!(
        scan.stream_scan_type(),
        StreamScanType::Backfill
            | StreamScanType::ArrangementBackfill
            | StreamScanType::SnapshotBackfill
    );
    if !supported {
        return Err(format!(
            "the upstream table is read by {}, which does not follow its committed snapshot in \
             this database",
            scan.stream_scan_type().as_str_name()
        ));
    }
    let desc = scan
        .table_desc
        .as_ref()
        .ok_or("the scan of the upstream table has no table description")?;
    if desc.retention_seconds.is_some() || scan.arrangement_table.as_ref().is_some_and(is_cleaned) {
        return Err(
            "the upstream table forgets rows by TTL or watermark: what the sink received cannot \
             be computed again"
                .to_owned(),
        );
    }
    if desc.vnode_col_idx_in_pk.is_some() {
        return Err("the upstream table is distributed by a vnode column".to_owned());
    }
    Ok(())
}

impl Chain<'_> {
    /// The column of the upstream table that the output column `output` copies, if it does.
    fn source_column(&self, output: u32) -> Option<i32> {
        let mut idx = output;
        for step in self.steps.iter().rev() {
            if let step::Step::Project(project) = step {
                match project.select_list.get(idx as usize)?.rex_node.as_ref()? {
                    RexNode::InputRef(i) => idx = *i,
                    _ => return None,
                }
            }
        }
        let read = *self.scan.output_indices.get(idx as usize)?;
        self.scan.upstream_column_ids.get(read as usize).copied()
    }

    /// The chain over a read of the columns `column_ids`.
    fn over(&self, column_ids: &[i32]) -> Result<PbChain, String> {
        let scan_output_indices = self
            .scan
            .output_indices
            .iter()
            .map(|&i| {
                let id = self.scan.upstream_column_ids.get(i as usize)?;
                column_ids.iter().position(|c| c == id).map(|p| p as u32)
            })
            .collect::<Option<Vec<_>>>()
            .ok_or("the scan outputs a column that it does not read")?;
        Ok(PbChain {
            scan_output_indices,
            steps: self
                .steps
                .iter()
                .map(|s| PbStep {
                    step: Some(s.clone()),
                })
                .collect(),
        })
    }
}

/// How both versions of the input of a sink, the outputs of `old_top` in place and of `new_top` in
/// the new plan, are computed from the upstream table, with the format of the (empty) staging
/// table, distributed like the upstream table; or why they cannot be.
pub(super) fn recompute_input(
    old: &PlanGraph,
    old_top: OpIdx,
    new: &PlanGraph,
    new_top: OpIdx,
) -> Result<(PbTable, ReconcileRecompute), String> {
    let old_chain = chain_of(old, old_top)?;
    let new_chain = chain_of(new, new_top)?;
    if old_chain.scan.table_id != new_chain.scan.table_id {
        return Err(format!(
            "the new query reads table {} instead of table {}",
            new_chain.scan.table_id, old_chain.scan.table_id
        ));
    }
    let table_desc = new_chain
        .scan
        .table_desc
        .clone()
        .ok_or("the scan of the upstream table has no table description")?;

    // The rows are decoded once, with the types of the new plan: the old expressions must have been
    // planned on the same ones (a type widened in place keeps the identifier of the column).
    let column_type = |chain: &Chain<'_>, id: i32| {
        let desc = chain.scan.table_desc.as_ref()?;
        let column = desc.columns.iter().find(|c| c.column_id == id)?;
        column.column_type.as_ref().map(DataType::from)
    };
    for &id in &old_chain.scan.upstream_column_ids {
        let (old_type, new_type) = (column_type(&old_chain, id), column_type(&new_chain, id));
        if new_type.is_some() && old_type != new_type {
            return Err(format!(
                "the type of the column {id} of the upstream table changed since the sink was planned"
            ));
        }
    }

    // The columns that either version reads.
    let mut column_ids = vec![];
    let mut seen = HashSet::new();
    for id in old_chain
        .scan
        .upstream_column_ids
        .iter()
        .chain(&new_chain.scan.upstream_column_ids)
    {
        if seen.insert(*id) {
            if !table_desc.columns.iter().any(|c| c.column_id == *id) {
                return Err(format!(
                    "column {id} of the upstream table no longer exists"
                ));
            }
            column_ids.push(*id);
        }
    }

    // Both versions of a row must have the same stream key, copied from the same columns:
    // otherwise the new version of a row could take the key of the old version of another one, and
    // the order in which their changes reach the target would matter.
    let new_node = &new.ops[new_top].node;
    for &key in &new_node.stream_key {
        let source = new_chain.source_column(key);
        if source.is_none() || source != old_chain.source_column(key) {
            return Err(
                "the stream key of the sink is not copied from the same columns of the upstream \
                 table before and after"
                    .to_owned(),
            );
        }
    }

    // The live changes of a row must go through the reconcile actor that reads the row, after its
    // diff: the stream is partitioned like the upstream table.
    let distribution_key = table_desc
        .dist_key_in_pk_indices
        .iter()
        .map(|&i| {
            let column = table_desc.pk.get(i as usize)?.column_index;
            let id = table_desc.columns.get(column as usize)?.column_id;
            (0..new_node.fields.len() as u32)
                .find(|&output| new_chain.source_column(output) == Some(id))
                .map(|output| output as i32)
        })
        .collect::<Option<Vec<_>>>()
        .ok_or("the distribution key of the upstream table is not part of the input of the sink")?;

    let columns = new_node
        .fields
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let data_type = field.data_type.as_ref().map(DataType::from)?;
            Some(PbColumnCatalog {
                column_desc: Some(
                    ColumnDesc::named(field.name.clone(), ColumnId::new(i as i32), data_type)
                        .to_protobuf(),
                ),
                is_hidden: false,
            })
        })
        .collect::<Option<Vec<_>>>()
        .ok_or("a column of the input of the sink has no type")?;
    let mut pk: Vec<u32> = new_node.stream_key.clone();
    for &i in &distribution_key {
        if !pk.contains(&(i as u32)) {
            pk.push(i as u32);
        }
    }
    let staging_format = PbTable {
        value_indices: (0..columns.len() as i32).collect(),
        columns,
        dist_key_in_pk: distribution_key
            .iter()
            .filter_map(|&d| pk.iter().position(|&p| p == d as u32))
            .map(|p| p as i32)
            .collect(),
        pk: pk
            .into_iter()
            .map(|i| PbColumnOrder {
                column_index: i,
                order_type: Some(OrderType::ascending().to_protobuf()),
            })
            .collect(),
        distribution_key,
        ..Default::default()
    };
    Ok((
        staging_format,
        ReconcileRecompute {
            old_chain: Some(old_chain.over(&column_ids)?),
            new_chain: Some(new_chain.over(&column_ids)?),
            table_desc: Some(table_desc),
            column_ids,
        },
    ))
}
