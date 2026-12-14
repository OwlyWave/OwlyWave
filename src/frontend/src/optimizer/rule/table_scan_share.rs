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

//! Sharing, at the end of the streaming optimizer, of the scans of the same table in one job
//! (`streaming_share_table_scans`).
//!
//! A job that reads a table `k` times (a view expanded several times, a self join, the branches
//! of a union) backfills it `k` times: `k` reads of its snapshot, `k` backfill states, `k`
//! streams of its changes. [`share_table_scans`] replaces the scans of one table with one scan of
//! the union of their columns under a share:
//!
//! ```text
//! Join                          Join
//! ├─Scan(t, [a, b], b > 1)      ├─Project(a, b) <- Filter(b > 1) <- Share ─┐
//! └─Agg                    =>   └─Agg                                      ├─ Scan(t, [a, b, c])
//!   └─Scan(t, [a, c])             └─Project(a, c) <- Share ────────────────┘
//! ```
//!
//! - the shared scan keeps the conjuncts that every scan has; the other conjuncts of a scan are
//!   applied by its own filter above the share (a backfill reads every row of the table whatever
//!   the filter above it);
//! - a scan whose predicate reads the first column of the primary key may be read by a range of
//!   keys instead of in full: it is only shared with the scans that have the same predicate;
//! - a scan `FOR SYSTEM_TIME AS OF` (the lookup side of a temporal join) and a scan that is
//!   already the input of a share are left as they are;
//! - only the scans of a table whose stored size (key and value bytes of the storage
//!   statistics, as in `rw_catalog.rw_table_stats`) reaches `streaming_share_table_scans_min_mb`
//!   are shared; without statistics they are not. The decision for each table read several times
//!   is logged and is a notice of the statement (`CREATE`, `EXPLAIN`).
//!
//! Correctness: each consumer reads, from the share, the rows and the changes of the table at the
//! same epochs as from its own scan, projected on its columns and filtered by its own conjuncts
//! (a row filter commutes with the projection of columns that it does not read).
//!
//! Cost: one backfill instead of `k`, and the changes of the table are received once. A share
//! is a fragment boundary: each consumer reads it through a no-shuffle exchange, in a fragment
//! of its own when it shuffles the rows (its projection and its filter run there), and the
//! shared scan reads the union of the columns.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use itertools::Itertools;
use risingwave_common::util::iter_util::ZipEqFast;

use super::prelude::PlanRef;
use crate::expr::{Expr, ExprImpl, ExprRewriter, InputRef};
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{
    LogicalFilter, LogicalProject, LogicalScan, LogicalShare, PlanNodeId,
};
use crate::utils::Condition;

/// Shares the scans of `plan` that read the same table (see the module documentation). Returns
/// the new plan and the number of scans replaced with a consumer of a shared scan; with none,
/// `plan` itself is returned.
pub fn share_table_scans(plan: PlanRef) -> (PlanRef, usize) {
    let mut scans = vec![];
    collect_scans(&plan, false, &mut HashSet::new(), &mut scans);

    // The scans of each table that may share one scan, in the order of the traversal.
    let mut groups: BTreeMap<String, Vec<PlanRef>> = BTreeMap::new();
    for node in scans {
        let Some(scan) = node.as_logical_scan() else {
            continue;
        };
        if scan.as_of().is_some() {
            continue;
        }
        let table = scan.table();
        // A predicate on the first primary key column may become a range of keys.
        let ranged = table.pk().first().is_some_and(|order| {
            scan.predicate()
                .collect_input_refs(table.columns().len())
                .contains(order.column_index)
        });
        let key = format!(
            "{} {} {:?} {}",
            table.id,
            scan.cross_database(),
            scan.table_scan_stream_key(),
            if ranged {
                format!("{:?}", scan.predicate())
            } else {
                String::new()
            }
        );
        groups.entry(key).or_default().push(node);
    }

    let ctx = plan.ctx();
    let min_bytes = (ctx
        .session_ctx()
        .config()
        .streaming_share_table_scans_min_mb() as u64)
        << 20;
    let mut replacements: HashMap<PlanNodeId, PlanRef> = HashMap::new();
    for group in groups.into_values().filter(|group| group.len() >= 2) {
        let scans = group
            .iter()
            .map(|node| node.as_logical_scan().expect("a scan"))
            .collect_vec();
        // Only a table whose stored size, by the storage statistics, reaches the threshold: one
        // more fragment is not worth the backfill of a small table. Without statistics the size
        // is unknown and the scans are left as they are (a threshold of 0 shares every table).
        let table = scans[0].table();
        let stored_bytes = {
            let reader = ctx.session_ctx().env().catalog_reader().read_guard();
            reader
                .table_stats()
                .table_stats
                .get(&table.id)
                .map(|stats| (stats.total_key_size + stats.total_value_size).max(0) as u64)
        };
        let shared = min_bytes == 0 || stored_bytes.is_some_and(|bytes| bytes >= min_bytes);
        let decision = format!(
            "streaming_share_table_scans: the {} scans of \"{}\" ({}) {}",
            scans.len(),
            table.name(),
            match stored_bytes {
                Some(bytes) => format!("{} MB stored", bytes >> 20),
                None => "no storage statistics".to_owned(),
            },
            if shared {
                "read one shared scan".to_owned()
            } else {
                format!(
                    "are left as they are (streaming_share_table_scans_min_mb = {})",
                    min_bytes >> 20
                )
            },
        );
        tracing::info!("{decision}");
        ctx.warn_to_user(decision);
        if !shared {
            continue;
        }
        // The conjuncts that every scan has stay in the shared scan.
        let common: Vec<ExprImpl> = scans[0]
            .predicate()
            .conjunctions
            .iter()
            .filter(|conjunct| {
                scans[1..]
                    .iter()
                    .all(|scan| scan.predicate().conjunctions.contains(conjunct))
            })
            .cloned()
            .collect();
        let residual = |scan: &LogicalScan| -> Vec<ExprImpl> {
            scan.predicate()
                .conjunctions
                .iter()
                .filter(|conjunct| !common.contains(conjunct))
                .cloned()
                .collect()
        };
        // The columns of the table that the shared scan outputs: those of every scan, and those
        // that the conjuncts left to the consumers read.
        let table_len = scans[0].table().columns().len();
        let mut columns: BTreeSet<usize> = BTreeSet::new();
        for scan in &scans {
            columns.extend(scan.output_col_idx().iter().copied());
            for conjunct in residual(scan) {
                columns.extend(conjunct.collect_input_refs(table_len).ones());
            }
        }
        let columns = columns.into_iter().collect_vec();
        let position = |column: usize| columns.iter().position(|&c| c == column).expect("kept");
        let shared: PlanRef = scans[0]
            .clone_with_output_indices(columns.clone())
            .clone_with_predicate(Condition {
                conjunctions: common.clone(),
            })
            .into();
        let share = LogicalShare::create(shared);
        for (node, scan) in group.iter().zip_eq_fast(scans.iter()) {
            let mut consumer = share.clone();
            let residual = residual(scan);
            if !residual.is_empty() {
                // From the columns of the table to the output of the shared scan.
                let mut mapper = TableColumns {
                    position: &position,
                };
                let conjunctions = residual
                    .into_iter()
                    .map(|conjunct| mapper.rewrite_expr(conjunct))
                    .collect();
                consumer = LogicalFilter::create(consumer, Condition { conjunctions });
            }
            let exprs = scan
                .output_col_idx()
                .iter()
                .map(|&column| {
                    let index = position(column);
                    InputRef::new(index, share.schema().fields()[index].data_type()).into()
                })
                .collect();
            replacements.insert(node.id(), LogicalProject::create(consumer, exprs));
        }
    }
    if replacements.is_empty() {
        return (plan, 0);
    }
    let count = replacements.len();
    (replace(&plan, &replacements, &mut HashMap::new()), count)
}

struct TableColumns<'a> {
    position: &'a dyn Fn(usize) -> usize,
}

impl ExprRewriter for TableColumns<'_> {
    fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
        InputRef::new((self.position)(input_ref.index()), input_ref.return_type()).into()
    }
}

/// The scans of the plan, each once, except those that are the input of a share.
fn collect_scans(
    plan: &PlanRef,
    below_share: bool,
    visited: &mut HashSet<PlanNodeId>,
    scans: &mut Vec<PlanRef>,
) {
    if !visited.insert(plan.id()) {
        return;
    }
    if plan.as_logical_scan().is_some() {
        if !below_share {
            scans.push(plan.clone());
        }
        return;
    }
    let is_share = plan.as_logical_share().is_some();
    for input in plan.inputs() {
        collect_scans(&input, is_share, visited, scans);
    }
}

fn replace(
    plan: &PlanRef,
    replacements: &HashMap<PlanNodeId, PlanRef>,
    done: &mut HashMap<PlanNodeId, PlanRef>,
) -> PlanRef {
    if let Some(replacement) = replacements.get(&plan.id()) {
        return replacement.clone();
    }
    if let Some(done) = done.get(&plan.id()) {
        return done.clone();
    }
    let inputs = plan.inputs();
    let new_inputs = inputs
        .iter()
        .map(|input| replace(input, replacements, done))
        .collect_vec();
    let result = if inputs
        .iter()
        .zip_eq_fast(new_inputs.iter())
        .all(|(a, b)| a.id() == b.id())
    {
        plan.clone()
    } else {
        plan.clone_root_with_inputs(&new_inputs)
    };
    done.insert(plan.id(), result.clone());
    result
}
