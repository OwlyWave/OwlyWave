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

//! Planning of the switch-over of an in-place alteration (section 6.2 of the design, lot 3).
//!
//! When the shadow job has caught up, the meta service computes the impact plan again on its
//! own view of the fragments ([`AlterPlanDiff::plan_switch`]), checks that the shadow job in
//! place is the shadow of that plan, and derives what the switch barriers do:
//!
//! - the fragments of the view replaced by the shadow stop;
//! - the recomputed fragments of the shadow job are adopted by the view, with their state
//!   tables;
//! - the staging fragment stops, and a reconcile fragment ([`SwitchPlan::reconcile_node`]),
//!   distributed like the staging fragment, is put on the edge of the high cut: it merges the
//!   stored copy with the staging table and emits the diff to the kept consumer, then passes
//!   the live stream of the adopted producer through;
//! - a second barrier replaces the reconcile fragment with the direct edge of the new plan
//!   from the producer to the consumer.
//!
//! The kept fragments never restart. Cases that this first version cannot switch safely are
//! refused with a reason, before anything is changed.

use std::collections::{BTreeSet, HashMap, HashSet};

use risingwave_pb::catalog::{PbSinkType, PbTable};
use risingwave_pb::meta::list_table_fragments_response::{FragmentInfo, TableFragmentInfo};
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::{
    DispatchStrategy, DispatcherType, PbStreamFragmentGraph, ReconcileNode, ReconcileSide,
    StreamNode,
};

use super::canonical::{is_cleaned, is_time_dependent};
use super::shadow::{ShadowFragmentRole, ShadowOptions, ShadowPlan, ShadowRefusal};
use super::{AlterPlanDiff, FragmentStatus, PlanGraph};
use crate::catalog::TableDesc;
use crate::hash::VnodeCountCompat;
use crate::util::stream_graph_visitor::{visit_stream_node, visit_stream_node_tables_inner};

type Result<T> = std::result::Result<T, ShadowRefusal>;

macro_rules! refuse {
    ($($arg:tt)*) => {
        ShadowRefusal(format!($($arg)*))
    };
}

/// What the switch-over of an in-place alteration does, with the global ids of the meta
/// service.
#[derive(Debug, Clone)]
pub struct SwitchPlan {
    /// The impact plan, computed again on the fragments in place.
    pub diff: AlterPlanDiff,
    /// The shadow of the impact plan, as built when the shadow job was created.
    pub shadow: ShadowPlan,
    /// Fragments of the view that stop at the switch barrier.
    pub replaced_fragments: Vec<u32>,
    /// Fragments of the view that keep running, with their actors and state.
    pub kept_fragments: Vec<u32>,
    /// Fragments of the shadow job adopted by the view (the staging fragment excluded).
    pub adopted_fragments: Vec<u32>,
    /// The fragment of the shadow job that materializes the staging table. It stops at the
    /// switch barrier.
    pub staging_fragment: u32,
    /// The adopted fragment whose output is the high cut.
    pub producer_fragment: u32,
    /// The kept fragment that consumes the high cut and absorbs the diff.
    pub consumer_fragment: u32,
    /// The replaced fragment that fed the consumer before the switch.
    pub old_producer_fragment: u32,
    /// Edge from the producer to the staging fragment in place: the reconcile fragment takes
    /// the place of the staging fragment, with the same distribution.
    pub staging_strategy: DispatchStrategy,
    /// Edge of the high cut in the new plan: from the reconcile fragment to the consumer
    /// during the switch, then from the producer to the consumer.
    pub high_cut_strategy: DispatchStrategy,
    /// Root node of the reconcile fragment: the node of the staging fragment, with the
    /// `Materialize` of the staging table replaced by a `Reconcile` of the stored copy and of
    /// the staging table.
    pub reconcile_node: StreamNode,
    /// The table holding the old version of the stream of the high cut.
    pub stored_copy_table_id: u32,
    /// The staging table: the table of the shadow job.
    pub staging_table_id: u32,
    /// State tables of the replaced fragments, dropped once the switch is committed. A stored
    /// copy on the producer side is among them: it is read by the reconciliation, then dropped.
    pub dropped_state_table_ids: Vec<u32>,
    /// State tables of the adopted fragments, which now belong to the view.
    pub adopted_state_table_ids: Vec<u32>,
}

fn fragment_node(fragment: &FragmentInfo) -> Result<&StreamNode> {
    fragment
        .actors
        .first()
        .and_then(|actor| actor.node.as_ref())
        .ok_or_else(|| refuse!("fragment {} has no actor in place", fragment.id))
}

/// Ids of the tables of a fragment node: internal tables only, or all tables including the
/// table of a materialized view.
fn tables_of(node: &StreamNode, internal_only: bool) -> Vec<PbTable> {
    let mut node = node.clone();
    let mut tables = Vec::new();
    visit_stream_node_tables_inner(&mut node, internal_only, true, |table, _| {
        tables.push(table.clone())
    });
    tables
}

/// Variant names of the nodes of a tree, depth first, with the leaves that receive an edge
/// (`Exchange` in a planned graph, `Merge` in place) under one name.
fn shape(node: &StreamNode) -> Vec<String> {
    let mut names = Vec::new();
    visit_stream_node(node, |n| {
        names.push(match n.node_body.as_ref() {
            Some(NodeBody::Exchange(_)) if n.input.is_empty() => "Merge".to_owned(),
            Some(body) => body.to_string(),
            None => "?".to_owned(),
        })
    });
    names
}

/// The node at `path` (input indices from the root) of a tree.
fn node_at<'a>(mut node: &'a StreamNode, path: &[u32]) -> Option<&'a StreamNode> {
    for &i in path {
        node = node.input.get(i as usize)?;
    }
    Some(node)
}

/// The dispatch strategies of the fragments of a job in place, keyed by
/// `(upstream fragment, downstream fragment)`.
fn job_edges(job: &TableFragmentInfo) -> HashMap<(u32, u32), DispatchStrategy> {
    let mut edges = HashMap::new();
    for fragment in &job.fragments {
        for actor in fragment.actors.iter().take(1) {
            for d in &actor.dispatcher {
                edges.insert(
                    (fragment.id.as_raw_id(), d.dispatcher_id.as_raw_id()),
                    DispatchStrategy {
                        r#type: d.r#type,
                        dist_key_indices: d.dist_key_indices.clone(),
                        output_mapping: d.output_mapping.clone(),
                    },
                );
            }
        }
    }
    edges
}

/// Builds one side of a reconcile node: all the columns of `table`, in order.
fn reconcile_side(table: &PbTable) -> Result<ReconcileSide> {
    let table_desc = TableDesc::from_pb_table(table)
        .try_to_protobuf()
        .map_err(|e| refuse!("table {}: {e}", table.id))?;
    let column_ids = table
        .columns
        .iter()
        .map(|c| {
            c.column_desc
                .as_ref()
                .map(|d| d.column_id)
                .ok_or_else(|| refuse!("table {} has a column without descriptor", table.id))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(ReconcileSide {
        table_desc: Some(table_desc),
        output_indices: (0..column_ids.len() as u32).collect(),
        column_ids,
    })
}

/// Data types of the columns of a table, without nullability.
fn column_types(table: &PbTable) -> Vec<Option<risingwave_pb::data::PbDataType>> {
    table
        .columns
        .iter()
        .map(|c| {
            c.column_desc
                .as_ref()
                .and_then(|d| d.column_type.clone())
                .map(|mut t| {
                    t.is_nullable = true;
                    t
                })
        })
        .collect()
}

/// Checks that the stored copy and the staging table can be merged vnode by vnode.
fn check_mergeable(stored: &PbTable, staging: &PbTable) -> Result<()> {
    if column_types(stored) != column_types(staging) {
        return Err(refuse!(
            "the staging table {} does not have the columns of the stored copy {}",
            staging.id,
            stored.id
        ));
    }
    if stored.pk != staging.pk {
        return Err(refuse!(
            "the staging table {} does not have the primary key of the stored copy {}",
            staging.id,
            stored.id
        ));
    }
    if stored.distribution_key != staging.distribution_key
        || stored.vnode_col_index.is_some()
        || staging.vnode_col_index.is_some()
    {
        return Err(refuse!(
            "the staging table {} is not distributed like the stored copy {}",
            staging.id,
            stored.id
        ));
    }
    if stored.vnode_count() != staging.vnode_count() {
        return Err(refuse!(
            "the staging table {} has {} vnodes but the stored copy {} has {}",
            staging.id,
            staging.vnode_count(),
            stored.id,
            stored.vnode_count()
        ));
    }
    Ok(())
}

impl AlterPlanDiff {
    /// Plans the switch-over of the view whose fragments in place are `view` to the shadow job
    /// in place `shadow_job`, for the new plan `new_graph` (before the `NoShuffle` insertions).
    /// `options` must be those with which the shadow job was built.
    pub fn plan_switch(
        view: &TableFragmentInfo,
        shadow_job: &TableFragmentInfo,
        new_graph: PbStreamFragmentGraph,
        options: &ShadowOptions<'_>,
    ) -> Result<SwitchPlan> {
        let old = PlanGraph::from_table_fragment_info(view)
            .map_err(|e| refuse!("fragments in place: {}", e.0))?;
        let new = PlanGraph::from_fragment_graph(&new_graph, Some(options.job_table))
            .map_err(|e| refuse!("new plan: {}", e.0))?;
        let diff = AlterPlanDiff::compute(&old, &new);
        if !diff.is_supported() {
            return Err(refuse!(
                "the alteration cannot be done in place any more:\n{}",
                diff.explain_lines().join("\n")
            ));
        }
        let shadow = diff.build_shadow(new_graph, options)?;

        // The shadow must only hold recomputed fragments and the staging fragment.
        if shadow
            .fragments
            .iter()
            .any(|f| f.role == ShadowFragmentRole::RebuiltBelowLowCut)
        {
            return Err(refuse!(
                "the shadow rebuilds unchanged operators below a low cut on an internal state \
                 table: adopting them is not supported by the switch-over yet"
            ));
        }
        if !shadow.dropped_edges.is_empty() {
            return Err(refuse!(
                "a recomputed fragment also feeds kept fragments other than the consumer of the \
                 high cut: not supported by the switch-over yet"
            ));
        }
        if shadow.high_cut_strategy.r#type() == DispatcherType::NoShuffle {
            return Err(refuse!(
                "the high cut is on a NoShuffle edge: the producer cannot be aligned with the \
                 kept consumer, not supported by the switch-over yet"
            ));
        }

        // The shadow job in place is the shadow graph: the meta service gives the fragments of
        // a new job the ids `offset + local id`.
        if shadow_job.fragments.len() != shadow.graph.fragments.len() {
            return Err(refuse!(
                "the shadow job has {} fragments but the shadow of the plan has {}",
                shadow_job.fragments.len(),
                shadow.graph.fragments.len()
            ));
        }
        let offset = shadow_job
            .fragments
            .iter()
            .map(|f| f.id.as_raw_id())
            .min()
            .ok_or_else(|| refuse!("the shadow job has no fragment"))?;
        let shadow_in_place: HashMap<u32, &FragmentInfo> = shadow_job
            .fragments
            .iter()
            .map(|f| (f.id.as_raw_id(), f))
            .collect();
        for (local_id, planned) in &shadow.graph.fragments {
            let real = offset + local_id.as_raw_id();
            let in_place = shadow_in_place.get(&real).ok_or_else(|| {
                refuse!("fragment {local_id} of the shadow is not fragment {real} in place")
            })?;
            let planned_node = planned
                .node
                .as_ref()
                .ok_or_else(|| refuse!("fragment {local_id} of the shadow has no node"))?;
            if shape(planned_node) != shape(fragment_node(in_place)?) {
                return Err(refuse!(
                    "fragment {real} of the shadow job in place is not fragment {local_id} of \
                     the shadow of the plan: the plan changed since the shadow was built"
                ));
            }
        }
        let real = |local: u32| offset + local;
        let staging_fragment = real(shadow.staging_fragment_id);

        // Same shapes are not enough: every operator of the shadow job in place must be the
        // operator planned for this definition (same fingerprint), at the same place.
        let staging_in_place = shadow_in_place
            .get(&staging_fragment)
            .map(|f| fragment_node(f))
            .transpose()?
            .and_then(|node| match node.node_body.as_ref() {
                Some(NodeBody::Materialize(m)) => m.table.clone(),
                _ => None,
            })
            .ok_or_else(|| refuse!("the staging fragment {staging_fragment} has no table"))?;
        let deployed_shadow = PlanGraph::from_table_fragment_info(shadow_job)
            .map_err(|e| refuse!("shadow job in place: {}", e.0))?;
        let planned_shadow = PlanGraph::from_fragment_graph(&shadow.graph, Some(&staging_in_place))
            .map_err(|e| refuse!("shadow of the plan: {}", e.0))?;
        let same = AlterPlanDiff::compute(&deployed_shadow, &planned_shadow);
        let mismatch = !same.is_unchanged()
            || same.fragments().iter().any(|f| {
                f.status
                    != FragmentStatus::Kept {
                        old_fragment_id: real(f.new_fragment_id),
                        absorbs_diff: false,
                    }
            });
        if mismatch {
            return Err(refuse!(
                "the shadow job in place is not the shadow of this definition: the plan changed \
                 since the shadow was built"
            ));
        }
        let producer_fragment = real(shadow.producer_fragment_id);
        let adopted_fragments: Vec<u32> = shadow
            .fragments
            .iter()
            .filter(|f| f.role == ShadowFragmentRole::Recomputed)
            .map(|f| real(f.fragment_id))
            .collect();

        // Fragments of the view: every fragment is either kept as is or replaced.
        let mut kept = BTreeSet::new();
        for fragment in diff.fragments() {
            match &fragment.status {
                FragmentStatus::Kept {
                    old_fragment_id, ..
                } => {
                    kept.insert(*old_fragment_id);
                }
                FragmentStatus::Recomputed { .. } => {}
                FragmentStatus::Split { .. } => {
                    return Err(refuse!(
                        "fragment {} of the new plan splits a fragment in place: rebuilding \
                         the kept part of a fragment is not supported by the switch-over yet",
                        fragment.new_fragment_id
                    ));
                }
            }
        }
        let replaced: BTreeSet<u32> = diff.replaced_fragments().iter().copied().collect();
        let in_place: BTreeSet<u32> = view.fragments.iter().map(|f| f.id.as_raw_id()).collect();
        if !kept.is_disjoint(&replaced)
            || kept.union(&replaced).copied().collect::<BTreeSet<_>>() != in_place
        {
            return Err(refuse!(
                "the fragments in place are not split into kept {kept:?} and replaced \
                 {replaced:?} fragments"
            ));
        }

        // The consumer of the high cut and the fragment that fed it before.
        let consumer_fragment = match diff
            .fragments()
            .iter()
            .find(|f| f.new_fragment_id == shadow.consumer_fragment_id)
            .map(|f| &f.status)
        {
            Some(FragmentStatus::Kept {
                old_fragment_id, ..
            }) => *old_fragment_id,
            _ => {
                return Err(refuse!(
                    "the consumer of the high cut is not a kept fragment: not supported by the \
                     switch-over yet"
                ));
            }
        };
        let view_fragments: HashMap<u32, &FragmentInfo> = view
            .fragments
            .iter()
            .map(|f| (f.id.as_raw_id(), f))
            .collect();
        let consumer_node = fragment_node(view_fragments[&consumer_fragment])?;
        let high_cut = &shadow.high_cut;
        let old_producer_fragment = node_at(consumer_node, &high_cut.consumer.pos.path)
            .and_then(|n| n.input.get(high_cut.input as usize))
            .and_then(|n| match n.node_body.as_ref() {
                Some(NodeBody::Merge(merge)) => Some(merge.upstream_fragment_id.as_raw_id()),
                _ => None,
            })
            .ok_or_else(|| {
                refuse!(
                    "input {} of {} in place is not an exchange",
                    high_cut.input,
                    high_cut.consumer
                )
            })?;
        if !replaced.contains(&old_producer_fragment) {
            return Err(refuse!(
                "the fragment {old_producer_fragment} that feeds the consumer of the high cut \
                 is not replaced"
            ));
        }

        // Edges in place: the replaced fragments only feed each other and the consumer (through
        // the old producer), and the kept fragments never feed a replaced fragment.
        let view_edges = job_edges(view);
        for &(upstream, downstream) in view_edges.keys() {
            let up_replaced = replaced.contains(&upstream);
            let down_replaced = replaced.contains(&downstream);
            if up_replaced && !down_replaced {
                if (upstream, downstream) != (old_producer_fragment, consumer_fragment) {
                    return Err(refuse!(
                        "the replaced fragment {upstream} feeds fragment {downstream}, which is \
                         not the consumer of the high cut"
                    ));
                }
            } else if !up_replaced && down_replaced {
                return Err(refuse!(
                    "the kept fragment {upstream} feeds the replaced fragment {downstream}"
                ));
            }
        }

        // The stored copy and the staging table.
        let stored_copy_table_id = high_cut.stored_copy.old_table_id();
        let stored_copy = view
            .fragments
            .iter()
            .filter_map(|f| fragment_node(f).ok())
            .flat_map(|node| tables_of(node, false))
            .find(|t| t.id.as_raw_id() == stored_copy_table_id)
            .ok_or_else(|| refuse!("stored copy {stored_copy_table_id} not found in place"))?;
        let staging_node = fragment_node(shadow_in_place[&staging_fragment])?;
        let Some(NodeBody::Materialize(materialize)) = staging_node.node_body.as_ref() else {
            return Err(refuse!(
                "the staging fragment {staging_fragment} is not a Materialize"
            ));
        };
        let staging = materialize
            .table
            .clone()
            .ok_or_else(|| refuse!("the staging fragment has no table"))?;
        check_mergeable(&stored_copy, &staging)?;
        let staging_strategy = job_edges(shadow_job)
            .remove(&(producer_fragment, staging_fragment))
            .ok_or_else(|| refuse!("no edge from the producer to the staging fragment"))?;
        if staging_strategy.r#type() == DispatcherType::NoShuffle {
            return Err(refuse!(
                "the staging fragment is fed by a NoShuffle edge: not supported"
            ));
        }
        // The reconcile fragment emits the columns of the staging table, which must be the
        // output of the producer as is: the edge of the high cut then applies to them as to
        // the output of the producer.
        let identity = staging_strategy.output_mapping.as_ref().is_some_and(|m| {
            m.types.is_empty()
                && m.indices.len() == staging.columns.len()
                && m.indices.iter().enumerate().all(|(i, &j)| i as u32 == j)
        });
        if !identity {
            return Err(refuse!(
                "the edge from the producer to the staging fragment projects or casts columns: \
                 not supported"
            ));
        }
        if shadow.high_cut_strategy.output_mapping.is_none() {
            return Err(refuse!("the edge of the high cut has no output mapping"));
        }

        // The reconcile node: the staging fragment with a `Reconcile` instead of the
        // `Materialize`, reading its input from the same exchange.
        let mut reconcile_node = staging_node.clone();
        reconcile_node.identity = "StreamReconcile".to_owned();
        reconcile_node.node_body = Some(NodeBody::Reconcile(Box::new(ReconcileNode {
            old_copy: Some(reconcile_side(&stored_copy)?),
            new_copy: Some(reconcile_side(&staging)?),
            merge_at_first_barrier: true,
        })));

        let mut dropped_state_table_ids: Vec<u32> = replaced
            .iter()
            .map(|id| fragment_node(view_fragments[id]))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flat_map(|node| tables_of(node, true))
            .map(|t| t.id.as_raw_id())
            .collect();
        dropped_state_table_ids.push(staging.id.as_raw_id());
        let adopted_state_table_ids = adopted_fragments
            .iter()
            .map(|id| fragment_node(shadow_in_place[id]))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flat_map(|node| tables_of(node, true))
            .map(|t| t.id.as_raw_id())
            .collect();

        Ok(SwitchPlan {
            high_cut_strategy: shadow.high_cut_strategy.clone(),
            diff,
            shadow,
            replaced_fragments: replaced.into_iter().collect(),
            kept_fragments: kept.into_iter().collect(),
            adopted_fragments,
            staging_fragment,
            producer_fragment,
            consumer_fragment,
            old_producer_fragment,
            staging_strategy,
            reconcile_node,
            stored_copy_table_id,
            staging_table_id: staging.id.as_raw_id(),
            dropped_state_table_ids,
            adopted_state_table_ids,
        })
    }
}

impl SwitchPlan {
    /// Human-readable description of the switch-over, for logs.
    pub fn explain_lines(&self) -> Vec<String> {
        vec![
            format!(
                "Switch-over: replaced fragments {:?}, kept fragments {:?}, adopted fragments \
                 {:?}",
                self.replaced_fragments, self.kept_fragments, self.adopted_fragments
            ),
            format!(
                "  high cut: producer {} -> consumer {} (was {}), staging fragment {} replaced \
                 by a reconcile of table {} with staging table {}",
                self.producer_fragment,
                self.consumer_fragment,
                self.old_producer_fragment,
                self.staging_fragment,
                self.stored_copy_table_id,
                self.staging_table_id
            ),
            format!(
                "  dropped state tables {:?}, adopted state tables {:?}",
                self.dropped_state_table_ids, self.adopted_state_table_ids
            ),
        ]
    }
}

/// Why a fragment downstream of the high cut cannot absorb the diff of the switch-over in one
/// epoch, if it cannot (section 7.3 of the design and the audit of section 14.5).
///
/// The switch epoch holds the whole diff and everything it triggers downstream. Operators that
/// keep an epoch in memory without spilling, or that clean their state and would drop
/// corrections, are refused.
pub fn downstream_refusal(node: &StreamNode) -> Option<String> {
    let mut refusal = None;
    visit_stream_node(node, |n| {
        if refusal.is_some() {
            return;
        }
        let name = n
            .node_body
            .as_ref()
            .map(|b| b.to_string())
            .unwrap_or_default();
        if is_time_dependent(n) {
            refusal = Some(format!(
                "{name} cleans its state by watermark or depends on time: corrections of the \
                 diff could be lost"
            ));
            return;
        }
        refusal = match n.node_body.as_ref() {
            Some(NodeBody::TemporalJoin(_)) => Some(
                "TemporalJoin keeps the changes of its table side until the barrier, without \
                 a bound"
                    .to_owned(),
            ),
            Some(NodeBody::Changelog(_)) => Some(
                "Changelog keeps the chunks of an epoch until the barrier, without a bound"
                    .to_owned(),
            ),
            Some(NodeBody::Sink(sink)) => sink.sink_desc.as_ref().and_then(|desc| {
                #[expect(deprecated)]
                let append_only = desc.sink_type == PbSinkType::AppendOnly as i32
                    || desc.sink_type == PbSinkType::ForceAppendOnly as i32;
                if append_only {
                    return None;
                }
                let force_compaction = desc
                    .properties
                    .get("force_compaction")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                let pk_matched = !desc.downstream_pk.is_empty()
                    && n.stream_key.iter().all(|i| desc.downstream_pk.contains(i));
                (force_compaction || !pk_matched).then(|| {
                    format!(
                        "sink {} reorders each epoch in memory (its primary key does not cover \
                         the stream key, or force_compaction is set): the switch epoch would \
                         not be bounded",
                        desc.name
                    )
                })
            }),
            _ => None,
        };
        if refusal.is_none() {
            let mut node = n.clone();
            node.input.clear();
            visit_stream_node_tables_inner(&mut node, true, false, |table, _| {
                if refusal.is_none() && is_cleaned(table) {
                    refusal = Some(format!(
                        "{name} cleans its state table {} by watermark or TTL: corrections of \
                         the diff could be lost",
                        table.id
                    ));
                }
            });
        }
    });
    refusal
}

/// Ids of the fragments of `job` reachable from `from` through the edges of the job,
/// `from` included.
pub fn reachable_in_job(job: &TableFragmentInfo, from: u32) -> HashSet<u32> {
    let edges = job_edges(job);
    let mut seen = HashSet::from([from]);
    let mut stack = vec![from];
    while let Some(f) = stack.pop() {
        for &(u, d) in edges.keys() {
            if u == f && seen.insert(d) {
                stack.push(d);
            }
        }
    }
    seen
}
