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

//! Clean-up of the exchanges added by the switch-overs of in-place alterations.
//!
//! A switch-over that cuts a chain of operators leaves two fragments linked by a `Merge` marked
//! with [`CHAIN_MERGE_IDENTITY`], where the plan has one fragment: above the recomputed zone in the
//! rebuilt fragment of a consumer (hash exchange), and below it in the adopted fragments of the
//! shadow (`NoShuffle` exchange). Both graphs give the same
//! results over the same state tables: the exchange partitions the rows like the state of its
//! consumer, and a barrier leaves no row in flight. The clean-up *fuses* them back: the
//! downstream fragment (the *root*) keeps its id and takes the operators and the state tables of
//! the upstream ones.
//!
//! This module decides which fragments can be fused and builds the fused node. It is
//! conservative: a fragment that it leaves alone only costs an exchange.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use risingwave_pb::id::StreamNodeLocalOperatorId;
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::{PbDispatchOutputMapping, StreamNode, StreamScanType};

use super::canonical::is_time_dependent;
use super::graph::CHAIN_MERGE_IDENTITY;
use crate::util::stream_graph_visitor::{visit_stream_node, visit_stream_node_tables_inner};

/// An edge between two fragments, of one job or not.
#[derive(Debug, Clone)]
pub struct FusionEdge {
    pub upstream: u32,
    pub downstream: u32,
    pub output_mapping: PbDispatchOutputMapping,
}

/// Fragments to fuse into one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentFusion {
    /// The fragment that keeps its id and its consumers.
    pub root: u32,
    /// The fragments whose operators and state tables move to `root`.
    pub merged: BTreeSet<u32>,
}

/// What the clean-up does with the marked exchanges of a job.
#[derive(Debug, Default)]
pub struct FusionPlan {
    pub fusions: Vec<FragmentFusion>,
    /// Why some marked exchanges are left in place.
    pub left: Vec<String>,
}

/// The upstream fragments of the marked `Merge` leaves of a node, and of the other ones.
fn merge_leaves(node: &StreamNode) -> (Vec<u32>, Vec<u32>) {
    let (mut marked, mut others) = (vec![], vec![]);
    visit_stream_node(node, |n| {
        if let Some(NodeBody::Merge(m)) = n.node_body.as_ref() {
            let upstream = m.upstream_fragment_id.as_raw_id();
            if n.identity == CHAIN_MERGE_IDENTITY {
                marked.push(upstream);
            } else {
                others.push(upstream);
            }
        }
    });
    (marked, others)
}

/// Whether the actors of a fragment can be created again over its state tables, outside of a
/// recovery, without anything from the meta service besides its node: the operators that a
/// switch-over rebuilds, and the scans whose backfill is finished, which find it in their state.
fn recreation_refusal(node: &StreamNode) -> Option<String> {
    let mut refusal = None;
    visit_stream_node(node, |n| {
        if refusal.is_some() {
            return;
        }
        let allowed = match n.node_body.as_ref() {
            Some(
                NodeBody::Materialize(_)
                | NodeBody::Project(_)
                | NodeBody::Filter(_)
                | NodeBody::HashAgg(_)
                | NodeBody::SimpleAgg(_)
                | NodeBody::StatelessSimpleAgg(_)
                | NodeBody::HashJoin(_)
                | NodeBody::Merge(_)
                | NodeBody::TopN(_)
                | NodeBody::GroupTopN(_)
                | NodeBody::AppendOnlyTopN(_)
                | NodeBody::AppendOnlyGroupTopN(_)
                | NodeBody::Union(_)
                | NodeBody::Expand(_)
                | NodeBody::HopWindow(_)
                | NodeBody::ProjectSet(_)
                | NodeBody::DynamicFilter(_)
                | NodeBody::OverWindow(_)
                | NodeBody::BatchPlan(_)
                | NodeBody::NoOp(_),
            ) => true,
            Some(NodeBody::StreamScan(scan)) => matches!(
                scan.stream_scan_type(),
                StreamScanType::ArrangementBackfill
                    | StreamScanType::SnapshotBackfill
                    | StreamScanType::UpstreamOnly
            ),
            _ => false,
        };
        if !allowed {
            refusal = Some(format!(
                "{} is not recreated",
                n.node_body
                    .as_ref()
                    .map_or_else(|| "?".to_owned(), |b| b.to_string())
            ));
        } else if is_time_dependent(n) {
            refusal = Some("an operator depends on time or watermarks".to_owned());
        }
    });
    refusal
}

impl FusionPlan {
    /// Plans the fusions of the fragments `fragments` of one job. `edges` holds every edge from
    /// or to one of them.
    pub fn compute(fragments: &BTreeMap<u32, &StreamNode>, edges: &[FusionEdge]) -> Self {
        let mut plan = Self::default();
        // The only consumer of each fragment that can be fused into it.
        let mut consumer_of: BTreeMap<u32, u32> = BTreeMap::new();
        for (&id, node) in fragments {
            for upstream in merge_leaves(node).0 {
                match edge_refusal(fragments, edges, upstream, id) {
                    None => {
                        consumer_of.insert(upstream, id);
                    }
                    Some(reason) => plan.left.push(format!(
                        "exchange from fragment {upstream} to fragment {id}: {reason}"
                    )),
                }
            }
        }
        let mut groups: BTreeMap<u32, BTreeSet<u32>> = BTreeMap::new();
        for &upstream in consumer_of.keys() {
            let mut root = upstream;
            while let Some(&consumer) = consumer_of.get(&root) {
                root = consumer;
            }
            groups.entry(root).or_default().insert(upstream);
        }
        for (root, merged) in groups {
            // A dispatcher is identified by its downstream fragment: a fragment cannot feed the
            // fused one twice.
            let mut seen = HashSet::new();
            let twice = edges.iter().find(|e| {
                (e.downstream == root || merged.contains(&e.downstream))
                    && !merged.contains(&e.upstream)
                    && !seen.insert(e.upstream)
            });
            match twice {
                Some(e) => plan.left.push(format!(
                    "fragments {merged:?} and {root}: fragment {} feeds several of them",
                    e.upstream
                )),
                None => plan.fusions.push(FragmentFusion { root, merged }),
            }
        }
        plan
    }
}

/// Why the marked exchange from `upstream` to `downstream` is left in place, if it is.
fn edge_refusal(
    fragments: &BTreeMap<u32, &StreamNode>,
    edges: &[FusionEdge],
    upstream: u32,
    downstream: u32,
) -> Option<String> {
    let Some(node) = fragments.get(&upstream) else {
        return Some("the upstream fragment belongs to another job".to_owned());
    };
    let consumers: Vec<&FusionEdge> = edges.iter().filter(|e| e.upstream == upstream).collect();
    let [edge] = consumers[..] else {
        return Some(format!(
            "the upstream fragment has {} consumers",
            consumers.len()
        ));
    };
    if edge.downstream != downstream {
        return Some(format!(
            "the upstream fragment feeds fragment {}",
            edge.downstream
        ));
    }
    let identical = edge.output_mapping.types.is_empty()
        && edge.output_mapping.indices.len() == node.fields.len()
        && edge
            .output_mapping
            .indices
            .iter()
            .enumerate()
            .all(|(i, index)| i == *index as usize);
    if !identical {
        return Some("the exchange does not forward every column as is".to_owned());
    }
    recreation_refusal(node).or_else(|| recreation_refusal(fragments[&downstream]))
}

impl FragmentFusion {
    /// The node of the fused fragment, from the nodes of the fragments in place.
    pub fn fused_node(&self, fragments: &BTreeMap<u32, &StreamNode>) -> Result<StreamNode, String> {
        let node_of = |id: u32| {
            fragments
                .get(&id)
                .copied()
                .ok_or_else(|| format!("fragment {id} is missing"))
        };
        let mut fused = node_of(self.root)?.clone();
        let mut remaining = self.merged.clone();
        self.replace_merges(&mut fused, &node_of, &mut remaining)?;
        if !remaining.is_empty() {
            return Err(format!(
                "fragments {remaining:?} do not feed fragment {} through marked exchanges",
                self.root
            ));
        }
        // The operators of two plans meet: their local ids may collide.
        let mut used = HashSet::new();
        visit_stream_node(&fused, |n| {
            used.insert(n.operator_id.as_raw_id());
        });
        renumber_duplicates(&mut fused, &mut HashSet::new(), &mut used, &mut 0);
        // The catalogs of the state tables embedded in the node name their fragment.
        visit_stream_node_tables_inner(&mut fused, false, true, |table, _| {
            if self.merged.contains(&table.fragment_id.as_raw_id()) {
                table.fragment_id = self.root.into();
            }
        });
        Ok(fused)
    }

    fn replace_merges<'a>(
        &self,
        node: &mut StreamNode,
        node_of: &impl Fn(u32) -> Result<&'a StreamNode, String>,
        remaining: &mut BTreeSet<u32>,
    ) -> Result<(), String> {
        if node.identity == CHAIN_MERGE_IDENTITY
            && let Some(NodeBody::Merge(merge)) = node.node_body.as_ref()
        {
            let upstream = merge.upstream_fragment_id.as_raw_id();
            if self.merged.contains(&upstream) {
                if !remaining.remove(&upstream) {
                    return Err(format!("fragment {upstream} is read twice"));
                }
                let producer = node_of(upstream)?;
                let types = |n: &StreamNode| -> Vec<_> {
                    n.fields.iter().map(|f| f.data_type.clone()).collect()
                };
                if types(producer) != types(node) {
                    return Err(format!(
                        "the output of fragment {upstream} is not the input of its consumer"
                    ));
                }
                *node = producer.clone();
            }
        }
        for input in &mut node.input {
            self.replace_merges(input, node_of, remaining)?;
        }
        Ok(())
    }
}

/// Gives the smallest unused local operator ids to the nodes whose id was already seen.
fn renumber_duplicates(
    node: &mut StreamNode,
    seen: &mut HashSet<u64>,
    used: &mut HashSet<u64>,
    next: &mut u64,
) {
    if !seen.insert(node.operator_id.as_raw_id()) {
        while !used.insert(*next) {
            *next += 1;
        }
        node.operator_id = StreamNodeLocalOperatorId::new(*next);
        seen.insert(*next);
    }
    for input in &mut node.input {
        renumber_duplicates(input, seen, used, next);
    }
}
