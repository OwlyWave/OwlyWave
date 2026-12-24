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

//! Insertion of `NoShuffle` exchanges where a cut falls between chained operators (section 4.3
//! of the design).

use std::collections::HashSet;

use risingwave_pb::id::{FragmentId, StreamNodeLocalOperatorId};
use risingwave_pb::stream_plan::stream_fragment_graph::{StreamFragment, StreamFragmentEdge};
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::{
    DispatchOutputMapping, DispatchStrategy, DispatcherType, ExchangeNode, PbStreamFragmentGraph,
    StreamNode, StreamScanType,
};

use super::graph::{CHAIN_MERGE_IDENTITY, PlanGraphError};
use super::{AlterPlanDiff, NoShuffleInsertion};
use crate::catalog::{FragmentTypeFlag, FragmentTypeMask};
use crate::util::stream_graph_visitor::visit_stream_node;

/// Fragment type flags that a node implies, as set by the frontend fragmenter.
fn node_flags(node: &StreamNode) -> Vec<FragmentTypeFlag> {
    use FragmentTypeFlag as F;
    match node.node_body.as_ref() {
        Some(NodeBody::BarrierRecv(_)) => vec![F::BarrierRecv],
        Some(NodeBody::Source(_)) => vec![F::Source],
        Some(NodeBody::Dml(_)) => vec![F::Dml],
        Some(NodeBody::Materialize(_)) => vec![F::Mview],
        Some(NodeBody::Sink(_)) => vec![F::Sink],
        Some(NodeBody::StreamScan(scan)) => match scan.stream_scan_type() {
            StreamScanType::SnapshotBackfill => vec![F::StreamScan, F::SnapshotBackfillStreamScan],
            StreamScanType::CrossDbSnapshotBackfill => {
                vec![F::StreamScan, F::CrossDbSnapshotBackfillStreamScan]
            }
            _ => vec![F::StreamScan],
        },
        Some(NodeBody::StreamCdcScan(_)) => vec![F::StreamCdcScan, F::StreamScan],
        Some(NodeBody::CdcFilter(_)) => vec![F::CdcFilter],
        Some(NodeBody::SourceBackfill(_)) => vec![F::SourceScan],
        Some(NodeBody::Now(_)) => vec![F::Now],
        Some(NodeBody::Values(_)) => vec![F::Values],
        Some(NodeBody::StreamFsFetch(_)) => vec![F::FsFetch],
        Some(NodeBody::VectorIndexWrite(_)) => vec![F::VectorIndexWrite],
        Some(NodeBody::UpstreamSinkUnion(_)) => vec![F::UpstreamSinkUnion],
        Some(NodeBody::LocalityProvider(_)) => vec![F::LocalityProvider],
        _ => vec![],
    }
}

/// The flags implied by the nodes of a tree.
pub(super) fn tree_flags(node: &StreamNode) -> HashSet<FragmentTypeFlag> {
    let mut flags = HashSet::new();
    visit_stream_node(node, |n| flags.extend(node_flags(n)));
    flags
}

pub(super) fn mask_of(flags: impl IntoIterator<Item = FragmentTypeFlag>) -> u32 {
    let mut mask = FragmentTypeMask::empty();
    for flag in flags {
        mask.add(flag);
    }
    mask.into()
}

/// Collects the operator ids of the `Exchange` leaves of a tree.
fn exchange_leaves(node: &StreamNode, out: &mut HashSet<u64>) {
    if matches!(node.node_body, Some(NodeBody::Exchange(_))) && node.input.is_empty() {
        out.insert(node.operator_id.as_raw_id());
    }
    for input in &node.input {
        exchange_leaves(input, out);
    }
}

fn node_at_mut<'a>(node: &'a mut StreamNode, path: &[u32]) -> Option<&'a mut StreamNode> {
    match path.split_first() {
        None => Some(node),
        Some((&i, rest)) => node_at_mut(node.input.get_mut(i as usize)?, rest),
    }
}

/// Allocates local operator ids unused in a fragment graph, for the exchanges and nodes that
/// the alteration adds. The fragmenter of the frontend allocates the ids of the nodes it adds
/// downwards from `u32::MAX - 1`, so "the largest id plus one" can overflow the 32 bits that
/// the compute node accepts: the allocator takes the smallest unused ids instead.
pub(super) struct OperatorIdAllocator {
    used: HashSet<u64>,
    next: u64,
}

impl OperatorIdAllocator {
    pub(super) fn new(graph: &PbStreamFragmentGraph) -> Self {
        let mut used = HashSet::new();
        for fragment in graph.fragments.values() {
            if let Some(node) = fragment.node.as_ref() {
                visit_stream_node(node, |n| {
                    used.insert(n.operator_id.as_raw_id());
                });
            }
        }
        for edge in &graph.edges {
            used.insert(edge.link_id);
        }
        Self { used, next: 1 }
    }

    pub(super) fn next(&mut self) -> u64 {
        while self.used.contains(&self.next) {
            self.next += 1;
        }
        let id = self.next;
        self.used.insert(id);
        id
    }
}

impl AlterPlanDiff {
    /// Inserts the `NoShuffle` exchanges of [`Self::no_shuffle_insertions`] into `graph`, which
    /// must be the new fragment graph from which the diff was computed. The subtree below each
    /// insertion point moves into a new fragment. Returns, for each insertion, the id of that
    /// new fragment.
    pub fn apply_no_shuffle_insertions(
        &self,
        graph: &mut PbStreamFragmentGraph,
    ) -> Result<Vec<(NoShuffleInsertion, u32)>, PlanGraphError> {
        let first_new_fragment_id = graph
            .fragments
            .keys()
            .map(|id| id.as_raw_id() + 1)
            .max()
            .unwrap_or(0);
        let mut operator_ids = OperatorIdAllocator::new(graph);

        // Process shallow insertions first. An insertion below an earlier one is then found in
        // the fragment that the earlier one created, at a shorter path.
        let mut insertions = self.no_shuffle_insertions.clone();
        insertions.sort_by_key(|i| {
            (
                i.fragment_id,
                i.consumer_path.len(),
                i.consumer_path.clone(),
            )
        });
        // `(original fragment, path of the moved subtree) -> new fragment` for remapping.
        let mut moved: Vec<(u32, Vec<u32>, u32)> = Vec::new();
        let mut result = Vec::with_capacity(insertions.len());

        for (index, insertion) in insertions.into_iter().enumerate() {
            let new_fragment_id = first_new_fragment_id + index as u32;
            // Locate the consumer, following the subtrees moved by earlier insertions.
            // The deepest moved subtree that contains the consumer holds it.
            let original_path = &insertion.consumer_path;
            let (fragment_id, path) = moved
                .iter()
                .filter(|(orig_fragment, moved_path, _)| {
                    *orig_fragment == insertion.fragment_id
                        && original_path.len() >= moved_path.len()
                        && original_path[..moved_path.len()] == moved_path[..]
                })
                .max_by_key(|(_, moved_path, _)| moved_path.len())
                .map(|(_, moved_path, new_fragment)| {
                    (*new_fragment, original_path[moved_path.len()..].to_vec())
                })
                .unwrap_or((insertion.fragment_id, original_path.clone()));

            let fragment = graph
                .fragments
                .get_mut(&FragmentId::new(fragment_id))
                .ok_or_else(|| PlanGraphError(format!("no fragment {fragment_id}")))?;
            let requires_singleton = fragment.requires_singleton;
            let original_mask = fragment.fragment_type_mask;
            let root = fragment
                .node
                .as_mut()
                .ok_or_else(|| PlanGraphError(format!("fragment {fragment_id} without node")))?;
            let consumer = node_at_mut(root, &path).ok_or_else(|| {
                PlanGraphError(format!("no operator at {path:?} in fragment {fragment_id}"))
            })?;
            let child = consumer
                .input
                .get_mut(insertion.input as usize)
                .ok_or_else(|| {
                    PlanGraphError(format!("no input {} at {path:?}", insertion.input))
                })?;

            let operator_id = operator_ids.next();
            let strategy = DispatchStrategy {
                r#type: DispatcherType::NoShuffle as i32,
                dist_key_indices: vec![],
                output_mapping: Some(DispatchOutputMapping::identical(child.fields.len())),
            };
            let exchange = StreamNode {
                operator_id: StreamNodeLocalOperatorId::new(operator_id),
                input: vec![],
                stream_key: child.stream_key.clone(),
                stream_kind: child.stream_kind,
                identity: CHAIN_MERGE_IDENTITY.to_owned(),
                fields: child.fields.clone(),
                node_body: Some(NodeBody::Exchange(Box::new(ExchangeNode {
                    strategy: Some(strategy.clone()),
                }))),
            };
            let subtree = std::mem::replace(child, exchange);

            // Split the fragment type flags between the two fragments.
            let mut moved_leaves = HashSet::new();
            exchange_leaves(&subtree, &mut moved_leaves);
            let child_flags = tree_flags(&subtree);
            let parent_flags = tree_flags(root);
            let child_mask = mask_of(child_flags.iter().copied()) & original_mask;
            let only_in_child = mask_of(child_flags.difference(&parent_flags).copied());
            fragment.fragment_type_mask = original_mask & !only_in_child;

            graph.fragments.insert(
                FragmentId::new(new_fragment_id),
                StreamFragment {
                    fragment_id: FragmentId::new(new_fragment_id),
                    node: Some(subtree),
                    fragment_type_mask: child_mask,
                    // `NoShuffle` requires both sides to have the same distribution.
                    requires_singleton,
                },
            );

            // Edges that came into the moved subtree now come into the new fragment.
            for edge in &mut graph.edges {
                if edge.downstream_id.as_raw_id() == fragment_id
                    && moved_leaves.contains(&edge.link_id)
                {
                    edge.downstream_id = FragmentId::new(new_fragment_id);
                }
            }
            graph.edges.push(StreamFragmentEdge {
                dispatch_strategy: Some(strategy),
                link_id: operator_id,
                upstream_id: FragmentId::new(new_fragment_id),
                downstream_id: FragmentId::new(fragment_id),
            });

            let mut moved_path = insertion.consumer_path.clone();
            moved_path.push(insertion.input);
            moved.push((insertion.fragment_id, moved_path, new_fragment_id));
            result.push((insertion, new_fragment_id));
        }
        Ok(result)
    }
}
