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

//! Operator graph of one streaming job, built either from the fragment graph planned by the
//! frontend or from the fragments in place.

use std::collections::{BTreeMap, HashMap, HashSet};

use itertools::Itertools;
use prost::Message;
use risingwave_pb::catalog::PbTable;
use risingwave_pb::id::{ActorId, FragmentId, TableId};
use risingwave_pb::meta::list_table_fragments_response::{
    ActorInfo, FragmentInfo, TableFragmentInfo,
};
use risingwave_pb::stream_plan::stream_node::{NodeBody, StreamKind};
use risingwave_pb::stream_plan::{
    DispatchOutputMapping, DispatchStrategy, Dispatcher, DispatcherType, MergeNode,
    PbStreamFragmentGraph, StreamNode,
};

use super::OperatorPos;
use super::canonical::{CanonicalOp, StateTable, canonicalize};

pub(super) type OpIdx = usize;

/// Error building a [`PlanGraph`]: the graph is not in the expected shape.
#[derive(Debug, Clone, thiserror::Error)]
#[error("unexpected fragment graph: {0}")]
pub struct PlanGraphError(pub String);

type Result<T> = std::result::Result<T, PlanGraphError>;

macro_rules! graph_err {
    ($($arg:tt)*) => {
        PlanGraphError(format!($($arg)*))
    };
}

/// Dispatch strategy of an edge between two fragments.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct DispatchSig {
    pub r#type: i32,
    pub dist_key_indices: Vec<u32>,
    /// Encoded `DispatchOutputMapping`.
    pub output_mapping: Vec<u8>,
}

/// Identity of the `Merge` node that a switch-over installs in place of a chain of operators of
/// one fragment, when it rebuilds the fragment of the consumer of a high cut (see
/// [`super::RebuiltConsumer`]), and of the `Exchange` and `Merge` nodes inserted in the shadow
/// where a cut falls between chained operators
/// ([`super::AlterPlanDiff::apply_no_shuffle_insertions`]). The fingerprints treat that edge as a
/// chain, and the clean-up that follows the switch-over removes it (see `fuse.rs`).
pub const CHAIN_MERGE_IDENTITY: &str = "MergeExecutor (in place of a chain)";

/// The identity of the `Merge` that replaces the node `exchange` when its fragment is deployed.
pub fn merge_identity_of_exchange(exchange: &StreamNode) -> &'static str {
    if exchange.identity == CHAIN_MERGE_IDENTITY {
        CHAIN_MERGE_IDENTITY
    } else {
        "MergeExecutor"
    }
}

/// Signature of an edge between two operators: the properties of the stream that the consumer
/// was planned on (section 4.2 of the design). Column names are not included: operators of
/// one job refer to columns by position.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct EdgeSig {
    pub field_types: Vec<Vec<u8>>,
    pub stream_key: Vec<u32>,
    pub stream_kind: i32,
    /// `None` for operators chained in one fragment.
    pub dispatch: Option<DispatchSig>,
}

impl EdgeSig {
    fn from_node(node: &StreamNode, dispatch: Option<DispatchSig>) -> Self {
        // A `NoShuffle` exchange that forwards all columns is equivalent to chaining for the
        // consumer: it is how a cut inside a fragment is materialized.
        let identity_mapping = DispatchOutputMapping::identical(node.fields.len()).encode_to_vec();
        let dispatch = dispatch.filter(|d| {
            !(d.r#type == DispatcherType::NoShuffle as i32 && d.output_mapping == identity_mapping)
        });
        Self {
            field_types: node
                .fields
                .iter()
                .map(|f| {
                    f.data_type
                        .as_ref()
                        .map(|t| t.encode_to_vec())
                        .unwrap_or_default()
                })
                .collect(),
            stream_key: node.stream_key.clone(),
            stream_kind: node.stream_kind,
            dispatch,
        }
    }

    pub fn is_append_only(&self) -> bool {
        self.stream_kind == StreamKind::AppendOnly as i32
    }
}

/// An input of an operator.
#[derive(Clone, Debug)]
pub(super) struct OpInput {
    pub from: OpIdx,
    pub edge: EdgeSig,
    /// The input is chained in the same fragment (no exchange).
    pub chained: bool,
}

/// An operator of the job.
#[derive(Debug)]
pub(super) struct Operator {
    pub pos: OperatorPos,
    /// Variant name of the node body.
    pub name: String,
    pub local: Vec<u8>,
    pub tables: Vec<StateTable>,
    pub inputs: Vec<OpInput>,
    pub consumers: Vec<OpIdx>,
    /// The node without its inputs, for checks on the node body.
    pub node: StreamNode,
    /// The operator reads an input of another job that cannot be identified (a `Merge` that is
    /// not the upstream of a scan). It is never matched.
    pub opaque: bool,
}

impl Operator {
    pub fn table(&self, role: &str) -> Option<&StateTable> {
        self.tables.iter().find(|t| t.role == role)
    }

    pub fn output_kind(&self) -> i32 {
        self.node.stream_kind
    }
}

/// Operator graph of one streaming job.
#[derive(Debug)]
pub struct PlanGraph {
    pub(super) ops: Vec<Operator>,
    /// Root operator of each fragment.
    pub(super) fragment_roots: BTreeMap<u32, OpIdx>,
    /// The root operator of the job: the top of the only fragment without a consumer in the job.
    pub(super) root: OpIdx,
}

/// A fragment in place, as stored by the meta service.
pub struct DeployedFragment<'a> {
    pub fragment_id: u32,
    /// The stream node of the fragment (the same for all its actors).
    pub node: &'a StreamNode,
    /// The dispatchers of one actor of the fragment.
    pub dispatchers: &'a [Dispatcher],
}

/// How the leaves of a fragment that receive an edge of the same job are recognized.
enum InternalEdges<'a> {
    /// Frontend graph: `Exchange` leaves, keyed by `(downstream fragment, link id)`.
    Planned(&'a HashMap<(u32, u64), (u32, DispatchSig)>),
    /// Fragments in place: `Merge` nodes whose upstream fragment is in the job, with the
    /// dispatch strategies keyed by `(upstream fragment, downstream fragment)`.
    Deployed(&'a HashMap<(u32, u32), DispatchSig>, &'a HashSet<u32>),
}

impl InternalEdges<'_> {
    /// Returns the upstream fragment and the dispatch strategy if `node` is the leaf of an
    /// edge from another fragment of the job.
    fn edge_of(&self, fragment_id: u32, node: &StreamNode) -> Result<Option<(u32, DispatchSig)>> {
        match (self, node.node_body.as_ref()) {
            (InternalEdges::Planned(edges), Some(NodeBody::Exchange(_)))
                if node.input.is_empty() =>
            {
                let link_id = node.operator_id.as_raw_id();
                edges
                    .get(&(fragment_id, link_id))
                    .cloned()
                    .map(Some)
                    .ok_or_else(|| {
                        graph_err!("no edge for exchange {link_id} in fragment {fragment_id}")
                    })
            }
            (InternalEdges::Deployed(dispatch, fragments), Some(NodeBody::Merge(merge))) => {
                let upstream = merge.upstream_fragment_id.as_raw_id();
                if !fragments.contains(&upstream) {
                    return Ok(None);
                }
                dispatch
                    .get(&(upstream, fragment_id))
                    .cloned()
                    .map(|d| Some((upstream, d)))
                    .ok_or_else(|| {
                        graph_err!(
                            "no dispatcher from fragment {upstream} to fragment {fragment_id}"
                        )
                    })
            }
            _ => Ok(None),
        }
    }
}

fn dispatch_sig(
    r#type: i32,
    dist_key_indices: &[u32],
    output_mapping: Option<&risingwave_pb::stream_plan::DispatchOutputMapping>,
) -> DispatchSig {
    DispatchSig {
        r#type,
        dist_key_indices: dist_key_indices.to_vec(),
        output_mapping: output_mapping
            .map(|m| m.encode_to_vec())
            .unwrap_or_default(),
    }
}

/// Whether the inputs of the node are placeholders for the upstream of another job, embedded
/// in the encoding of the node instead of being operators.
fn embeds_inputs(node: &StreamNode) -> bool {
    matches!(
        node.node_body.as_ref(),
        Some(NodeBody::StreamScan(_) | NodeBody::SourceBackfill(_) | NodeBody::StreamCdcScan(_))
    )
}

struct Builder<'a> {
    edges: InternalEdges<'a>,
    ops: Vec<Operator>,
    /// `(operator, input index, upstream fragment)` to resolve once all fragments are built.
    pending: Vec<(OpIdx, usize, u32)>,
}

impl Builder<'_> {
    /// Flattens the node tree of a fragment into operators, returns the index of `node`.
    fn add(&mut self, fragment_id: u32, path: Vec<u32>, node: &StreamNode) -> Result<OpIdx> {
        let embed = embeds_inputs(node);
        let CanonicalOp { local, tables } = canonicalize(node, embed);
        let opaque = matches!(node.node_body.as_ref(), Some(NodeBody::Merge(_)));
        let mut header = node.clone();
        header.input.clear();
        let name = node
            .node_body
            .as_ref()
            .map(|b| b.to_string())
            .ok_or_else(|| graph_err!("node without body in fragment {fragment_id}"))?;

        let idx = self.ops.len();
        self.ops.push(Operator {
            pos: OperatorPos {
                fragment_id,
                path: path.clone(),
            },
            name,
            local,
            tables,
            inputs: Vec::new(),
            consumers: Vec::new(),
            node: header,
            opaque,
        });

        if embed {
            return Ok(idx);
        }
        let mut inputs = Vec::with_capacity(node.input.len());
        for (i, child) in node.input.iter().enumerate() {
            if let Some((upstream, dispatch)) = self.edges.edge_of(fragment_id, child)? {
                self.pending.push((idx, i, upstream));
                // An exchange installed by a switch-over in place of a chain carries the same
                // stream as the chain it replaced, to a consumer whose state is partitioned
                // the same way: it matches the chain of the plan.
                let dispatch = (child.identity != CHAIN_MERGE_IDENTITY).then_some(dispatch);
                inputs.push(OpInput {
                    from: usize::MAX,
                    edge: EdgeSig::from_node(child, dispatch),
                    chained: false,
                });
            } else {
                let mut child_path = path.clone();
                child_path.push(i as u32);
                let from = self.add(fragment_id, child_path, child)?;
                inputs.push(OpInput {
                    from,
                    edge: EdgeSig::from_node(child, None),
                    chained: true,
                });
            }
        }
        self.ops[idx].inputs = inputs;
        Ok(idx)
    }

    fn finish(mut self, fragment_roots: BTreeMap<u32, OpIdx>) -> Result<PlanGraph> {
        let mut has_consumer_in_job = HashSet::new();
        for (op, input, upstream) in std::mem::take(&mut self.pending) {
            let from = *fragment_roots
                .get(&upstream)
                .ok_or_else(|| graph_err!("unknown upstream fragment {upstream}"))?;
            self.ops[op].inputs[input].from = from;
            has_consumer_in_job.insert(upstream);
        }
        for idx in 0..self.ops.len() {
            for i in 0..self.ops[idx].inputs.len() {
                let from = self.ops[idx].inputs[i].from;
                self.ops[from].consumers.push(idx);
            }
        }
        let mut roots: Vec<_> = fragment_roots
            .iter()
            .filter(|(f, _)| !has_consumer_in_job.contains(*f))
            .map(|(_, op)| *op)
            .collect();
        // The shadow job of an alteration with several high cuts also ends with the staging
        // fragments of its internal staging tables (`Arrange`): its root is the `Materialize`.
        if roots.len() > 1
            && roots
                .iter()
                .all(|&op| matches!(self.ops[op].name.as_str(), "Materialize" | "Arrange"))
        {
            roots.retain(|&op| self.ops[op].name == "Materialize");
        }
        let [root] = roots[..] else {
            return Err(graph_err!(
                "expected one fragment without downstream in the job, found {}",
                roots.len()
            ));
        };
        Ok(PlanGraph {
            ops: self.ops,
            fragment_roots,
            root,
        })
    }
}

impl PlanGraph {
    /// Builds the graph of a job from the fragment graph planned by the frontend. `job_table`
    /// is the catalog of the table of the job (the materialized view), which the frontend does
    /// not put in the `Materialize` node.
    pub fn from_fragment_graph(
        graph: &PbStreamFragmentGraph,
        job_table: Option<&PbTable>,
    ) -> Result<Self> {
        let mut edges = HashMap::new();
        for edge in &graph.edges {
            let strategy: &DispatchStrategy = edge
                .dispatch_strategy
                .as_ref()
                .ok_or_else(|| graph_err!("edge {} without dispatch strategy", edge.link_id))?;
            let dispatch = dispatch_sig(
                strategy.r#type,
                &strategy.dist_key_indices,
                strategy.output_mapping.as_ref(),
            );
            let key = (edge.downstream_id.as_raw_id(), edge.link_id);
            if edges
                .insert(key, (edge.upstream_id.as_raw_id(), dispatch))
                .is_some()
            {
                return Err(graph_err!("duplicated edge {:?}", key));
            }
        }

        let mut builder = Builder {
            edges: InternalEdges::Planned(&edges),
            ops: Vec::new(),
            pending: Vec::new(),
        };
        let mut fragment_roots = BTreeMap::new();
        // Sorted for a deterministic order of the operators.
        for (fragment_id, fragment) in graph.fragments.iter().sorted_by_key(|(id, _)| **id) {
            let fragment_id = fragment_id.as_raw_id();
            let mut node = fragment
                .node
                .clone()
                .ok_or_else(|| graph_err!("fragment {fragment_id} without node"))?;
            if let Some(job_table) = job_table {
                fill_materialize_table(&mut node, job_table);
            }
            let root = builder.add(fragment_id, vec![], &node)?;
            fragment_roots.insert(fragment_id, root);
        }
        builder.finish(fragment_roots)
    }

    /// Builds the graph of a job from its fragments in place.
    pub fn from_deployed<'a>(
        fragments: impl IntoIterator<Item = DeployedFragment<'a>>,
    ) -> Result<Self> {
        let fragments: Vec<_> = fragments.into_iter().collect();
        let ids: HashSet<u32> = fragments.iter().map(|f| f.fragment_id).collect();
        let mut dispatch = HashMap::new();
        for f in &fragments {
            for d in f.dispatchers {
                let downstream = d.dispatcher_id.as_raw_id();
                if ids.contains(&downstream) {
                    dispatch.insert(
                        (f.fragment_id, downstream),
                        dispatch_sig(d.r#type, &d.dist_key_indices, d.output_mapping.as_ref()),
                    );
                }
            }
        }

        let mut builder = Builder {
            edges: InternalEdges::Deployed(&dispatch, &ids),
            ops: Vec::new(),
            pending: Vec::new(),
        };
        let mut fragment_roots = BTreeMap::new();
        for f in &fragments {
            let root = builder.add(f.fragment_id, vec![], f.node)?;
            fragment_roots.insert(f.fragment_id, root);
        }
        builder.finish(fragment_roots)
    }

    /// Builds the graph of a job from the response of `ListTableFragments`.
    pub fn from_table_fragment_info(info: &TableFragmentInfo) -> Result<Self> {
        let mut fragments = Vec::with_capacity(info.fragments.len());
        for f in &info.fragments {
            let actor = f
                .actors
                .first()
                .ok_or_else(|| graph_err!("fragment {} without actor", f.id))?;
            let node = actor
                .node
                .as_ref()
                .ok_or_else(|| graph_err!("actor {} without node", actor.id))?;
            fragments.push(DeployedFragment {
                fragment_id: f.id.as_raw_id(),
                node,
                dispatchers: &actor.dispatcher,
            });
        }
        Self::from_deployed(fragments)
    }
}

/// Puts the job table into the `Materialize` nodes, as the meta service does.
fn fill_materialize_table(node: &mut StreamNode, job_table: &PbTable) {
    if let Some(NodeBody::Materialize(m)) = node.node_body.as_mut()
        && m.table.is_none()
    {
        m.table = Some(job_table.clone());
        m.table_id = job_table.id;
    }
    for input in &mut node.input {
        fill_materialize_table(input, job_table);
    }
}

/// Simulates the deployment of a planned fragment graph by the meta service: global fragment
/// and table ids, `Exchange` leaves rewritten into `Merge` nodes, dispatchers on the upstream
/// fragments, job table filled into `Materialize` nodes. One actor per fragment, whose id is the
/// fragment id.
///
/// Used by tests and by the mock meta client of the frontend, so that `EXPLAIN ALTER` can be
/// tested without a meta service, and by the dry run of a switch-over
/// ([`super::AlterPlanDiff::check_switch`]), which plans the switch-over against the shadow job
/// as it would be deployed, before building it. Global ids are `fragment_id_base + local id` and
/// `table_id_base + local id`. The state tables of a singleton fragment have one vnode, the
/// others 256.
pub fn simulate_deployment(
    graph: &PbStreamFragmentGraph,
    job_table: Option<&PbTable>,
    fragment_id_base: u32,
    table_id_base: u32,
) -> TableFragmentInfo {
    let global = |local: FragmentId| fragment_id_base + local.as_raw_id();

    let mut edge_by_link = HashMap::new();
    let mut dispatchers: BTreeMap<u32, Vec<Dispatcher>> = BTreeMap::new();
    for edge in &graph.edges {
        let strategy = edge.dispatch_strategy.clone().unwrap_or_default();
        edge_by_link.insert(
            (edge.downstream_id.as_raw_id(), edge.link_id),
            (global(edge.upstream_id), strategy.r#type),
        );
        dispatchers
            .entry(edge.upstream_id.as_raw_id())
            .or_default()
            .push(Dispatcher {
                r#type: strategy.r#type,
                dist_key_indices: strategy.dist_key_indices,
                output_mapping: strategy.output_mapping,
                dispatcher_id: FragmentId::new(global(edge.downstream_id)),
                ..Default::default()
            });
    }

    fn rewrite(
        node: &mut StreamNode,
        (local_fragment_id, fragment_id): (u32, u32),
        edge_by_link: &HashMap<(u32, u64), (u32, i32)>,
        table_id_base: u32,
        job_table: Option<&PbTable>,
        vnode_count: u32,
    ) {
        if let Some(NodeBody::Exchange(_)) = node.node_body.as_ref()
            && node.input.is_empty()
            && let Some((upstream, r#type)) =
                edge_by_link.get(&(local_fragment_id, node.operator_id.as_raw_id()))
        {
            node.node_body = Some(NodeBody::Merge(Box::new(MergeNode {
                upstream_fragment_id: FragmentId::new(*upstream),
                upstream_dispatcher_type: *r#type,
                ..Default::default()
            })));
            node.identity = merge_identity_of_exchange(node).to_owned();
            return;
        }
        crate::util::stream_graph_visitor::visit_stream_node_tables_inner(
            node,
            true,
            false,
            |table, _| {
                table.id = TableId::new(table_id_base + table.id.as_raw_id());
                table.fragment_id = FragmentId::new(fragment_id);
                table.maybe_vnode_count = Some(vnode_count);
            },
        );
        if let Some(job_table) = job_table {
            fill_materialize_table_shallow(node, job_table);
        }
        for input in &mut node.input {
            rewrite(
                input,
                (local_fragment_id, fragment_id),
                edge_by_link,
                table_id_base,
                job_table,
                vnode_count,
            );
        }
    }

    fn fill_materialize_table_shallow(node: &mut StreamNode, job_table: &PbTable) {
        if let Some(NodeBody::Materialize(m)) = node.node_body.as_mut()
            && m.table.is_none()
        {
            m.table = Some(job_table.clone());
            m.table_id = job_table.id;
        }
    }

    let fragments = graph
        .fragments
        .iter()
        .sorted_by_key(|(id, _)| **id)
        .map(|(local_id, fragment)| {
            let fragment_id = global(*local_id);
            let mut node = fragment.node.clone().unwrap_or_default();
            rewrite(
                &mut node,
                (local_id.as_raw_id(), fragment_id),
                &edge_by_link,
                table_id_base,
                job_table,
                // A singleton fragment has one vnode, the others 256 (adjusted by callers that
                // know the vnode count of the job).
                if fragment.requires_singleton { 1 } else { 256 },
            );
            let dispatcher = dispatchers
                .get(&local_id.as_raw_id())
                .cloned()
                .unwrap_or_default();
            FragmentInfo {
                id: FragmentId::new(fragment_id),
                actors: vec![ActorInfo {
                    id: ActorId::new(fragment_id),
                    node: Some(node),
                    dispatcher,
                }],
            }
        })
        .collect();

    TableFragmentInfo {
        fragments,
        ctx: graph.ctx.clone(),
    }
}
