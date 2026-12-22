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

//! The shadow of an in-place alteration (section 6.1 of the design, lot 1).
//!
//! The shadow is the recomputed zone of an [`AlterPlanDiff`], built next to the fragments in
//! place as a separate streaming job:
//!
//! - its fragments are the fragments of the new plan that hold the recomputed operators, after
//!   the `NoShuffle` insertions that align the cuts on fragment boundaries;
//! - it reads its low cuts through the scans of the new plan ([`LowCutRead`]): snapshot backfill
//!   on an upstream table reads a snapshot then the change log of that table, which the meta
//!   service enables while the job backfills, so the shadow never slows the fragments in place.
//!   A low cut on an internal state table of the job in place would need a change log on that
//!   internal table; until then the shadow rebuilds the unchanged producer below the cut from
//!   its own scans ([`LowCutRead::RebuiltBelow`]), which yields the same stream;
//! - for each high cut, a staging fragment materializes the stream that the kept consumer would
//!   receive into a table with the format of the stored copy (same columns, primary key and
//!   distribution key), which the reconciliation of the switch-over merges with the stored
//!   copy ([`ShadowCut`]). The staging table of the first high cut is the table of the shadow
//!   job (a `Materialize`). A job has a single table of its own, so the staging table of every
//!   other high cut is an internal table of the shadow job, written by an `Arrange` node: the
//!   same executor as a `Materialize`, over an internal table.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use risingwave_pb::catalog::table::PbTableType;
use risingwave_pb::catalog::{PbHandleConflictBehavior, PbTable};
use risingwave_pb::data::PbDataType;
use risingwave_pb::expr::PbExprNode;
use risingwave_pb::expr::expr_node::{PbType as PbExprType, RexNode};
use risingwave_pb::id::{FragmentId, StreamNodeLocalOperatorId, TableId};
use risingwave_pb::meta::list_table_fragments_response::TableFragmentInfo;
use risingwave_pb::plan_common::PbField;
use risingwave_pb::stream_plan::stream_fragment_graph::{StreamFragment, StreamFragmentEdge};
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::{
    ArrangeNode, ArrangementInfo, DispatchOutputMapping, DispatchStrategy, DispatcherType,
    ExchangeNode, FilterNode, MaterializeNode, PbStreamFragmentGraph, StreamNode, StreamScanType,
};

use super::graph::{OpIdx, PlanGraph};
use super::no_shuffle::OperatorIdAllocator;
use super::propagate::zone_refusal;
use super::{AlterPlanDiff, HighCut, LowCut, LowCutSource, NoShuffleInsertion, OperatorPos};
use crate::catalog::{FragmentTypeFlag, FragmentTypeMask};
use crate::hash::VnodeCountCompat;
use crate::types::{DataType, ScalarImpl};
use crate::util::iter_util::ZipEqFast;
use crate::util::stream_graph_visitor::{
    visit_internal_tables, visit_stream_node, visit_stream_node_tables_inner,
};
use crate::util::value_encoding::DatumToProtoExt;

/// Why the shadow of an alteration cannot be built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ShadowRefusal(pub String);

type Result<T> = std::result::Result<T, ShadowRefusal>;

macro_rules! refuse {
    ($($arg:tt)*) => {
        ShadowRefusal(format!($($arg)*))
    };
}

/// Catalog information of the shadow job.
#[derive(Debug, Clone)]
pub struct ShadowOptions<'a> {
    /// The table of the job as planned for the new definition. Only its metadata (database,
    /// schema, owner, creation type...) is used; the layout of the staging table comes from
    /// the stored copy.
    pub job_table: &'a PbTable,
    /// Name of the shadow job, which is also the name of the staging table.
    pub name: String,
    /// Definition shown for the shadow job.
    pub definition: String,
    /// Vnode count of the hash fragments of the job in place ([`job_vnode_count`]), not that of
    /// the table of the view (one vnode for a singleton view). The staging table must have the
    /// vnode count of the stored copy, so the shadow graph asks for it as its maximum
    /// parallelism.
    pub vnode_count: u32,
}

/// The vnode count of the hash-distributed state tables of the job in place `job`, which the
/// shadow must use for its own (`ShadowOptions::vnode_count`): its staging tables are merged with
/// stored copies of the job, and the view adopts its fragments next to those of the job.
///
/// It is not the vnode count of the table of the view: that table has one vnode when the
/// fragment of the view is a singleton, while the other fragments of the job have the vnode count
/// of the job. When no state table of the job is hash-distributed, no stored copy is, and
/// `default` (the maximum parallelism of the new plan) is used.
pub fn job_vnode_count(job: &TableFragmentInfo, default: u32) -> u32 {
    let mut vnode_count = 1;
    for fragment in &job.fragments {
        for actor in fragment.actors.iter().take(1) {
            let Some(node) = actor.node.as_ref() else {
                continue;
            };
            let mut node = node.clone();
            visit_stream_node_tables_inner(&mut node, false, true, |table, _| {
                vnode_count = vnode_count.max(table.vnode_count() as u32);
            });
        }
    }
    if vnode_count > 1 {
        vnode_count
    } else {
        default
    }
}

/// What a fragment of the shadow graph is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShadowFragmentRole {
    /// Holds operators of the recomputed zone.
    Recomputed,
    /// Holds unchanged operators below a low cut on an internal state table, rebuilt in the
    /// shadow because that table cannot be read with a change log yet.
    RebuiltBelowLowCut,
    /// Materializes a high cut into its staging table.
    Staging,
}

/// A fragment of the shadow graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowFragment {
    /// Id in the shadow graph. The meta service requires the local ids of a graph to be
    /// `0..n`, so the fragments are renumbered.
    pub fragment_id: u32,
    /// Id in the new plan after the `NoShuffle` insertions; `None` for a staging fragment.
    pub plan_fragment_id: Option<u32>,
    pub role: ShadowFragmentRole,
}

/// How the shadow reads a low cut (section 6.3 of the design).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LowCutRead {
    /// Snapshot backfill on an upstream table: a snapshot, then the change log of the table,
    /// enabled by the meta service while the shadow backfills. The shadow is decoupled from
    /// the fragments in place.
    SnapshotBackfill { table_id: u32 },
    /// A backfill that reads the snapshot of an upstream table and the live stream of its
    /// producer through a new dispatcher (the "direct branch" of section 6.3): a slow shadow
    /// slows the producer. Used when the planner did not choose snapshot backfill.
    DirectBranch { table_id: u32, scan_type: String },
    /// A low cut on an internal state table of the job in place: the shadow rebuilds the
    /// unchanged producer below it instead.
    RebuiltBelow { cut: LowCut },
}

/// One high cut of the shadow: the staging fragment that materializes it, and the edge of the
/// new plan that the switch-over installs in place of the edge to the staging fragment.
#[derive(Debug, Clone)]
pub struct ShadowCut {
    pub high_cut: HighCut,
    /// The staging fragment, in the shadow graph.
    pub staging_fragment_id: u32,
    /// The staging table: the table of the shadow job for the first high cut, an internal table
    /// of the shadow job (written by an `Arrange` node) for the others. Its id is a local id
    /// of the shadow graph for an internal table.
    pub staging_table: PbTable,
    /// The fragment whose root produces the high cut, in the shadow graph.
    pub producer_fragment_id: u32,
    /// The kept fragment that consumes the high cut, in the new plan after insertions.
    pub consumer_fragment_id: u32,
    /// The dispatch strategy of the edge of the high cut in the new plan (producer to
    /// consumer), which the switch-over installs in place of the edge to the staging fragment.
    pub high_cut_strategy: DispatchStrategy,
}

/// The shadow of an alteration: a fragment graph to create as a separate streaming job, and
/// how it maps to the new plan.
#[derive(Debug, Clone)]
pub struct ShadowPlan {
    /// The fragment graph of the shadow job.
    pub graph: PbStreamFragmentGraph,
    /// The table of the shadow job: the staging table of the first high cut.
    pub staging_table: PbTable,
    /// The high cuts, in the order of [`AlterPlanDiff::high_cuts`]. The first one is
    /// materialized into the table of the shadow job.
    pub cuts: Vec<ShadowCut>,
    /// The fragments of the shadow graph, ordered by id.
    pub fragments: Vec<ShadowFragment>,
    pub low_cut_reads: Vec<LowCutRead>,
    /// `NoShuffle` insertions applied to the new plan, with the fragment each one created.
    pub insertions: Vec<(NoShuffleInsertion, u32)>,
    /// Edges of the new plan (ids after insertions) from a shadow fragment to a kept fragment
    /// other than a high cut (a rebuilt operator also read by kept operators): they are not
    /// part of the shadow. The switch-over keeps the fragment in place of the rebuilt operator
    /// running for these kept fragments.
    pub dropped_edges: Vec<(u32, u32)>,
}

impl ShadowPlan {
    /// The staging fragment of the first high cut, which holds the table of the shadow job.
    pub fn staging_fragment_id(&self) -> u32 {
        self.cuts[0].staging_fragment_id
    }
}

/// Position of an operator of the new plan after the `NoShuffle` insertions.
pub fn relocate(insertions: &[(NoShuffleInsertion, u32)], pos: &OperatorPos) -> OperatorPos {
    insertions
        .iter()
        .filter_map(|(insertion, new_fragment)| {
            let mut moved_path = insertion.consumer_path.clone();
            moved_path.push(insertion.input);
            (insertion.fragment_id == pos.fragment_id
                && pos.path.len() >= moved_path.len()
                && pos.path[..moved_path.len()] == moved_path[..])
                .then_some((moved_path.len(), *new_fragment))
        })
        .max_by_key(|(len, _)| *len)
        .map(|(len, new_fragment)| OperatorPos {
            fragment_id: new_fragment,
            path: pos.path[len..].to_vec(),
        })
        .unwrap_or_else(|| pos.clone())
}

/// Data types compared without nullability, which the catalog and the plan may set
/// differently.
fn same_type(a: Option<&PbDataType>, b: Option<&PbDataType>) -> bool {
    let normalize = |t: Option<&PbDataType>| {
        t.cloned().map(|mut t| {
            t.is_nullable = true;
            t
        })
    };
    normalize(a) == normalize(b)
}

/// Derives the catalog of the staging table of a high cut: the layout of the stored copy (as
/// planned in the new graph, `staging_format`), as the table of a materialized view job.
///
/// The producer of the high cut must output exactly the columns of the stored copy, in order:
/// the staging fragment materializes its output as is.
pub fn staging_table_catalog(
    staging_format: &PbTable,
    producer_fields: &[PbField],
    producer_stream_key: &[u32],
    options: &ShadowOptions<'_>,
) -> Result<PbTable> {
    if staging_format.columns.len() != producer_fields.len() {
        return Err(refuse!(
            "the stored copy has {} columns but the producer of the high cut outputs {}",
            staging_format.columns.len(),
            producer_fields.len()
        ));
    }
    for (i, (column, field)) in staging_format
        .columns
        .iter()
        .zip_eq_fast(producer_fields)
        .enumerate()
    {
        let column_type = column
            .column_desc
            .as_ref()
            .and_then(|d| d.column_type.as_ref());
        if !same_type(column_type, field.data_type.as_ref()) {
            return Err(refuse!(
                "column {i} of the stored copy does not have the type of the output of the \
                 producer of the high cut"
            ));
        }
    }
    if staging_format.vnode_col_index.is_some() {
        return Err(refuse!(
            "the stored copy is distributed by a vnode column: not supported by the shadow yet"
        ));
    }

    // Column names must be unique to be read by batch queries.
    let mut seen = HashSet::new();
    let columns = staging_format
        .columns
        .iter()
        .map(|c| {
            let mut c = c.clone();
            if let Some(desc) = c.column_desc.as_mut() {
                let base = desc.name.clone();
                let mut suffix = 1;
                while !seen.insert(desc.name.clone()) {
                    desc.name = format!("{base}_{suffix}");
                    suffix += 1;
                }
            }
            c
        })
        .collect();

    let job = options.job_table;
    Ok(PbTable {
        id: TableId::placeholder(),
        schema_id: job.schema_id,
        database_id: job.database_id,
        name: options.name.clone(),
        owner: job.owner,
        definition: options.definition.clone(),
        table_type: PbTableType::MaterializedView as i32,
        // Layout of the stored copy.
        columns,
        pk: staging_format.pk.clone(),
        distribution_key: staging_format.distribution_key.clone(),
        value_indices: staging_format.value_indices.clone(),
        read_prefix_len_hint: staging_format.read_prefix_len_hint,
        dist_key_in_pk: staging_format.dist_key_in_pk.clone(),
        stream_key: producer_stream_key.iter().map(|&i| i as i32).collect(),
        // The staging table receives the stream of the high cut as is.
        append_only: false,
        handle_pk_conflict_behavior: PbHandleConflictBehavior::NoCheck as i32,
        // Set by the meta service.
        fragment_id: job.fragment_id,
        maybe_vnode_count: Some(0),
        stream_job_status: job.stream_job_status,
        create_type: job.create_type,
        engine: job.engine,
        ..Default::default()
    })
}

fn mask_of(flags: impl IntoIterator<Item = FragmentTypeFlag>) -> u32 {
    let mut mask = FragmentTypeMask::empty();
    for flag in flags {
        mask.add(flag);
    }
    mask.into()
}

fn false_literal() -> PbExprNode {
    PbExprNode {
        function_type: PbExprType::Unspecified as i32,
        return_type: Some(DataType::Boolean.to_protobuf()),
        rex_node: Some(RexNode::Constant(
            Some(ScalarImpl::Bool(false)).to_protobuf(),
        )),
    }
}

/// The scans of a tree, with their upstream table and type.
fn scans(node: &StreamNode) -> Vec<(u32, StreamScanType)> {
    let mut out = Vec::new();
    visit_stream_node(node, |n| {
        if let Some(NodeBody::StreamScan(scan)) = n.node_body.as_ref() {
            out.push((scan.table_id.as_raw_id(), scan.stream_scan_type()));
        }
    });
    out
}

/// Renumbers the fragments and the internal tables of `graph` to `0..n`, as the meta service
/// expects of the local ids of a fragment graph, and sets `table_ids_cnt`. Returns the new id of
/// each fragment.
fn compact_ids(graph: &mut PbStreamFragmentGraph) -> Result<HashMap<u32, u32>> {
    let mut ids: Vec<u32> = graph.fragments.keys().map(|id| id.as_raw_id()).collect();
    ids.sort_unstable();
    let renumbered: HashMap<u32, u32> = ids
        .iter()
        .enumerate()
        .map(|(new, &old)| (old, new as u32))
        .collect();

    let mut seen_tables = HashSet::new();
    let mut table_count = 0u32;
    let mut fragments = std::mem::take(&mut graph.fragments);
    for old in ids {
        let mut fragment = fragments
            .remove(&FragmentId::new(old))
            .expect("fragment listed above");
        let new = FragmentId::new(renumbered[&old]);
        fragment.fragment_id = new;
        let mut shared_table = None;
        visit_internal_tables(&mut fragment, |table, _| {
            if !seen_tables.insert(table.id.as_raw_id()) {
                shared_table = Some(table.id.as_raw_id());
            }
            table.id = TableId::new(table_count);
            table_count += 1;
        });
        if let Some(table_id) = shared_table {
            return Err(refuse!(
                "internal table {table_id} appears twice in the new plan"
            ));
        }
        graph.fragments.insert(new, fragment);
    }
    for edge in &mut graph.edges {
        edge.upstream_id = FragmentId::new(renumbered[&edge.upstream_id.as_raw_id()]);
        edge.downstream_id = FragmentId::new(renumbered[&edge.downstream_id.as_raw_id()]);
    }
    graph.table_ids_cnt = table_count;
    Ok(renumbered)
}

impl AlterPlanDiff {
    /// Builds the shadow of this alteration from `graph`, the new fragment graph from which
    /// the diff was computed (before the `NoShuffle` insertions, which are applied here).
    pub fn build_shadow(
        &self,
        mut graph: PbStreamFragmentGraph,
        options: &ShadowOptions<'_>,
    ) -> Result<ShadowPlan> {
        if !self.is_supported() {
            return Err(refuse!("the alteration cannot be done in place"));
        }
        if self.is_unchanged() {
            return Err(refuse!("nothing to recompute"));
        }
        if self.high_cuts.is_empty() {
            return Err(refuse!("no high cut"));
        }

        let insertions = self
            .apply_no_shuffle_insertions(&mut graph)
            .map_err(|e| refuse!("{}", e.0))?;
        // Ids for the staging fragments and their operators, above all ids of the new plan.
        let first_staging_fragment_id = graph
            .fragments
            .keys()
            .map(|id| id.as_raw_id() + 1)
            .max()
            .unwrap_or(0);
        let mut operator_ids = OperatorIdAllocator::new(&graph);
        // Local ids for the staging tables of the high cuts after the first one, above all
        // internal tables of the new plan (renumbered with the others below).
        let mut next_table_id = {
            let mut max = None;
            for fragment in graph.fragments.values_mut() {
                visit_internal_tables(fragment, |table, _| {
                    max = max.max(Some(table.id.as_raw_id()));
                });
            }
            max.map_or(0, |m| m + 1)
        };
        let plan = PlanGraph::from_fragment_graph(&graph, Some(options.job_table))
            .map_err(|e| refuse!("{}", e.0))?;
        let by_pos: HashMap<&OperatorPos, OpIdx> = plan
            .ops
            .iter()
            .enumerate()
            .map(|(idx, op)| (&op.pos, idx))
            .collect();
        let locate = |pos: &OperatorPos| -> Result<OpIdx> {
            let new_pos = relocate(&insertions, pos);
            by_pos
                .get(&new_pos)
                .copied()
                .ok_or_else(|| refuse!("operator {pos:?} not found after the insertions"))
        };

        // Fragments of the recomputed zone. After the insertions, each fragment holds either
        // operators of the zone only or kept operators only.
        let mut zone_ops = HashSet::new();
        for op in &self.recomputed {
            zone_ops.insert(locate(&op.operator.pos)?);
        }
        let zone_fragments: BTreeSet<u32> = zone_ops
            .iter()
            .map(|&idx| plan.ops[idx].pos.fragment_id)
            .collect();
        for (idx, op) in plan.ops.iter().enumerate() {
            if zone_fragments.contains(&op.pos.fragment_id) && !zone_ops.contains(&idx) {
                return Err(refuse!(
                    "fragment {} mixes recomputed and kept operators after the insertions",
                    op.pos.fragment_id
                ));
            }
        }

        // Fragments below the zone: everything the zone reads inside the job. They hold the
        // producers of low cuts on internal state tables, rebuilt in the shadow.
        let mut upstreams: HashMap<u32, Vec<u32>> = HashMap::new();
        for edge in &graph.edges {
            upstreams
                .entry(edge.downstream_id.as_raw_id())
                .or_default()
                .push(edge.upstream_id.as_raw_id());
        }
        let mut shadow_fragments = zone_fragments.clone();
        let mut stack: Vec<u32> = zone_fragments.iter().copied().collect();
        while let Some(f) = stack.pop() {
            for &u in upstreams.get(&f).into_iter().flatten() {
                if shadow_fragments.insert(u) {
                    stack.push(u);
                }
            }
        }
        for (idx, op) in plan.ops.iter().enumerate() {
            let f = op.pos.fragment_id;
            if shadow_fragments.contains(&f)
                && !zone_fragments.contains(&f)
                && let Some(reason) = zone_refusal(&plan, idx)
            {
                return Err(refuse!(
                    "{}@f{f} would be rebuilt below a low cut on an internal state table \
                     (reading that table needs a change log, not available yet): {reason}",
                    op.name
                ));
            }
        }

        // The high cuts: each producer is the root of a zone fragment, each consumer is kept.
        // The first one is materialized into the table of the shadow job, the others into
        // internal tables.
        struct PendingCut<'a> {
            high_cut: &'a HighCut,
            producer: &'a super::graph::Operator,
            producer_fragment_id: u32,
            consumer_fragment_id: u32,
            staging_fragment_id: u32,
            staging_table: PbTable,
        }
        let mut pending = Vec::with_capacity(self.high_cuts.len());
        let mut cut_edges = HashSet::new();
        for (i, high_cut) in self.high_cuts.iter().enumerate() {
            let producer = &plan.ops[locate(&high_cut.producer.pos)?];
            let consumer = &plan.ops[locate(&high_cut.consumer.pos)?];
            let producer_fragment_id = producer.pos.fragment_id;
            let consumer_fragment_id = consumer.pos.fragment_id;
            if !producer.pos.path.is_empty() || !zone_fragments.contains(&producer_fragment_id) {
                return Err(refuse!(
                    "the producer {} of the high cut {i} is not the root of a recomputed fragment",
                    high_cut.producer
                ));
            }
            if shadow_fragments.contains(&consumer_fragment_id) {
                return Err(refuse!(
                    "the consumer {} of the high cut {i} is part of the shadow",
                    high_cut.consumer
                ));
            }
            // One edge of the new plan per high cut: two high cuts between the same fragments
            // (e.g. a self-join of a recomputed subtree) would share one fragment edge.
            if !cut_edges.insert((producer_fragment_id, consumer_fragment_id)) {
                return Err(refuse!(
                    "two high cuts go from fragment {producer_fragment_id} to fragment \
                     {consumer_fragment_id}: not supported"
                ));
            }
            let mut staging_table = staging_table_catalog(
                &high_cut.staging_format,
                &producer.node.fields,
                &producer.node.stream_key,
                options,
            )?;
            if i > 0 {
                // An internal table of the shadow job: the meta service fills its id, name,
                // fragment and job.
                staging_table.id = TableId::new(next_table_id);
                next_table_id += 1;
                staging_table.table_type = PbTableType::Internal as i32;
                staging_table.name = String::new();
                staging_table.definition = String::new();
            }
            pending.push(PendingCut {
                high_cut,
                producer,
                producer_fragment_id,
                consumer_fragment_id,
                staging_fragment_id: first_staging_fragment_id + i as u32,
                staging_table,
            });
        }
        let staging_table = pending[0].staging_table.clone();

        // Low cuts.
        let mut low_cut_reads = Vec::new();
        for cut in &self.low_cuts {
            match &cut.source {
                LowCutSource::UpstreamTable { .. } => {}
                LowCutSource::ProducerState { .. } | LowCutSource::ConsumerOldState { .. } => {
                    low_cut_reads.push(LowCutRead::RebuiltBelow { cut: cut.clone() })
                }
            }
        }
        let mut dependent_tables = BTreeSet::new();
        for f in &shadow_fragments {
            let node = graph.fragments[&FragmentId::new(*f)]
                .node
                .as_ref()
                .ok_or_else(|| refuse!("fragment {f} without node"))?;
            for (table_id, scan_type) in scans(node) {
                dependent_tables.insert(table_id);
                match scan_type {
                    StreamScanType::SnapshotBackfill => {
                        low_cut_reads.push(LowCutRead::SnapshotBackfill { table_id })
                    }
                    #[expect(deprecated)]
                    StreamScanType::Backfill | StreamScanType::ArrangementBackfill => low_cut_reads
                        .push(LowCutRead::DirectBranch {
                            table_id,
                            scan_type: scan_type
                                .as_str_name()
                                .trim_start_matches("STREAM_SCAN_TYPE_")
                                .to_owned(),
                        }),
                    other => {
                        return Err(refuse!(
                            "scan of table {table_id} of type {} cannot feed the shadow",
                            other.as_str_name()
                        ));
                    }
                }
            }
        }

        // The shadow graph.
        let mut fragments: Vec<ShadowFragment> = shadow_fragments
            .iter()
            .map(|&fragment_id| ShadowFragment {
                fragment_id,
                plan_fragment_id: Some(fragment_id),
                role: if zone_fragments.contains(&fragment_id) {
                    ShadowFragmentRole::Recomputed
                } else {
                    ShadowFragmentRole::RebuiltBelowLowCut
                },
            })
            .collect();
        let mut dropped_edges = Vec::new();
        let mut edges = Vec::new();
        let mut high_cut_strategies: Vec<Option<DispatchStrategy>> = vec![None; pending.len()];
        for edge in std::mem::take(&mut graph.edges) {
            let (u, d) = (edge.upstream_id.as_raw_id(), edge.downstream_id.as_raw_id());
            match (shadow_fragments.contains(&u), shadow_fragments.contains(&d)) {
                (true, true) => edges.push(edge),
                (true, false) => match pending
                    .iter()
                    .position(|c| (c.producer_fragment_id, c.consumer_fragment_id) == (u, d))
                {
                    Some(i) => high_cut_strategies[i] = edge.dispatch_strategy,
                    None => dropped_edges.push((u, d)),
                },
                _ => {}
            }
        }
        let mut kept_fragments: BTreeMap<FragmentId, StreamFragment> = BTreeMap::new();
        for (id, fragment) in std::mem::take(&mut graph.fragments) {
            if shadow_fragments.contains(&id.as_raw_id()) {
                kept_fragments.insert(id, fragment);
            }
        }

        // One staging fragment per high cut: a `Materialize` of the table of the shadow job
        // (first high cut) or an `Arrange` of an internal table (the others), over an exchange
        // that distributes the stream of the high cut like the stored copy.
        for (i, cut) in pending.iter().enumerate() {
            let exchange_id = operator_ids.next();
            let filter_id = cut
                .high_cut
                .recompute
                .is_some()
                .then(|| operator_ids.next());
            let staging_op_id = operator_ids.next();
            let producer = cut.producer;
            let singleton = cut.staging_table.distribution_key.is_empty();
            let strategy = DispatchStrategy {
                r#type: if singleton {
                    DispatcherType::Simple
                } else {
                    DispatcherType::Hash
                } as i32,
                dist_key_indices: cut
                    .staging_table
                    .distribution_key
                    .iter()
                    .map(|&i| i as u32)
                    .collect(),
                output_mapping: Some(DispatchOutputMapping::identical(producer.node.fields.len())),
            };
            let exchange = StreamNode {
                operator_id: StreamNodeLocalOperatorId::new(exchange_id),
                input: vec![],
                stream_key: producer.node.stream_key.clone(),
                stream_kind: producer.node.stream_kind,
                identity: "StreamExchange".to_owned(),
                fields: producer.node.fields.clone(),
                node_body: Some(NodeBody::Exchange(Box::new(ExchangeNode {
                    strategy: Some(strategy.clone()),
                }))),
            };
            // Both versions of a recomputed high cut are computed during the switch-over: nothing
            // is stored. The staging table stays empty: its epoch still tells a recovery whether
            // the switch epoch is committed, and its fragment holds the intent.
            let staging_input = match filter_id {
                Some(filter_id) => StreamNode {
                    operator_id: StreamNodeLocalOperatorId::new(filter_id),
                    stream_key: exchange.stream_key.clone(),
                    stream_kind: exchange.stream_kind,
                    identity: "StreamFilter".to_owned(),
                    fields: exchange.fields.clone(),
                    input: vec![exchange],
                    node_body: Some(NodeBody::Filter(Box::new(FilterNode {
                        search_condition: Some(false_literal()),
                    }))),
                },
                None => exchange,
            };
            let (identity, body, mask) = if i == 0 {
                (
                    "StreamMaterialize",
                    NodeBody::Materialize(Box::new(MaterializeNode {
                        // Filled by the meta service, as for any materialized view.
                        table_id: TableId::new(0),
                        table: None,
                        column_orders: cut.staging_table.pk.clone(),
                        ..Default::default()
                    })),
                    mask_of([FragmentTypeFlag::Mview]),
                )
            } else {
                let column_descs = cut
                    .staging_table
                    .columns
                    .iter()
                    .filter_map(|c| c.column_desc.clone())
                    .collect::<Vec<_>>();
                (
                    "StreamArrange",
                    NodeBody::Arrange(Box::new(ArrangeNode {
                        table_info: Some(ArrangementInfo {
                            arrange_key_orders: cut.staging_table.pk.clone(),
                            column_descs,
                            table_desc: None,
                            output_col_idx: (0..cut.staging_table.columns.len() as u32).collect(),
                        }),
                        distribution_key: cut
                            .staging_table
                            .distribution_key
                            .iter()
                            .map(|&i| i as u32)
                            .collect(),
                        table: Some(cut.staging_table.clone()),
                    })),
                    mask_of([]),
                )
            };
            let staging = StreamNode {
                operator_id: StreamNodeLocalOperatorId::new(staging_op_id),
                input: vec![staging_input],
                stream_key: producer.node.stream_key.clone(),
                stream_kind: producer.node.stream_kind,
                identity: identity.to_owned(),
                fields: producer.node.fields.clone(),
                node_body: Some(body),
            };
            kept_fragments.insert(
                FragmentId::new(cut.staging_fragment_id),
                StreamFragment {
                    fragment_id: FragmentId::new(cut.staging_fragment_id),
                    node: Some(staging),
                    fragment_type_mask: mask,
                    requires_singleton: singleton,
                },
            );
            edges.push(StreamFragmentEdge {
                dispatch_strategy: Some(strategy),
                link_id: exchange_id,
                upstream_id: FragmentId::new(cut.producer_fragment_id),
                downstream_id: FragmentId::new(cut.staging_fragment_id),
            });
            fragments.push(ShadowFragment {
                fragment_id: cut.staging_fragment_id,
                plan_fragment_id: None,
                role: ShadowFragmentRole::Staging,
            });
        }

        graph.fragments = kept_fragments.into_iter().collect();
        graph.edges = edges;
        let renumbered = compact_ids(&mut graph)?;
        for f in &mut fragments {
            f.fragment_id = renumbered[&f.fragment_id];
        }
        graph
            .dependent_table_ids
            .retain(|id| dependent_tables.contains(&id.as_raw_id()));
        if let Some(order) = graph.backfill_order.as_mut() {
            order
                .order
                .retain(|id, _| dependent_tables.contains(&id.as_raw_id()));
            for after in order.order.values_mut() {
                after.data.retain(|id| dependent_tables.contains(id));
            }
        }
        graph.max_parallelism = options.vnode_count;

        let mut cuts = Vec::with_capacity(pending.len());
        for (cut, strategy) in pending.into_iter().zip_eq_fast(high_cut_strategies) {
            let staging_fragment_id = renumbered[&cut.staging_fragment_id];
            let high_cut_strategy = strategy.ok_or_else(|| {
                refuse!(
                    "no edge of the new plan carries the high cut {} -> {}",
                    cut.high_cut.producer,
                    cut.high_cut.consumer
                )
            })?;
            // The staging table of an `Arrange`, with its renumbered local id.
            let staging_table = match graph.fragments[&FragmentId::new(staging_fragment_id)]
                .node
                .as_ref()
                .and_then(|n| n.node_body.as_ref())
            {
                Some(NodeBody::Arrange(arrange)) => arrange
                    .table
                    .clone()
                    .ok_or_else(|| refuse!("staging fragment without table"))?,
                _ => cut.staging_table,
            };
            cuts.push(ShadowCut {
                high_cut: cut.high_cut.clone(),
                staging_fragment_id,
                staging_table,
                producer_fragment_id: renumbered[&cut.producer_fragment_id],
                consumer_fragment_id: cut.consumer_fragment_id,
                high_cut_strategy,
            });
        }

        Ok(ShadowPlan {
            graph,
            staging_table,
            cuts,
            fragments,
            low_cut_reads,
            insertions,
            dropped_edges,
        })
    }
}

impl ShadowPlan {
    /// Human-readable description of the shadow, for notices and `EXPLAIN`.
    pub fn explain_lines(&self) -> Vec<String> {
        let mut lines = vec![format!(
            "Shadow: {} fragments, {} high cuts, job table `{}`",
            self.fragments.len(),
            self.cuts.len(),
            self.staging_table.name,
        )];
        for (i, cut) in self.cuts.iter().enumerate() {
            lines.push(format!(
                "  high cut {i}: {} -> {} input {}, staging fragment {} ({})",
                cut.high_cut.producer,
                cut.high_cut.consumer,
                cut.high_cut.input,
                cut.staging_fragment_id,
                if i == 0 {
                    "table of the job".to_owned()
                } else {
                    format!("internal table {}", cut.staging_table.id)
                },
            ));
        }
        for f in &self.fragments {
            lines.push(match f.plan_fragment_id {
                Some(plan_id) => format!(
                    "  fragment {} (f{plan_id} of the new plan): {:?}",
                    f.fragment_id, f.role
                ),
                None => format!("  fragment {}: {:?}", f.fragment_id, f.role),
            });
        }
        for read in &self.low_cut_reads {
            lines.push(match read {
                LowCutRead::SnapshotBackfill { table_id } => {
                    format!("  low cut: table {table_id} read by snapshot backfill")
                }
                LowCutRead::DirectBranch {
                    table_id,
                    scan_type,
                } => format!(
                    "  low cut: table {table_id} read by {scan_type} (direct branch, coupled \
                     with its producer)"
                ),
                LowCutRead::RebuiltBelow { cut } => format!(
                    "  low cut: {} input {:?} on an internal state table, rebuilt below in the \
                     shadow",
                    cut.consumer, cut.input
                ),
            });
        }
        lines
    }
}
