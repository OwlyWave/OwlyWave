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
//! - for its high cut, a staging fragment materializes the stream that the kept consumer would
//!   receive into a table with the format of the stored copy (same columns, primary key and
//!   distribution key), which the reconciliation of the switch-over merges with the stored
//!   copy. The staging table is the table of the shadow job.
//!
//! The shadow job has a single output, so a diff with several high cuts is refused for now.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use risingwave_pb::catalog::table::PbTableType;
use risingwave_pb::catalog::{PbHandleConflictBehavior, PbTable};
use risingwave_pb::data::PbDataType;
use risingwave_pb::id::{FragmentId, StreamNodeLocalOperatorId, TableId};
use risingwave_pb::plan_common::PbField;
use risingwave_pb::stream_plan::stream_fragment_graph::{StreamFragment, StreamFragmentEdge};
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::{
    DispatchOutputMapping, DispatchStrategy, DispatcherType, ExchangeNode, MaterializeNode,
    PbStreamFragmentGraph, StreamNode, StreamScanType,
};

use super::graph::{OpIdx, PlanGraph};
use super::propagate::zone_refusal;
use super::{AlterPlanDiff, HighCut, LowCut, LowCutSource, NoShuffleInsertion, OperatorPos};
use crate::catalog::{FragmentTypeFlag, FragmentTypeMask};
use crate::util::iter_util::ZipEqFast;
use crate::util::stream_graph_visitor::{visit_internal_tables, visit_stream_node};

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
    /// Vnode count of the job in place. The staging table must have the vnode count of the
    /// stored copy, so the shadow graph asks for it as its maximum parallelism.
    pub vnode_count: u32,
}

/// What a fragment of the shadow graph is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShadowFragmentRole {
    /// Holds operators of the recomputed zone.
    Recomputed,
    /// Holds unchanged operators below a low cut on an internal state table, rebuilt in the
    /// shadow because that table cannot be read with a change log yet.
    RebuiltBelowLowCut,
    /// Materializes the high cut into the staging table.
    Staging,
}

/// A fragment of the shadow graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowFragment {
    /// Id in the shadow graph. The meta service requires the local ids of a graph to be
    /// `0..n`, so the fragments are renumbered.
    pub fragment_id: u32,
    /// Id in the new plan after the `NoShuffle` insertions; `None` for the staging fragment.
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

/// The shadow of an alteration: a fragment graph to create as a separate streaming job, and
/// how it maps to the new plan.
#[derive(Debug, Clone)]
pub struct ShadowPlan {
    /// The fragment graph of the shadow job.
    pub graph: PbStreamFragmentGraph,
    /// The table of the shadow job: the staging table of the high cut.
    pub staging_table: PbTable,
    /// The staging fragment, in the shadow graph.
    pub staging_fragment_id: u32,
    pub high_cut: HighCut,
    /// The fragment whose root produces the high cut, in the shadow graph.
    pub producer_fragment_id: u32,
    /// The kept fragment that consumes the high cut, in the new plan after insertions.
    pub consumer_fragment_id: u32,
    /// The dispatch strategy of the edge of the high cut in the new plan (producer to
    /// consumer), which the switch-over installs in place of the edge to the staging fragment.
    pub high_cut_strategy: DispatchStrategy,
    /// The fragments of the shadow graph, ordered by id.
    pub fragments: Vec<ShadowFragment>,
    pub low_cut_reads: Vec<LowCutRead>,
    /// `NoShuffle` insertions applied to the new plan, with the fragment each one created.
    pub insertions: Vec<(NoShuffleInsertion, u32)>,
    /// Edges of the new plan (ids after insertions) from a shadow fragment to a kept fragment
    /// other than the high cut (a rebuilt operator also read by kept operators): they are not
    /// part of the shadow.
    pub dropped_edges: Vec<(u32, u32)>,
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
        let [high_cut] = &self.high_cuts[..] else {
            return Err(refuse!(
                "{} high cuts: the shadow supports exactly one for now",
                self.high_cuts.len()
            ));
        };

        let insertions = self
            .apply_no_shuffle_insertions(&mut graph)
            .map_err(|e| refuse!("{}", e.0))?;
        // Ids for the staging fragment and its operators, above all ids of the new plan.
        let staging_fragment_id = graph
            .fragments
            .keys()
            .map(|id| id.as_raw_id() + 1)
            .max()
            .unwrap_or(0);
        let mut next_operator_id = graph.edges.iter().map(|e| e.link_id + 1).max().unwrap_or(0);
        for fragment in graph.fragments.values() {
            if let Some(node) = fragment.node.as_ref() {
                visit_stream_node(node, |n| {
                    next_operator_id = next_operator_id.max(n.operator_id.as_raw_id() + 1)
                });
            }
        }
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
        for op in &plan.ops {
            let f = op.pos.fragment_id;
            if shadow_fragments.contains(&f)
                && !zone_fragments.contains(&f)
                && let Some(reason) = zone_refusal(op)
            {
                return Err(refuse!(
                    "{}@f{f} would be rebuilt below a low cut on an internal state table \
                     (reading that table needs a change log, not available yet): {reason}",
                    op.name
                ));
            }
        }

        // The high cut: the producer is the root of a zone fragment, the consumer is kept.
        let producer = &plan.ops[locate(&high_cut.producer.pos)?];
        let consumer = &plan.ops[locate(&high_cut.consumer.pos)?];
        let producer_fragment_id = producer.pos.fragment_id;
        let consumer_fragment_id = consumer.pos.fragment_id;
        if !producer.pos.path.is_empty() || !zone_fragments.contains(&producer_fragment_id) {
            return Err(refuse!(
                "the producer of the high cut is not the root of a recomputed fragment"
            ));
        }
        if shadow_fragments.contains(&consumer_fragment_id) {
            return Err(refuse!(
                "the consumer of the high cut is part of the shadow"
            ));
        }

        let staging_table = staging_table_catalog(
            &high_cut.staging_format,
            &producer.node.fields,
            &producer.node.stream_key,
            options,
        )?;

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
        let mut high_cut_strategy = None;
        for edge in std::mem::take(&mut graph.edges) {
            let (u, d) = (edge.upstream_id.as_raw_id(), edge.downstream_id.as_raw_id());
            match (shadow_fragments.contains(&u), shadow_fragments.contains(&d)) {
                (true, true) => edges.push(edge),
                (true, false) if (u, d) == (producer_fragment_id, consumer_fragment_id) => {
                    high_cut_strategy = edge.dispatch_strategy
                }
                (true, false) => dropped_edges.push((u, d)),
                _ => {}
            }
        }
        let high_cut_strategy = high_cut_strategy
            .ok_or_else(|| refuse!("no edge of the new plan carries the high cut"))?;
        let mut kept_fragments: BTreeMap<FragmentId, StreamFragment> = BTreeMap::new();
        for (id, fragment) in std::mem::take(&mut graph.fragments) {
            if shadow_fragments.contains(&id.as_raw_id()) {
                kept_fragments.insert(id, fragment);
            }
        }

        // The staging fragment: `Materialize` of the staging table over an exchange that
        // distributes the stream of the high cut like the stored copy.
        let exchange_id = next_operator_id;
        let materialize_id = next_operator_id + 1;

        let singleton = staging_table.distribution_key.is_empty();
        let strategy = DispatchStrategy {
            r#type: if singleton {
                DispatcherType::Simple
            } else {
                DispatcherType::Hash
            } as i32,
            dist_key_indices: staging_table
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
        let materialize = StreamNode {
            operator_id: StreamNodeLocalOperatorId::new(materialize_id),
            input: vec![exchange],
            stream_key: producer.node.stream_key.clone(),
            stream_kind: producer.node.stream_kind,
            identity: "StreamMaterialize".to_owned(),
            fields: producer.node.fields.clone(),
            node_body: Some(NodeBody::Materialize(Box::new(MaterializeNode {
                // Filled by the meta service, as for any materialized view.
                table_id: TableId::new(0),
                table: None,
                column_orders: staging_table.pk.clone(),
                ..Default::default()
            }))),
        };
        kept_fragments.insert(
            FragmentId::new(staging_fragment_id),
            StreamFragment {
                fragment_id: FragmentId::new(staging_fragment_id),
                node: Some(materialize),
                fragment_type_mask: mask_of([FragmentTypeFlag::Mview]),
                requires_singleton: singleton,
            },
        );
        edges.push(StreamFragmentEdge {
            dispatch_strategy: Some(strategy),
            link_id: exchange_id,
            upstream_id: FragmentId::new(producer_fragment_id),
            downstream_id: FragmentId::new(staging_fragment_id),
        });
        fragments.push(ShadowFragment {
            fragment_id: staging_fragment_id,
            plan_fragment_id: None,
            role: ShadowFragmentRole::Staging,
        });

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

        Ok(ShadowPlan {
            graph,
            staging_table,
            staging_fragment_id: renumbered[&staging_fragment_id],
            high_cut: high_cut.clone(),
            producer_fragment_id: renumbered[&producer_fragment_id],
            consumer_fragment_id,
            high_cut_strategy,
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
            "Shadow: {} fragments, staging table `{}` (fragment {}) for the high cut {} -> {} \
             input {}",
            self.fragments.len(),
            self.staging_table.name,
            self.staging_fragment_id,
            self.high_cut.producer,
            self.high_cut.consumer,
            self.high_cut.input,
        )];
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
