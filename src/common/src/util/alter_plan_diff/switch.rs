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
//! - the fragments of the shadow job are adopted by the view, with their state tables: the
//!   recomputed fragments, and the unchanged fragments that the shadow rebuilt below a low cut
//!   on an internal state table. The fragment in place of such a rebuilt fragment is replaced
//!   when it only fed replaced fragments; otherwise it keeps running for the kept fragments it
//!   feeds, next to its adopted copy (it is *duplicated*);
//! - for each high cut ([`CutSwitch`]), the staging fragment stops, and a reconcile fragment
//!   ([`CutSwitch::reconcile_node`]), distributed like the staging fragment, is put on the edge
//!   of the high cut: it merges the stored copy with the staging table and emits the diff to the
//!   kept consumer, then passes the live stream of the adopted producer through;
//! - a second barrier replaces each reconcile fragment with the direct edge of the new plan
//!   from the producer to the consumer.
//!
//! All the high cuts of an alteration are switched by the same two barriers. A kept consumer
//! may absorb several diffs (e.g. on both inputs of a join): each input receives the diff of
//! its own stored copy, then its live stream.
//!
//! The kept fragments never restart, with one exception: when a high cut falls inside a
//! fragment in place, or on a `NoShuffle` edge, the fragment of the consumer is *rebuilt*
//! ([`RebuiltConsumer`]). Its operators above the cut are unchanged and keep their state tables
//! (same ids, same vnodes): only its actors are recreated, with the same workers and vnode
//! bitmaps, and the subtree below the cut becomes an input from the adopted producer through a
//! hash exchange on the distribution key of the stored copy, which partitions rows exactly like
//! the state of the consumer. Cases that this version cannot switch safely are refused with a
//! reason, before anything is changed.
//!
//! [`AlterPlanDiff::check_switch`] runs the same planning before the shadow job exists, against
//! the shadow job as it would be deployed: the frontend asks the meta service for it, so that a
//! refused alteration fails before building a shadow that would be dropped hours later.

use std::collections::{BTreeSet, HashMap, HashSet};

use risingwave_pb::catalog::{PbSinkType, PbTable};
use risingwave_pb::id::SinkId;
use risingwave_pb::meta::list_table_fragments_response::{FragmentInfo, TableFragmentInfo};
use risingwave_pb::stream_plan::stream_node::{NodeBody, StreamKind};
use risingwave_pb::stream_plan::{
    DispatchStrategy, DispatcherType, MergeNode, PbStreamFragmentGraph, ReconcileNode,
    ReconcileSide, SinkLogStoreType, SinkNode, StreamNode, StreamScanType,
};

use super::canonical::{is_cleaned, is_time_dependent};
use super::graph::{CHAIN_MERGE_IDENTITY, simulate_deployment};
use super::no_shuffle::{mask_of, tree_flags};
use super::shadow::{ShadowFragmentRole, ShadowOptions, ShadowPlan, ShadowRefusal};
use super::{AlterPlanDiff, FragmentStatus, PlanGraph};
use crate::catalog::TableDesc;
use crate::hash::VnodeCountCompat;
use crate::util::iter_util::ZipEqFast;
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
    /// Kept fragments whose operators the shadow also rebuilt below a low cut: they keep feeding
    /// kept fragments, and the adopted copy feeds the adopted fragments. A subset of
    /// [`Self::kept_fragments`].
    pub duplicated_fragments: Vec<u32>,
    /// Fragments of the shadow job adopted by the view (the staging fragments excluded).
    pub adopted_fragments: Vec<u32>,
    /// The high cuts, in the order of the shadow ([`ShadowPlan::cuts`]). All of them are
    /// switched by the same two barriers.
    pub cuts: Vec<CutSwitch>,
    /// State tables of the replaced fragments, dropped once the switch is committed. A stored
    /// copy on the producer side is among them: it is read by the reconciliation, then dropped.
    /// The staging tables are among them too.
    pub dropped_state_table_ids: Vec<u32>,
    /// State tables of the adopted fragments, which now belong to the view.
    pub adopted_state_table_ids: Vec<u32>,
}

/// The switch-over of one high cut.
#[derive(Debug, Clone)]
pub struct CutSwitch {
    /// The fragment of the shadow job that materializes the staging table of the high cut. It
    /// stops at the switch barrier.
    pub staging_fragment: u32,
    /// The adopted fragment whose output is the high cut.
    pub producer_fragment: u32,
    /// The fragment that consumes the high cut and absorbs the diff: a kept fragment, or the
    /// rebuilt fragment ([`Self::rebuilt_consumer`]). Several high cuts may share a consumer
    /// (e.g. both inputs of a join), kept or rebuilt.
    pub consumer_fragment: u32,
    /// The replaced fragment that fed the consumer before the switch, if the high cut was an
    /// edge between fragments in place (`None` when it falls inside a fragment).
    pub old_producer_fragment: Option<u32>,
    /// Set when the consumer fragment is rebuilt: the high cut falls inside a fragment in
    /// place, or on a `NoShuffle` edge, or the fragment is rebuilt for another high cut. All
    /// the high cuts into a rebuilt fragment carry the same node, which reads all of them.
    pub rebuilt_consumer: Option<RebuiltConsumer>,
    /// Edge from the producer to the staging fragment in place: the reconcile fragment takes
    /// the place of the staging fragment, with the same distribution.
    pub staging_strategy: DispatchStrategy,
    /// Edge of the high cut: from the reconcile fragment to the consumer during the switch,
    /// then from the producer to the consumer. That of the new plan, except for a rebuilt
    /// consumer, which receives a hash exchange instead of the `NoShuffle` of the new plan.
    pub high_cut_strategy: DispatchStrategy,
    /// Root node of the reconcile fragment: the node of the staging fragment, with the
    /// `Materialize` (or `Arrange`) of the staging table replaced by a `Reconcile` of the
    /// stored copy and of the staging table.
    pub reconcile_node: StreamNode,
    /// The table holding the old version of the stream of the high cut.
    pub stored_copy_table_id: u32,
    /// The staging table: the table of the shadow job for the first high cut, an internal
    /// table of the shadow job for the others.
    pub staging_table_id: u32,
}

impl CutSwitch {
    /// Whether the diff is computed from a scan of an upstream table
    /// ([`Self::stored_copy_table_id`]) during the switch-over.
    pub fn recomputes_upstream_table(&self) -> bool {
        matches!(
            self.reconcile_node.node_body.as_ref(),
            Some(NodeBody::Reconcile(r)) if r.recompute.is_some()
        )
    }
}

impl SwitchPlan {
    /// The staging fragment of the first high cut, which holds the table of the shadow job (and
    /// the intent of the switch-over in the catalog).
    pub fn staging_fragment(&self) -> u32 {
        self.cuts[0].staging_fragment
    }

    /// The producer of the first high cut: adopted by the view once the switch-over is
    /// committed.
    pub fn producer_fragment(&self) -> u32 {
        self.cuts[0].producer_fragment
    }

    /// The rebuilt consumers of the high cuts, each once.
    pub fn rebuilt_consumers(&self) -> impl Iterator<Item = &RebuiltConsumer> {
        let mut seen = HashSet::new();
        self.cuts
            .iter()
            .filter_map(|c| c.rebuilt_consumer.as_ref())
            .filter(move |r| seen.insert(r.fragment_id))
    }

    /// The distinct consumer fragments of the high cuts.
    pub fn consumer_fragments(&self) -> Vec<u32> {
        let mut consumers: Vec<u32> = self.cuts.iter().map(|c| c.consumer_fragment).collect();
        consumers.sort_unstable();
        consumers.dedup();
        consumers
    }
}

/// The fragment of the consumer of a high cut, rebuilt by the switch-over, once for all the
/// high cuts it receives.
///
/// The operators of the fragment above the cut are unchanged: they keep their state tables
/// (same ids, same vnodes) and only get new actors, placed like the old ones (same workers,
/// same vnode bitmaps), so that the edges with the other kept fragments stay valid. The subtree
/// below the cut is replaced by an input from the adopted producer, through a hash exchange on
/// the distribution key of the stored copy. The stored copy is a state table of this fragment
/// in place, so that key partitions the rows exactly as the state of the fragment.
///
/// The fragment keeps its id: downstream fragments, including those of other jobs, keep
/// reading it and only receive the new actors.
#[derive(Debug, Clone)]
pub struct RebuiltConsumer {
    /// The fragment in place, which keeps its id.
    pub fragment_id: u32,
    /// The new root node: the operators above the cuts, reading the producer of each high cut
    /// through a `Merge`.
    pub node: StreamNode,
    /// The fragment type mask of the new node.
    pub fragment_type_mask: u32,
    /// The state tables of the new node, the table of the view included: those of the fragment
    /// in place, without the tables of the subtree below the cut.
    pub state_table_ids: Vec<u32>,
    /// The kept fragments that feed the operators above the cut. Their dispatchers to this
    /// fragment are updated with the new actors.
    pub upstream_fragments: Vec<u32>,
    /// The fragments, of this job or of upstream jobs, that only fed the subtree below the cut:
    /// their edges to this fragment are removed.
    pub removed_upstream_fragments: Vec<u32>,
}

/// Operators that can be recreated with new actors over their state tables, like after a
/// recovery, without any information from the meta service besides their node: their whole
/// state is in their state tables, or they have none.
fn rebuild_refusal(node: &StreamNode) -> Option<String> {
    let mut refusal = None;
    visit_stream_node(node, |n| {
        if refusal.is_some() {
            return;
        }
        let allowed = matches!(
            n.node_body.as_ref(),
            Some(
                NodeBody::Materialize(_)
                    | NodeBody::Project(_)
                    | NodeBody::Filter(_)
                    | NodeBody::HashAgg(_)
                    | NodeBody::SimpleAgg(_)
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
                    | NodeBody::Sink(_)
            )
        );
        if let Some(NodeBody::Sink(sink)) = n.node_body.as_ref()
            && let Some(reason) = sink_rebuild_refusal(sink)
        {
            refusal = Some(reason);
        } else if !allowed {
            refusal = Some(format!(
                "{} is kept above the cut, in the fragment whose actors the switch-over \
                 rebuilds: recreating it is not supported",
                n.node_body
                    .as_ref()
                    .map(|b| b.to_string())
                    .unwrap_or_default()
            ));
        } else if is_time_dependent(n) {
            refusal = Some(
                "an operator kept above the cut depends on time or watermarks: its fragment \
                 cannot be rebuilt"
                    .to_owned(),
            );
        }
    });
    refusal
}

/// Connectors whose sink actors register with a coordinator of the meta service.
const COORDINATED_CONNECTORS: &[&str] = &["iceberg", "deltalake", "snowflake_v2", "redshift"];

fn sink_connector(sink: &SinkNode) -> String {
    sink.sink_desc
        .as_ref()
        .and_then(|desc| desc.properties.get("connector"))
        .map(|c| c.to_lowercase())
        .unwrap_or_default()
}

/// Why the actors of `sink` cannot be recreated by a switch-over. The new actors of a decoupled
/// sink read its log store again from the last position committed by the old ones, like after a
/// recovery.
fn sink_rebuild_refusal(sink: &SinkNode) -> Option<String> {
    let name = sink
        .sink_desc
        .as_ref()
        .map(|d| d.name.as_str())
        .unwrap_or_default();
    let connector = sink_connector(sink);
    if COORDINATED_CONNECTORS.contains(&connector.as_str()) {
        return Some(format!(
            "the actors of sink {name} would be rebuilt, and those of a {connector} sink commit \
             together through a coordinator: replacing them during a switch-over is not supported"
        ));
    }
    matches!(
        sink_delivery(sink),
        SinkDelivery::CheckpointTransactional | SinkDelivery::Unsafe
    )
    .then(|| {
        format!(
            "the actors of sink {name} would be rebuilt, which needs a decoupled sink. Recreate \
             the sink after `SET sink_decouple = true`, then retry"
        )
    })
}

/// Whether the table forgets rows by watermark or TTL.
pub fn table_forgets_rows(table: &PbTable) -> bool {
    is_cleaned(table)
}

/// Why the job in place `job`, a sink, cannot receive the diff of an alteration of a view that it
/// reads directly, whatever the alteration: the target must end up as if the sink had been
/// created with the new definition.
pub fn direct_sink_refusal(job: &TableFragmentInfo) -> Option<String> {
    let mut found = false;
    let mut refusal = None;
    for fragment in &job.fragments {
        let Ok(node) = fragment_node(fragment) else {
            return Some(format!("fragment {} has no actor in place", fragment.id));
        };
        visit_stream_node(node, |n| {
            if refusal.is_some() {
                return;
            }
            match n.node_body.as_ref() {
                Some(NodeBody::Sink(sink)) => {
                    found = true;
                    let Some(desc) = sink.sink_desc.as_ref() else {
                        refusal = Some("the sink has no description".to_owned());
                        return;
                    };
                    let exact = [PbSinkType::Upsert as i32, PbSinkType::Retract as i32]
                        .contains(&desc.sink_type);
                    refusal = if !exact || desc.ignore_delete() {
                        Some(format!(
                            "sink {} is append-only or ignores deletes: the rows already \
                             delivered under the old definition could not be corrected at its \
                             target",
                            desc.name
                        ))
                    } else {
                        sink_delivery_refusal(sink)
                    };
                }
                Some(NodeBody::StreamScan(scan)) => {
                    // `since_timestamp` reads the changes of the table as an upsert stream.
                    let since_timestamp = scan.stream_scan_type()
                        == StreamScanType::SnapshotBackfill
                        && n.stream_kind == StreamKind::Upsert as i32;
                    if scan.stream_scan_type() == StreamScanType::UpstreamOnly || since_timestamp {
                        refusal = Some(
                            "the sink was created without the snapshot of its upstream table \
                             (snapshot = false): its target does not hold the whole result of \
                             the old definition, so the difference between the two definitions \
                             would be wrong for it"
                                .to_owned(),
                        );
                    }
                }
                _ => {}
            }
        });
    }
    refusal.or_else(|| {
        (!found).then(|| {
            "the job in place has no sink operator that can receive a diff (iceberg sink with a \
             primary key index, or fragments not available)"
                .to_owned()
        })
    })
}

/// Upstream fragments of the `Merge` leaves of a tree.
fn merge_upstreams(node: &StreamNode) -> Vec<u32> {
    let mut out = Vec::new();
    visit_stream_node(node, |n| {
        if let Some(NodeBody::Merge(m)) = n.node_body.as_ref() {
            out.push(m.upstream_fragment_id.as_raw_id());
        }
    });
    out
}

fn node_at_mut<'a>(mut node: &'a mut StreamNode, path: &[u32]) -> Option<&'a mut StreamNode> {
    for &i in path {
        node = node.input.get_mut(i as usize)?;
    }
    Some(node)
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
pub(super) fn shape(node: &StreamNode) -> Vec<String> {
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
        let staging_fragment = real(shadow.staging_fragment_id());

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
        // Each fragment of the plan is expected at a known place: pair them all, so that a
        // staging fragment other than the root, fed by operators that are ambiguous bottom-up
        // (two identical forwarders of a shared producer), is still recognised.
        let fragment_pairs: Vec<(u32, u32)> = shadow
            .graph
            .fragments
            .keys()
            .map(|local| (local.as_raw_id(), real(local.as_raw_id())))
            .collect();
        let same = AlterPlanDiff::compute_with_fragment_pairs(
            &deployed_shadow,
            &planned_shadow,
            &fragment_pairs,
        );
        let mismatch = !same.is_unchanged()
            || same.fragments().iter().any(|f| {
                f.status
                    != FragmentStatus::Kept {
                        old_fragment_id: real(f.new_fragment_id),
                        chained_old_fragments: vec![],
                        absorbs_diff: false,
                    }
            });
        if mismatch {
            return Err(refuse!(
                "the shadow job in place is not the shadow of this definition: the plan changed \
                 since the shadow was built"
            ));
        }
        // Every fragment of the shadow job but the staging fragments is adopted by the view: the
        // recomputed fragments, and the unchanged fragments rebuilt below a low cut on an
        // internal state table, which feed the recomputed ones.
        let adopted_fragments: Vec<u32> = shadow
            .fragments
            .iter()
            .filter(|f| f.role != ShadowFragmentRole::Staging)
            .map(|f| real(f.fragment_id))
            .collect();

        // Fragments of the new plan (ids after the insertions) built in the shadow, and those
        // among them rebuilt below a low cut.
        let in_shadow: HashSet<u32> = shadow
            .fragments
            .iter()
            .filter_map(|f| f.plan_fragment_id)
            .collect();
        let rebuilt_below: HashSet<u32> = shadow
            .fragments
            .iter()
            .filter(|f| f.role == ShadowFragmentRole::RebuiltBelowLowCut)
            .filter_map(|f| f.plan_fragment_id)
            .collect();

        // Fragments of the view: every fragment is kept as is, replaced, or, for the fragment
        // of the consumer of a high cut, rebuilt. A fragment of the new plan that splits a
        // fragment in place is either the kept part of that fragment above its high cuts, which
        // must hold their consumers, everything below them being built in the shadow, or a
        // fragment whose parts are all built in the shadow.
        //
        // A fragment in place whose operators are all built in the shadow, part of them as
        // unchanged operators rebuilt below a low cut (its *counterpart*), is replaced when it
        // only fed replaced fragments, or a consumer through an edge that a cut removes: the
        // adopted copy takes its place. Otherwise it also feeds kept fragments, and it keeps
        // running for them next to the adopted copy, which feeds the adopted fragments. The
        // stream it gives a kept fragment other than a consumer is unchanged by the new
        // definition (a changed stream would be another high cut), so each chain stays
        // consistent with the copy it reads.
        let mut kept = BTreeSet::new();
        let mut counterparts = BTreeSet::new();
        let mut replaced: BTreeSet<u32> = diff.replaced_fragments().iter().copied().collect();
        // For each high cut, the fragment in place split at the cut, if any.
        let mut split: Vec<Option<u32>> = vec![None; shadow.cuts.len()];
        let mut split_in_shadow = BTreeSet::new();
        // The fragment in place that holds the consumer of each high cut. After an earlier
        // switch-over that rebuilt a consumer, it may be another fragment than the one holding
        // the root of the new fragment of the consumer (`chained_old_fragments`).
        let consumers_in_place: Vec<u32> = shadow
            .cuts
            .iter()
            .map(|c| c.high_cut.consumer_in_place.fragment_id)
            .collect();
        // The fragments in place that feed the inputs of high cuts, directly or not.
        let view_edges = job_edges(view);
        let view_fragments: HashMap<u32, &FragmentInfo> = view
            .fragments
            .iter()
            .map(|f| (f.id.as_raw_id(), f))
            .collect();
        let fragments_below_cuts = |cuts: &[usize]| -> Result<BTreeSet<u32>> {
            let mut stack = vec![];
            for &c in cuts {
                let high_cut = &shadow.cuts[c].high_cut;
                let consumer = &high_cut.consumer_in_place;
                let input = view_fragments
                    .get(&consumer.fragment_id)
                    .map(|f| fragment_node(f))
                    .transpose()?
                    .and_then(|node| node_at(node, &consumer.path))
                    .and_then(|node| node.input.get(high_cut.input as usize))
                    .ok_or_else(|| {
                        refuse!(
                            "{} has no input {} in place",
                            high_cut.consumer,
                            high_cut.input
                        )
                    })?;
                stack.extend(merge_upstreams(input));
            }
            let mut below = BTreeSet::new();
            while let Some(f) = stack.pop() {
                if view_fragments.contains_key(&f) && below.insert(f) {
                    stack.extend(
                        view_edges
                            .keys()
                            .filter(|(_, downstream)| *downstream == f)
                            .map(|(upstream, _)| *upstream),
                    );
                }
            }
            Ok(below)
        };
        for fragment in diff.fragments() {
            let id = fragment.new_fragment_id;
            match &fragment.status {
                FragmentStatus::Kept {
                    old_fragment_id,
                    chained_old_fragments,
                    ..
                } => {
                    let olds = std::iter::once(*old_fragment_id)
                        .chain(chained_old_fragments.iter().copied());
                    if rebuilt_below.contains(&id) {
                        counterparts.extend(olds);
                    } else {
                        kept.extend(olds);
                    }
                }
                FragmentStatus::Recomputed { .. } => {}
                FragmentStatus::Split {
                    old_fragment_id,
                    chained_old_fragments,
                    ..
                } => {
                    let parts: Vec<u32> = std::iter::once(id)
                        .chain(
                            shadow
                                .insertions
                                .iter()
                                .filter(|(i, _)| i.fragment_id == id)
                                .map(|(_, f)| *f),
                        )
                        .collect();
                    let cuts_here: Vec<usize> = shadow
                        .cuts
                        .iter()
                        .enumerate()
                        .filter(|(_, c)| c.consumer_fragment_id == id)
                        .map(|(i, _)| i)
                        .collect();
                    // The high cuts carried by an exchange inserted into this fragment: they
                    // fall inside the fragment in place.
                    let inside: Vec<usize> = cuts_here
                        .iter()
                        .copied()
                        .filter(|&c| {
                            let high_cut = &shadow.cuts[c].high_cut;
                            shadow.insertions.iter().any(|(i, _)| {
                                i.fragment_id == id
                                    && i.consumer_path == high_cut.consumer.pos.path
                                    && i.input == high_cut.input
                            })
                        })
                        .collect();
                    if !inside.is_empty()
                        && !in_shadow.contains(&id)
                        && parts[1..].iter().all(|p| in_shadow.contains(p))
                    {
                        // Everything below the high cuts is built in the shadow. An inserted
                        // exchange that is not a high cut is a low cut inside the fragment: the
                        // unchanged operators below it are rebuilt in the shadow from their
                        // scans, and their state in place is dropped.
                        //
                        // The whole fragments in place keep running, except those below a high
                        // cut (laid out apart by an earlier switch-over), which have a
                        // counterpart in the shadow. The split one, if any, must hold the
                        // consumers of all the high cuts into this fragment, and is rebuilt
                        // below, once for all of them, unless it is below them too.
                        let below = fragments_below_cuts(&cuts_here)?;
                        let (olds_below, olds_kept): (Vec<u32>, Vec<u32>) = chained_old_fragments
                            .iter()
                            .copied()
                            .partition(|f| below.contains(f));
                        counterparts.extend(olds_below);
                        kept.extend(olds_kept);
                        match old_fragment_id {
                            Some(old)
                                if cuts_here.iter().all(|&c| consumers_in_place[c] == *old) =>
                            {
                                for &c in &cuts_here {
                                    split[c] = Some(*old);
                                }
                            }
                            None => {}
                            Some(old)
                                if below.contains(old)
                                    && cuts_here.iter().all(|&c| consumers_in_place[c] != *old) =>
                            {
                                split_in_shadow.insert(*old);
                            }
                            Some(old) => {
                                return Err(refuse!(
                                    "fragment {id} of the new plan splits the fragment {old} in \
                                     place, which does not hold the consumer of every high cut \
                                     into it: not supported by the switch-over yet"
                                ));
                            }
                        }
                    } else if (old_fragment_id.is_some() || !chained_old_fragments.is_empty())
                        && parts.iter().all(|p| in_shadow.contains(p))
                    {
                        split_in_shadow.extend(old_fragment_id.iter().copied());
                        split_in_shadow.extend(chained_old_fragments.iter().copied());
                    } else {
                        return Err(refuse!(
                            "fragment {} of the new plan splits a fragment in place \
                             below a part that keeps running: rebuilding it is not supported \
                             by the switch-over yet",
                            fragment.new_fragment_id
                        ));
                    }
                }
            }
        }

        // The consumer of each high cut. It is rebuilt when the cut falls inside its fragment
        // in place, or when the edge of the cut is a `NoShuffle`: the adopted producer is not
        // placed like the consumer, so its output must be shuffled.
        let mut consumers: Vec<(u32, bool)> = Vec::with_capacity(shadow.cuts.len());
        for (i, cut) in shadow.cuts.iter().enumerate() {
            consumers.push(match split[i] {
                Some(old) => (old, true),
                None if kept.contains(&consumers_in_place[i]) => (
                    consumers_in_place[i],
                    cut.high_cut_strategy.r#type() == DispatcherType::NoShuffle,
                ),
                None => {
                    return Err(refuse!(
                        "the consumer of the high cut {} -> {} is neither a kept fragment nor \
                         the kept part of a fragment in place: not supported by the switch-over \
                         yet",
                        cut.high_cut.producer,
                        cut.high_cut.consumer
                    ));
                }
            });
        }
        // A rebuilt fragment gets one new node for all the high cuts it receives: a high cut
        // into a fragment rebuilt for another one is part of that node too, its `Merge` from the
        // old producer replaced by a `Merge` from the adopted producer.
        let rebuilt_fragments: BTreeSet<u32> = consumers
            .iter()
            .filter(|(_, rebuild)| *rebuild)
            .map(|(f, _)| *f)
            .collect();
        // Whether each high cut needs the rebuild by itself (it falls inside the fragment, or
        // on a `NoShuffle` edge), or only shares a fragment rebuilt for another high cut.
        let own_rebuild: Vec<bool> = consumers.iter().map(|&(_, rebuild)| rebuild).collect();
        for consumer in &mut consumers {
            consumer.1 = rebuilt_fragments.contains(&consumer.0);
        }
        for f in &rebuilt_fragments {
            kept.remove(f);
            replaced.remove(f);
        }
        // A split fragment all built in the shadow holds rebuilt operators or not: it is decided
        // below with the counterparts.
        for old in &split_in_shadow {
            replaced.remove(old);
        }
        counterparts.extend(split_in_shadow.iter().copied());
        for &(consumer, _) in &consumers {
            if counterparts.contains(&consumer) {
                return Err(refuse!(
                    "the consumer {consumer} of a high cut is rebuilt in the shadow"
                ));
            }
        }

        // For each high cut: the fragment that fed the consumer before the switch, if the cut is
        // an edge; for a rebuilt consumer, its inputs below the cut, which disappear, and those
        // above it, which stay.
        struct CutInPlace<'a> {
            consumer: u32,
            rebuild: bool,
            consumer_node: &'a StreamNode,
            old_producer: Option<u32>,
            inputs_below_cut: Vec<u32>,
            inputs_above_cut: Vec<u32>,
        }
        let mut in_place_cuts = Vec::with_capacity(shadow.cuts.len());
        for ((cut, &(consumer, rebuild)), &own) in shadow
            .cuts
            .iter()
            .zip_eq_fast(&consumers)
            .zip_eq_fast(&own_rebuild)
        {
            let high_cut = &cut.high_cut;
            let consumer_node = fragment_node(view_fragments[&consumer])?;
            let below_cut = node_at(consumer_node, &high_cut.consumer_in_place.path)
                .and_then(|n| n.input.get(high_cut.input as usize))
                .ok_or_else(|| {
                    refuse!(
                        "{} has no input {} in place",
                        high_cut.consumer,
                        high_cut.input
                    )
                })?;
            let old_producer = match below_cut.node_body.as_ref() {
                Some(NodeBody::Merge(merge)) => Some(merge.upstream_fragment_id.as_raw_id()),
                _ if own => None,
                _ => {
                    return Err(refuse!(
                        "input {} of {} in place is not an exchange",
                        high_cut.input,
                        high_cut.consumer
                    ));
                }
            };
            let (inputs_below_cut, inputs_above_cut) = if rebuild {
                let below: Vec<u32> = merge_upstreams(below_cut);
                let mut above = merge_upstreams(consumer_node);
                for u in &below {
                    if let Some(i) = above.iter().position(|a| a == u) {
                        above.remove(i);
                    }
                }
                (below, above)
            } else {
                (vec![], vec![])
            };
            in_place_cuts.push(CutInPlace {
                consumer,
                rebuild,
                consumer_node,
                old_producer,
                inputs_below_cut,
                inputs_above_cut,
            });
        }
        // Two high cuts never share an edge in place. In a rebuilt fragment, no high cut falls
        // below another one: each replaces its own subtree of the node in place.
        for (i, a) in in_place_cuts.iter().enumerate() {
            for (j, b) in in_place_cuts.iter().enumerate().skip(i + 1) {
                if a.rebuild && a.consumer == b.consumer {
                    let below = |k: usize| {
                        let high_cut = &shadow.cuts[k].high_cut;
                        let mut path = high_cut.consumer_in_place.path.clone();
                        path.push(high_cut.input);
                        path
                    };
                    let (pa, pb) = (below(i), below(j));
                    if pa.starts_with(&pb) || pb.starts_with(&pa) {
                        return Err(refuse!(
                            "two high cuts into fragment {} in place fall one below the other: \
                             not supported",
                            a.consumer
                        ));
                    }
                }
                if a.old_producer.is_some()
                    && (a.old_producer, a.consumer) == (b.old_producer, b.consumer)
                {
                    return Err(refuse!(
                        "two high cuts replace the edge from fragment {} to fragment {} in place: \
                         not supported",
                        a.old_producer.unwrap_or_default(),
                        a.consumer
                    ));
                }
            }
        }

        // Whether the edge `u -> d` in place is removed by a high cut: from the old producer to
        // the consumer, or into the subtree below the cut of a rebuilt consumer.
        let feeds_removed_cut_edge = |u: u32, d: u32| {
            in_place_cuts.iter().any(|c| {
                d == c.consumer
                    && (Some(u) == c.old_producer
                        || (c.rebuild
                            && c.inputs_below_cut.contains(&u)
                            && !c.inputs_above_cut.contains(&u)))
            })
        };
        // Counterparts that only feed replaced fragments, or a consumer through an edge that a
        // cut removes, are replaced, from the top down.
        let mut downstreams: HashMap<u32, Vec<u32>> = HashMap::new();
        for &(upstream, downstream) in view_edges.keys() {
            downstreams.entry(upstream).or_default().push(downstream);
        }
        loop {
            let newly_replaced: Vec<u32> = counterparts
                .iter()
                .copied()
                .filter(|c| !replaced.contains(c))
                .filter(|c| {
                    downstreams.get(c).is_some_and(|ds| {
                        ds.iter()
                            .all(|d| replaced.contains(d) || feeds_removed_cut_edge(*c, *d))
                    })
                })
                .collect();
            if newly_replaced.is_empty() {
                break;
            }
            replaced.extend(newly_replaced);
        }
        let duplicated: BTreeSet<u32> = counterparts.difference(&replaced).copied().collect();
        kept.extend(duplicated.iter().copied());
        let in_place: BTreeSet<u32> = view.fragments.iter().map(|f| f.id.as_raw_id()).collect();
        let mut accounted: BTreeSet<u32> = kept.union(&replaced).copied().collect();
        accounted.extend(consumers.iter().map(|(f, _)| *f));
        if !kept.is_disjoint(&replaced)
            || kept.len() + replaced.len() + rebuilt_fragments.len() != accounted.len()
            || accounted != in_place
        {
            return Err(refuse!(
                "the fragments in place are not split into kept {kept:?}, replaced {replaced:?} \
                 and rebuilt consumer {rebuilt_fragments:?} fragments"
            ));
        }

        for c in &in_place_cuts {
            if let Some(old_producer) = c.old_producer
                && !replaced.contains(&old_producer)
            {
                return Err(refuse!(
                    "the fragment {old_producer} that feeds the consumer {} of a high cut is not \
                     replaced",
                    c.consumer
                ));
            }
        }

        // Edges in place: the replaced fragments only feed each other and the consumers (through
        // the old producers, or below the cut of a rebuilt consumer), and the kept fragments
        // never feed a replaced fragment, nor the part of a rebuilt consumer below the cut,
        // except a duplicated counterpart, whose edges to them go with them.
        for &(upstream, downstream) in view_edges.keys() {
            let up_replaced = replaced.contains(&upstream);
            let down_replaced = replaced.contains(&downstream);
            if up_replaced && !down_replaced {
                if !feeds_removed_cut_edge(upstream, downstream) {
                    return Err(refuse!(
                        "the replaced fragment {upstream} feeds fragment {downstream}, which is \
                         not the consumer of a high cut"
                    ));
                }
            } else if duplicated.contains(&upstream) {
                // The adopted copy feeds the adopted fragments instead.
            } else if !up_replaced && down_replaced {
                return Err(refuse!(
                    "the kept fragment {upstream} feeds the replaced fragment {downstream}"
                ));
            } else if !up_replaced
                && in_place_cuts.iter().any(|c| {
                    c.rebuild && downstream == c.consumer && c.inputs_below_cut.contains(&upstream)
                })
            {
                return Err(refuse!(
                    "the kept fragment {upstream} feeds fragment {downstream} below the high cut"
                ));
            }
        }

        let shadow_edges = job_edges(shadow_job);
        let mut dropped_state_table_ids: Vec<u32> = replaced
            .iter()
            .map(|id| fragment_node(view_fragments[id]))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flat_map(|node| tables_of(node, true))
            .map(|t| t.id.as_raw_id())
            .collect();
        let mut staging_table_ids = vec![];
        let mut cuts = Vec::with_capacity(shadow.cuts.len());
        for (cut, c) in shadow.cuts.iter().zip_eq_fast(&in_place_cuts) {
            let high_cut = &cut.high_cut;
            let producer_fragment = real(cut.producer_fragment_id);
            let staging_fragment = real(cut.staging_fragment_id);

            // The stored copy and the staging table.
            let stored_copy_table_id = high_cut.stored_copy.old_table_id();
            let staging_node = fragment_node(shadow_in_place[&staging_fragment])?;
            let staging = match staging_node.node_body.as_ref() {
                Some(NodeBody::Materialize(m)) => m.table.clone(),
                Some(NodeBody::Arrange(a)) => a.table.clone(),
                _ => {
                    return Err(refuse!(
                        "the staging fragment {staging_fragment} is neither a Materialize nor an \
                         Arrange"
                    ));
                }
            }
            .ok_or_else(|| refuse!("the staging fragment {staging_fragment} has no table"))?;
            let reconcile = match &high_cut.recompute {
                Some(recompute) => {
                    // The reconcile fragment is placed like the staging fragment and reads the
                    // upstream table with its vnodes.
                    let upstream = recompute
                        .table_desc
                        .as_ref()
                        .map(|t| t.vnode_count())
                        .unwrap_or_default();
                    if upstream != staging.vnode_count() {
                        return Err(refuse!(
                            "the upstream table {stored_copy_table_id} has {upstream} vnodes and \
                             the job of the sink {}: the table cannot be read again by the \
                             switch-over",
                            staging.vnode_count()
                        ));
                    }
                    ReconcileNode {
                        merge_at_first_barrier: true,
                        recompute: Some(recompute.clone()),
                        ..Default::default()
                    }
                }
                None => {
                    let stored_copy = view
                        .fragments
                        .iter()
                        .filter_map(|f| fragment_node(f).ok())
                        .flat_map(|node| tables_of(node, false))
                        .find(|t| t.id.as_raw_id() == stored_copy_table_id)
                        .ok_or_else(|| {
                            refuse!("stored copy {stored_copy_table_id} not found in place")
                        })?;
                    check_mergeable(&stored_copy, &staging)?;
                    ReconcileNode {
                        old_copy: Some(reconcile_side(&stored_copy)?),
                        new_copy: Some(reconcile_side(&staging)?),
                        merge_at_first_barrier: true,
                        ..Default::default()
                    }
                }
            };
            let staging_strategy = shadow_edges
                .get(&(producer_fragment, staging_fragment))
                .cloned()
                .ok_or_else(|| {
                    refuse!(
                        "no edge from the producer {producer_fragment} to the staging fragment \
                         {staging_fragment}"
                    )
                })?;
            if staging_strategy.r#type() == DispatcherType::NoShuffle {
                return Err(refuse!(
                    "the staging fragment {staging_fragment} is fed by a NoShuffle edge: not \
                     supported"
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
                    "the edge from the producer to the staging fragment {staging_fragment} \
                     projects or casts columns: not supported"
                ));
            }
            if cut.high_cut_strategy.output_mapping.is_none() {
                return Err(refuse!("the edge of the high cut has no output mapping"));
            }

            // A rebuilt consumer reads the producer through an exchange that partitions rows by
            // the distribution key of the stored copy, which is that of the staging table: its
            // columns are the output of the producer as is (checked above). That is for a high
            // cut that needs the rebuild by itself, carried by a `NoShuffle` in the new plan; a
            // high cut that only shares a rebuilt fragment keeps the edge of the new plan, which
            // partitions rows like the consumer in place, whose actors keep their vnodes.
            let mut high_cut_strategy = cut.high_cut_strategy.clone();
            if c.rebuild && high_cut_strategy.r#type() == DispatcherType::NoShuffle {
                high_cut_strategy.r#type = staging_strategy.r#type;
                high_cut_strategy.dist_key_indices = staging_strategy.dist_key_indices.clone();
            } else if c.rebuild && c.old_producer.is_none() {
                return Err(refuse!(
                    "the high cut {} -> {} falls inside fragment {} in place without a NoShuffle \
                     exchange in the new plan: not supported",
                    high_cut.producer,
                    high_cut.consumer,
                    c.consumer
                ));
            }

            // The reconcile node: the staging fragment with a `Reconcile` instead of the
            // `Materialize` (or `Arrange`), reading its input from the same exchange.
            let mut reconcile_node = staging_node.clone();
            reconcile_node.identity = "StreamReconcile".to_owned();
            reconcile_node.node_body = Some(NodeBody::Reconcile(Box::new(reconcile)));
            if high_cut.recompute.is_some() {
                // The filter that keeps the staging table empty goes with the staging table.
                let filter = reconcile_node.input.pop();
                match filter.map(|f| (f.node_body, f.input)) {
                    Some((Some(NodeBody::Filter(_)), input)) => reconcile_node.input = input,
                    _ => {
                        return Err(refuse!(
                            "the staging fragment {staging_fragment} of a sink stores rows"
                        ));
                    }
                }
            }

            staging_table_ids.push(staging.id.as_raw_id());
            cuts.push(CutSwitch {
                staging_fragment,
                producer_fragment,
                consumer_fragment: c.consumer,
                old_producer_fragment: c.old_producer,
                rebuilt_consumer: None,
                staging_strategy,
                high_cut_strategy,
                reconcile_node,
                stored_copy_table_id,
                staging_table_id: staging.id.as_raw_id(),
            });
        }

        // Each rebuilt fragment gets one new node, carried by every high cut into it: the node
        // in place, with the subtree below each high cut replaced by a `Merge` from its
        // producer. The plan chains the operators there, or links them by a `NoShuffle` that
        // forwards all columns, which the fingerprints treat as a chain. The exchange is marked
        // so that a later alteration matches it with that chain.
        for &fragment_id in &rebuilt_fragments {
            let members: Vec<usize> = in_place_cuts
                .iter()
                .enumerate()
                .filter(|(_, c)| c.rebuild && c.consumer == fragment_id)
                .map(|(i, _)| i)
                .collect();
            let mut node = in_place_cuts[members[0]].consumer_node.clone();
            let mut inputs_below_cuts = vec![];
            let mut producers = vec![];
            for &i in &members {
                let high_cut = &shadow.cuts[i].high_cut;
                let producer_fragment = cuts[i].producer_fragment;
                let below = node_at_mut(&mut node, &high_cut.consumer_in_place.path)
                    .and_then(|n| n.input.get_mut(high_cut.input as usize))
                    .ok_or_else(|| refuse!("no input below the high cut in place"))?;
                producers.push(producer_fragment);
                // A high cut that only shares the rebuilt fragment is an exchange of the new
                // plan too: its `Merge` only reads the adopted producer instead of the old one.
                if shadow.cuts[i].high_cut_strategy.r#type() != DispatcherType::NoShuffle {
                    let Some(NodeBody::Merge(merge)) = below.node_body.as_mut() else {
                        return Err(refuse!(
                            "input {} of {} in place is not an exchange",
                            high_cut.input,
                            high_cut.consumer
                        ));
                    };
                    inputs_below_cuts.push(merge.upstream_fragment_id.as_raw_id());
                    merge.upstream_fragment_id = producer_fragment.into();
                    continue;
                }
                dropped_state_table_ids
                    .extend(tables_of(below, true).into_iter().map(|t| t.id.as_raw_id()));
                inputs_below_cuts.extend(merge_upstreams(below));
                *below = StreamNode {
                    operator_id: below.operator_id,
                    input: vec![],
                    stream_key: below.stream_key.clone(),
                    stream_kind: below.stream_kind,
                    identity: CHAIN_MERGE_IDENTITY.to_owned(),
                    fields: below.fields.clone(),
                    node_body: Some(NodeBody::Merge(Box::new(MergeNode {
                        upstream_fragment_id: producer_fragment.into(),
                        upstream_dispatcher_type: cuts[i].high_cut_strategy.r#type,
                        ..Default::default()
                    }))),
                };
            }
            if let Some(reason) = rebuild_refusal(&node) {
                return Err(refuse!("{reason}"));
            }
            let mut upstream_fragments: Vec<u32> = merge_upstreams(&node)
                .into_iter()
                .filter(|u| !producers.contains(u))
                .collect();
            upstream_fragments.sort_unstable();
            upstream_fragments.dedup();
            let mut removed_upstream_fragments: Vec<u32> = inputs_below_cuts
                .into_iter()
                .filter(|u| !upstream_fragments.contains(u))
                .collect();
            removed_upstream_fragments.sort_unstable();
            removed_upstream_fragments.dedup();
            let rebuilt = RebuiltConsumer {
                fragment_id,
                fragment_type_mask: mask_of(tree_flags(&node)),
                state_table_ids: tables_of(&node, false)
                    .into_iter()
                    .map(|t| t.id.as_raw_id())
                    .collect(),
                node,
                upstream_fragments,
                removed_upstream_fragments,
            };
            for &i in &members {
                cuts[i].rebuilt_consumer = Some(rebuilt.clone());
            }
        }
        dropped_state_table_ids.extend(staging_table_ids);
        // Two high cuts may read the same stored copy on the producer side.
        let mut seen = HashSet::new();
        dropped_state_table_ids.retain(|id| seen.insert(*id));
        let adopted_state_table_ids = adopted_fragments
            .iter()
            .map(|id| fragment_node(shadow_in_place[id]))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flat_map(|node| tables_of(node, true))
            .map(|t| t.id.as_raw_id())
            .collect();

        Ok(SwitchPlan {
            diff,
            shadow,
            replaced_fragments: replaced.into_iter().collect(),
            kept_fragments: kept.into_iter().collect(),
            duplicated_fragments: duplicated.into_iter().collect(),
            adopted_fragments,
            cuts,
            dropped_state_table_ids,
            adopted_state_table_ids,
        })
    }
}

/// Ids given to the shadow job by the dry run of a switch-over ([`AlterPlanDiff::check_switch`]),
/// far above the ids of the fragments and tables in place.
const DRY_RUN_FRAGMENT_ID_BASE: u32 = 1 << 30;
const DRY_RUN_TABLE_ID_BASE: u32 = 1 << 30;

impl AlterPlanDiff {
    /// Dry run of the switch-over, before the shadow job exists: plans the switch-over of the
    /// view whose fragments in place are `view` to the shadow of `new_graph` as the meta service
    /// would deploy it ([`simulate_deployment`]), with the same checks as
    /// [`Self::plan_switch`]. A refusal here means the switch-over would be refused once the
    /// shadow has caught up, so the shadow is not worth building.
    ///
    /// The result is advisory: the fragments in place may change before the switch-over, which
    /// plans everything again on the shadow job in place.
    pub fn check_switch(
        view: &TableFragmentInfo,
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
                "the alteration cannot be done in place:\n{}",
                diff.explain_lines().join("\n")
            ));
        }
        let shadow = diff.build_shadow(new_graph.clone(), options)?;
        // The meta service gives a singleton fragment one vnode, and the others the vnode count
        // of the job (`options.vnode_count`, the maximum parallelism of the shadow graph).
        let mut staging = shadow.staging_table.clone();
        staging.id = risingwave_pb::id::TableId::new(DRY_RUN_TABLE_ID_BASE - 1);
        staging.maybe_vnode_count = Some(if staging.distribution_key.is_empty() {
            1
        } else {
            options.vnode_count
        });
        let mut shadow_job = simulate_deployment(
            &shadow.graph,
            Some(&staging),
            DRY_RUN_FRAGMENT_ID_BASE,
            DRY_RUN_TABLE_ID_BASE,
        );
        for fragment in &mut shadow_job.fragments {
            for actor in &mut fragment.actors {
                if let Some(node) = actor.node.as_mut() {
                    visit_stream_node_tables_inner(node, true, true, |table, _| {
                        if table.maybe_vnode_count != Some(1) {
                            table.maybe_vnode_count = Some(options.vnode_count);
                        }
                    });
                }
            }
        }
        Self::plan_switch(view, &shadow_job, new_graph, options)
    }
}

impl SwitchPlan {
    /// Human-readable description of the switch-over, for logs.
    pub fn explain_lines(&self) -> Vec<String> {
        let mut lines = vec![format!(
            "Switch-over: replaced fragments {:?}, kept fragments {:?} (duplicated {:?}), \
             adopted fragments {:?}",
            self.replaced_fragments,
            self.kept_fragments,
            self.duplicated_fragments,
            self.adopted_fragments
        )];
        for cut in &self.cuts {
            let was = match (cut.old_producer_fragment, &cut.rebuilt_consumer) {
                (_, Some(rebuilt)) => format!(
                    "rebuilt with new actors, the cut falling inside it or on a NoShuffle edge; \
                     kept upstream fragments {:?}",
                    rebuilt.upstream_fragments
                ),
                (Some(old), None) => format!("was fed by {old}"),
                (None, None) => "no producer in place".to_owned(),
            };
            lines.push(format!(
                "  high cut: producer {} -> consumer {} ({was}), staging fragment {} replaced \
                 by a reconcile of table {} with staging table {}",
                cut.producer_fragment,
                cut.consumer_fragment,
                cut.staging_fragment,
                cut.stored_copy_table_id,
                cut.staging_table_id
            ));
        }
        lines.push(format!(
            "  dropped state tables {:?}, adopted state tables {:?}",
            self.dropped_state_table_ids, self.adopted_state_table_ids
        ));
        lines
    }
}

/// Why a fragment downstream of the high cut cannot absorb the diff of the switch-over in one
/// epoch, if it cannot (section 7.3 of the design and the audit of section 14.5).
///
/// The switch epoch holds the whole diff and everything it triggers downstream. Operators that
/// keep an epoch in memory without spilling, or that clean their state and would drop
/// corrections, are refused.
pub fn downstream_refusal(node: &StreamNode) -> Option<String> {
    downstream_refusal_impl(node, false)
}

/// [`downstream_refusal`] for a fragment of another database that reads the diff from the
/// change log of a table, once the switch epoch is committed (section 9.1 of the design).
///
/// Its operators are checked the same way, except for what only matters before the commit of
/// the switch epoch or for its atomicity, which a reader of another database never gets: a sink
/// that delivers as it goes cannot deliver a diff that a rollback would undo, and a synced log
/// store may spread the diff over several epochs of its database.
pub fn cross_db_downstream_refusal(node: &StreamNode) -> Option<String> {
    downstream_refusal_impl(node, true)
}

fn downstream_refusal_impl(node: &StreamNode, after_commit: bool) -> Option<String> {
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
            Some(NodeBody::Sink(sink)) => sink_reorder_refusal(n, sink).or_else(|| {
                (!after_commit)
                    .then(|| sink_delivery_refusal(sink))
                    .flatten()
            }),
            Some(NodeBody::SyncLogStore(_)) if !after_commit => Some(
                "a synced log store (decoupled sink into table, or unaligned join) lets the \
                 changes of the switch epoch trail into later epochs: the diff would not be \
                 published atomically"
                    .to_owned(),
            ),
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

/// Why `sink` cannot receive the diff of a switch-over, if it keeps each epoch in memory to
/// reorder it.
fn sink_reorder_refusal(node: &StreamNode, sink: &SinkNode) -> Option<String> {
    let desc = sink.sink_desc.as_ref()?;
    #[expect(deprecated)]
    let append_only = desc.sink_type == PbSinkType::AppendOnly as i32
        || desc.sink_type == PbSinkType::ForceAppendOnly as i32;
    let force_compaction = desc
        .properties
        .get("force_compaction")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    if append_only {
        // An append-only sink that drops deletes buffers each epoch to emit only its net
        // inserts when `force_compaction` is set (`compact_before_ignore_delete` of the sink
        // executor), without spill.
        return (desc.ignore_delete() && force_compaction).then(|| {
            format!(
                "sink {} buffers each epoch in memory to drop its retracted inserts \
                 (force_append_only with force_compaction): the switch epoch would not be \
                 bounded",
                desc.name
            )
        });
    }
    let pk_matched = !desc.downstream_pk.is_empty()
        && node
            .stream_key
            .iter()
            .all(|i| desc.downstream_pk.contains(i));
    (force_compaction || !pk_matched).then(|| {
        format!(
            "sink {} reorders each epoch in memory (its primary key does not cover the stream \
             key, or force_compaction is set): the switch epoch would not be bounded",
            desc.name
        )
    })
}

/// How a sink downstream of a switch-over delivers the switch epoch to its target, which decides
/// whether the target can see changes of that epoch before it is committed (section 7.3 of the
/// design, decision of 2026-12-15: a sink without transaction delivers after the commit).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkDelivery {
    /// Nothing leaves the database: a sink into a table, absorbed by the graph within the epoch
    /// and committed with it, or a blackhole sink, which delivers nothing.
    Internal,
    /// Decoupled by the kv log store: the switch-over makes its reader hold the switch epoch
    /// until the epoch is committed (`sinks_held_until_committed` of the update mutation), so a
    /// rollback has delivered nothing.
    Decoupled,
    /// Not decoupled, and commits one transaction per checkpoint at its target: the whole diff
    /// becomes visible at once, with the commit of the checkpoint that ends the switch epoch.
    CheckpointTransactional,
    /// Not decoupled, and without a transaction per checkpoint: it would send the changes of the
    /// switch epoch as they come, before the epoch is committed, and keep them after a rollback.
    Unsafe,
}

/// Connectors whose sink, when not decoupled, makes the data of each checkpoint visible in one
/// commit at its target: the coordinated sinks whose coordinator commits a table snapshot per
/// checkpoint (`commit_checkpoint_interval` is forced to 1 without decoupling). Other
/// coordinated sinks (Snowflake, Redshift) are not listed: their atomicity per checkpoint is not
/// verified, so they must be decoupled.
const CHECKPOINT_TRANSACTIONAL_CONNECTORS: &[&str] = &["iceberg", "deltalake"];

/// Connectors whose sink delivers nothing outside the database.
const INTERNAL_SINK_CONNECTORS: &[&str] = &["blackhole", "table"];

/// Classifies how `sink` delivers the switch epoch (see [`SinkDelivery`]).
pub fn sink_delivery(sink: &SinkNode) -> SinkDelivery {
    let Some(desc) = sink.sink_desc.as_ref() else {
        return SinkDelivery::Unsafe;
    };
    let connector = sink_connector(sink);
    if desc.target_table.is_some() || INTERNAL_SINK_CONNECTORS.contains(&connector.as_str()) {
        SinkDelivery::Internal
    } else if sink.log_store_type() == SinkLogStoreType::KvLogStore {
        SinkDelivery::Decoupled
    } else if CHECKPOINT_TRANSACTIONAL_CONNECTORS.contains(&connector.as_str()) {
        SinkDelivery::CheckpointTransactional
    } else {
        SinkDelivery::Unsafe
    }
}

/// Why `sink` cannot receive the diff of a switch-over, if it delivers the switch epoch before
/// its commit.
fn sink_delivery_refusal(sink: &SinkNode) -> Option<String> {
    (sink_delivery(sink) == SinkDelivery::Unsafe).then(|| {
        let desc = sink.sink_desc.as_ref();
        format!(
            "sink {} (connector {}) is not decoupled and does not commit one transaction per \
             checkpoint: it would deliver changes of the switch epoch before the epoch is \
             committed, and keep them after a rollback. Recreate the sink after \
             `SET sink_decouple = true`, then retry",
            desc.map(|d| d.name.as_str()).unwrap_or_default(),
            desc.and_then(|d| d.properties.get("connector"))
                .map(String::as_str)
                .unwrap_or("unknown")
        )
    })
}

/// Ids of the decoupled sinks of a fragment downstream of a switch-over: their log store reader
/// must hold the switch epoch until it is committed.
pub fn sinks_held_until_committed(node: &StreamNode) -> Vec<SinkId> {
    let mut sinks = vec![];
    visit_stream_node(node, |n| {
        if let Some(NodeBody::Sink(sink)) = n.node_body.as_ref()
            && sink_delivery(sink) == SinkDelivery::Decoupled
            && let Some(desc) = sink.sink_desc.as_ref()
        {
            sinks.push(desc.id);
        }
    });
    sinks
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
