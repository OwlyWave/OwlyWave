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

//! Impact plan of altering a streaming job in place (`ALTER MATERIALIZED VIEW ... AS`).
//!
//! Given the fragments of a job that are running ("in place") and the fragment graph planned
//! for its new definition, [`AlterPlanDiff::compute`] decides which parts of the new plan can
//! keep running with their actors and state, which parts must be recomputed in a shadow, and
//! where the recomputed zone is cut:
//!
//! - **Fingerprints**: every operator gets a canonical encoding that ignores ids, names and
//!   other fields filled by the meta service, plus the format of its state tables. Two
//!   operators are *unchanged* when their whole input subtrees are identical.
//! - **Matching**: unchanged operators are matched bottom-up by fingerprint. The remaining
//!   operators are paired top-down by position, so that an operator whose own definition is the
//!   same but whose input changed is recognized.
//! - **Propagation**: from the changed operators, the recomputed zone grows upwards until it
//!   reaches an edge whose stream is stored in full and whose signature is unchanged (a *high
//!   cut*: the consumer keeps its state and absorbs a diff), and downwards until every input of
//!   the zone can be read in full (a *low cut*: an upstream table or a stored state).
//! - **Fragments**: a cut that falls between two chained operators of one fragment requires a
//!   `NoShuffle` exchange to be inserted there ([`AlterPlanDiff::apply_no_shuffle_insertions`]).
//!
//! The module works on protobuf types only, so that both the frontend (`EXPLAIN ALTER`) and the
//! meta service (shadow creation and switch-over) can use it. Matching is conservative: when in
//! doubt, an operator is recomputed, and a case that cannot be handled safely is refused with a
//! reason (see [`AlterPlanDiff::refusals`]).

mod canonical;
mod display;
mod fuse;
mod graph;
mod no_shuffle;
mod propagate;
mod recompute;
mod rewire;
mod shadow;
mod switch;
#[cfg(test)]
mod tests;
mod widening;

use std::collections::BTreeMap;

pub use fuse::{FragmentFusion, FusionEdge, FusionPlan};
pub use graph::{
    DeployedFragment, PlanGraph, PlanGraphError, merge_identity_of_exchange, simulate_deployment,
};
pub use rewire::{RewireCut, plan_rewire, rewire_refusal, rewire_widening};
pub use shadow::{
    LowCutRead, ShadowCut, ShadowFragment, ShadowFragmentRole, ShadowOptions, ShadowPlan,
    ShadowRefusal, job_vnode_count, relocate, staging_table_catalog,
};
pub use switch::{
    CutSwitch, RebuiltConsumer, SinkDelivery, SwitchPlan, cross_db_downstream_refusal,
    direct_sink_refusal, downstream_refusal, reachable_in_job, sink_delivery,
    sinks_held_until_committed, table_forgets_rows,
};
pub use widening::{
    ConversionCheck, check_conversion, conversion_install_node, converted_table_catalogs,
    plan_conversion, read_column_refusal,
};

/// Position of an operator in a fragment graph: the fragment, then the path of input indices
/// from the root node of the fragment (`StreamNode::input` indices).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct OperatorPos {
    pub fragment_id: u32,
    pub path: Vec<u32>,
}

/// Reference to an operator of the new plan, for reporting.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct OperatorRef {
    /// Position in the new fragment graph, before `NoShuffle` insertions.
    pub pos: OperatorPos,
    /// Name of the operator (the variant of the node body), e.g. `HashJoin`.
    pub name: String,
}

/// What happens to a fragment of the new plan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FragmentStatus {
    /// The fragment in place keeps running as is, with its actors and state.
    Kept {
        /// The fragment in place that holds the root operator of the fragment.
        old_fragment_id: u32,
        /// Other fragments in place whose operators are all kept in this fragment. The plan
        /// chains them with `old_fragment_id` where an earlier switch-over put an exchange in
        /// place of the chain (see [`RebuiltConsumer`]). They keep running as well.
        chained_old_fragments: Vec<u32>,
        /// The fragment receives a diff on one of its inputs (or from an operator below it that
        /// receives one) and absorbs it incrementally.
        absorbs_diff: bool,
    },
    /// All operators of the fragment are built in the shadow.
    Recomputed {
        /// The fragment in place whose position it takes, if any.
        replaces: Option<u32>,
    },
    /// Some operators are recomputed and the others are kept: `NoShuffle` exchanges are
    /// inserted between them (see [`AlterPlanDiff::no_shuffle_insertions`]).
    Split {
        /// The fragment in place that held the kept operators together with operators that are
        /// recomputed or belong to other fragments of the new plan, if any.
        old_fragment_id: Option<u32>,
        /// Fragments in place whose operators are all kept in this fragment, laid out apart by
        /// an earlier switch-over (see [`FragmentStatus::Kept`]). They keep running.
        chained_old_fragments: Vec<u32>,
        absorbs_diff: bool,
    },
}

/// The diff of one fragment of the new plan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FragmentDiff {
    /// Fragment id in the new fragment graph (frontend local id).
    pub new_fragment_id: u32,
    pub status: FragmentStatus,
}

/// Where the shadow reads a full input stream of the recomputed zone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LowCutSource {
    /// A scan of an upstream table or materialized view: the shadow backfills from it.
    UpstreamTable { table_id: u32 },
    /// The result table of an unchanged producer (e.g. the intermediate state of an aggregation
    /// with value states only).
    ProducerState { old_table_id: u32, role: String },
    /// The state table where the old consumer stored this input (e.g. one side of a join).
    ConsumerOldState { old_table_id: u32, role: String },
}

/// A low cut: a stored stream that feeds the recomputed zone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LowCut {
    /// The operator of the zone that reads the stream.
    pub consumer: OperatorRef,
    /// The input of the consumer, or `None` when the consumer itself is a scan of a table.
    pub input: Option<u32>,
    pub source: LowCutSource,
}

/// Where the old version of the stream of a high cut is stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoredCopy {
    /// The state table where the consumer stores this input (join side, materialized view...).
    ConsumerState { old_table_id: u32, role: String },
    /// The result table of the recomputed producer, whose format is unchanged.
    ProducerState { old_table_id: u32, role: String },
    /// Stored nowhere: the consumer is a sink fed by projections and filters over an upstream
    /// table. Both versions are computed from that table during the switch epoch
    /// ([`HighCut::recompute`]), and nothing is written to the staging table.
    Recomputed { upstream_table_id: u32 },
}

impl StoredCopy {
    pub fn old_table_id(&self) -> u32 {
        match self {
            StoredCopy::ConsumerState { old_table_id, .. }
            | StoredCopy::ProducerState { old_table_id, .. } => *old_table_id,
            StoredCopy::Recomputed { upstream_table_id } => *upstream_table_id,
        }
    }
}

/// A high cut: the recomputed zone stops on this edge. The shadow writes the new version of the
/// stream into a staging table with the format of the stored copy, and the reconciliation
/// injects the difference into the consumer.
#[derive(Clone, Debug, PartialEq)]
pub struct HighCut {
    /// The kept operator that consumes the edge and absorbs the diff.
    pub consumer: OperatorRef,
    /// Position of the consumer in place: its fragment and path may differ from those of the
    /// new plan when an earlier switch-over laid the operators out in more fragments.
    pub consumer_in_place: OperatorPos,
    pub input: u32,
    /// The recomputed operator that produces the edge.
    pub producer: OperatorRef,
    pub stored_copy: StoredCopy,
    /// Format of the staging table: the stored copy, as planned in the new graph (ids are
    /// frontend local ones).
    pub staging_format: risingwave_pb::catalog::PbTable,
    /// With [`StoredCopy::Recomputed`]: how both versions are computed.
    pub recompute: Option<risingwave_pb::stream_plan::ReconcileRecompute>,
}

/// A `NoShuffle` exchange to insert between two chained operators of one fragment, because a
/// cut falls there.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct NoShuffleInsertion {
    /// Fragment id in the new fragment graph.
    pub fragment_id: u32,
    /// Path of the consumer operator from the root of the fragment.
    pub consumer_path: Vec<u32>,
    /// The input of the consumer below which the exchange is inserted.
    pub input: u32,
}

/// How a state table of the new plan reuses a state table in place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableReuse {
    /// The operator keeps running: the table keeps its id and content.
    InPlace,
    /// The operator is recomputed, but this table is fed by an unchanged subplan with the same
    /// format: it is copied into the shadow instead of being rebuilt.
    CopyIntoShadow,
}

/// A state table of the new plan that reuses a state table in place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReusedTable {
    pub operator: OperatorRef,
    pub role: String,
    /// Table id in the new fragment graph (frontend local id).
    pub new_table_id: u32,
    pub old_table_id: u32,
    pub reuse: TableReuse,
}

/// An operator of the recomputed zone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecomputedOperator {
    pub operator: OperatorRef,
    /// Why the operator is in the zone.
    pub reason: String,
}

/// Why the alteration cannot be done in place (section 9.2 of the design).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub operator: Option<OperatorRef>,
    pub reason: String,
}

/// The impact plan of altering a job in place.
///
/// Lots 1 and 3 consume it: the shadow is built from [`Self::recomputed_operators`] (after
/// [`Self::apply_no_shuffle_insertions`]), it reads the [`Self::low_cuts`] and writes one staging
/// table per [`Self::high_cuts`] entry, and the switch-over keeps the fragments listed as
/// [`FragmentStatus::Kept`] and the tables of [`Self::reused_tables`].
#[derive(Clone, Debug, Default)]
pub struct AlterPlanDiff {
    pub(crate) fragments: Vec<FragmentDiff>,
    pub(crate) replaced_fragments: Vec<u32>,
    pub(crate) recomputed: Vec<RecomputedOperator>,
    pub(crate) low_cuts: Vec<LowCut>,
    pub(crate) high_cuts: Vec<HighCut>,
    pub(crate) no_shuffle_insertions: Vec<NoShuffleInsertion>,
    pub(crate) reused_tables: Vec<ReusedTable>,
    /// The unchanged operators below the zone inside the job. The shadow rebuilds them from
    /// their scans ([`LowCutRead::RebuiltBelow`]): their state in place is not reused. `true`
    /// when a kept operator still reads the one in place, which then keeps running next to its
    /// copy.
    pub(crate) rebuilt_below: BTreeMap<OperatorPos, bool>,
    pub(crate) refusals: Vec<Refusal>,
    pub(crate) warnings: Vec<String>,
    /// Temporal filters of the recomputed zone (decision of 2026-12-16): their bound is
    /// `now()`, the barrier time, which the shadow shares with the job in place.
    pub(crate) temporal_filters: Vec<OperatorRef>,
    /// The output of the job is recomputed: its signature changes, and the job cannot keep its
    /// identifier (section 8 of the design document).
    pub(crate) output_changes: bool,
}

impl AlterPlanDiff {
    /// Computes the impact plan of replacing the job whose fragments in place are `old` by the
    /// newly planned graph `new`.
    pub fn compute(old: &PlanGraph, new: &PlanGraph) -> Self {
        propagate::compute(old, new)
    }

    /// [`Self::compute`] when fragments are known to be in the same place on both sides,
    /// given as `(new fragment, old fragment)`.
    pub(crate) fn compute_with_fragment_pairs(
        old: &PlanGraph,
        new: &PlanGraph,
        fragment_pairs: &[(u32, u32)],
    ) -> Self {
        propagate::compute_with_fragment_pairs(old, new, fragment_pairs)
    }

    /// A diff that refuses the alteration for a reason found before the graphs could be
    /// compared (e.g. the fragments in place are not available).
    pub fn refused(reason: impl Into<String>) -> Self {
        Self {
            refusals: vec![Refusal {
                operator: None,
                reason: reason.into(),
            }],
            ..Default::default()
        }
    }

    /// The status of each fragment of the new plan, ordered by new fragment id.
    pub fn fragments(&self) -> &[FragmentDiff] {
        &self.fragments
    }

    /// Fragments in place that do not survive: replaced by recomputed or split fragments, or
    /// dropped.
    pub fn replaced_fragments(&self) -> &[u32] {
        &self.replaced_fragments
    }

    /// The operators of the recomputed zone.
    pub fn recomputed_operators(&self) -> &[RecomputedOperator] {
        &self.recomputed
    }

    pub fn low_cuts(&self) -> &[LowCut] {
        &self.low_cuts
    }

    pub fn high_cuts(&self) -> &[HighCut] {
        &self.high_cuts
    }

    pub fn no_shuffle_insertions(&self) -> &[NoShuffleInsertion] {
        &self.no_shuffle_insertions
    }

    pub fn reused_tables(&self) -> &[ReusedTable] {
        &self.reused_tables
    }

    /// Reasons why the alteration cannot be done in place. Empty when it is supported.
    pub fn refusals(&self) -> &[Refusal] {
        &self.refusals
    }

    /// Accepted caveats, e.g. non-deterministic functions in the recomputed zone.
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// Temporal filters of the recomputed zone, recomputed with the barrier time.
    pub fn temporal_filters(&self) -> &[OperatorRef] {
        &self.temporal_filters
    }

    /// Whether the alteration can be done in place.
    pub fn is_supported(&self) -> bool {
        self.refusals.is_empty()
    }

    /// Whether the output of the job is recomputed. The in-place switch-over is then refused:
    /// `ALTER MATERIALIZED VIEW` replaces the view by a new materialized view instead.
    pub fn changes_output(&self) -> bool {
        self.output_changes
    }

    /// Whether the new plan is identical to the plan in place: nothing to recompute.
    pub fn is_unchanged(&self) -> bool {
        self.is_supported() && self.recomputed.is_empty()
    }
}
