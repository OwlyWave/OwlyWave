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

//! Fork: catalog commit of the switch-over of an in-place `ALTER MATERIALIZED VIEW` (lot 3 of
//! `docs/fork/alter-view-in-place.md`), and its crash safety.
//!
//! Before the first barrier of a switch-over, its catalog commit is persisted as an *intent* on
//! the staging fragment of the shadow job ([`CatalogController::begin_alter_in_place_switches`]).
//! The intent is removed either by the catalog commit itself, which drops the staging fragment,
//! or by a rollback. A recovery that finds an intent decides from the committed epochs in
//! Hummock ([`decide_alter_in_place_switch`]): once the epoch opened by the first barrier is
//! committed, the tables of the old shape lag behind and only the new shape is consistent, so the
//! switch-over is rolled forward; before, every table of the old shape is committed up to the
//! recovered epoch, so it is rolled back, and the shadow job is dropped by the same recovery.

use std::collections::{HashMap, HashSet};

use risingwave_common::catalog::{FragmentTypeFlag, FragmentTypeMask};
use risingwave_common::id::JobId;
use risingwave_common::util::stream_graph_visitor::{visit_stream_node, visit_stream_node_mut};
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::{
    DatabaseId, FragmentId, JobStatus, ObjectId, StreamNode, TableId, UserId, fragment,
    fragment_relation, object, object_dependency, streaming_job, table, user_privilege,
};
use risingwave_pb::meta::object::PbObjectInfo;
use risingwave_pb::meta::subscribe_response::{
    Info as NotificationInfo, Operation as NotificationOperation,
};
use risingwave_pb::meta::{PbObject, PbObjectGroup};
use risingwave_pb::stream_plan::alter_in_place_switch_intent::{
    Cut as PbIntentCut, PbRebuiltConsumer,
};
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_pb::stream_plan::{
    PbAlterInPlaceSwitchIntent, PbAlterInPlaceViewUpdate, PbDispatchStrategy, PbStreamNode,
    PbStreamScanType,
};
use sea_orm::ActiveValue::Set;
use sea_orm::sea_query::SimpleExpr;
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, PaginatorTrait, QueryFilter, QuerySelect,
    TransactionTrait,
};
use thiserror_ext::AsReport;

use crate::controller::ObjectModel;
use crate::controller::alter_in_place_settings::{
    job_backfill_rate_limit_in_txn, keep_connector_settings, set_job_backfill_rate_limit_in_txn,
};
use crate::controller::alter_view_in_place::{
    ViewUpdateNotification, apply_view_update_in_txn, load_altered_job,
};
use crate::controller::catalog::CatalogController;
use crate::controller::fragment::FragmentTypeMaskExt;
use crate::controller::utils::{
    PartialObject, build_object_group_for_delete, insert_fragment_relations,
    list_object_dependencies_by_object_id, list_user_info_by_ids,
};
use crate::hummock::HummockManager;
use crate::manager::NotificationVersion;
use crate::model::{DownstreamFragmentRelation, FragmentDownstreamRelation};
use crate::{MetaError, MetaResult};

/// Suffix of the name of the shadow job (`SHADOW_NAME_SUFFIX` in the frontend).
pub const SHADOW_NAME_SUFFIX: &str = "__alter_in_place_shadow";

/// The catalog changes of one high cut of a switch-over.
#[derive(Debug, Clone)]
pub struct AlterInPlaceCatalogCut {
    /// The staging fragment of the high cut, dropped with the shadow job.
    pub staging_fragment: FragmentId,
    pub producer_fragment: FragmentId,
    pub consumer_fragment: FragmentId,
    /// The replaced fragment that fed a kept consumer, whose `Merge` is rewritten.
    pub old_producer_fragment: Option<FragmentId>,
    /// A rebuilt consumer: its new node, state tables, fragment type mask, and the fragments
    /// whose edges to it are removed (they only fed the subtree below the cut).
    pub rebuilt_consumer: Option<(PbStreamNode, Vec<TableId>, i32, Vec<FragmentId>)>,
    /// Edge from the producer to the consumer.
    pub high_cut_strategy: PbDispatchStrategy,
}

impl AlterInPlaceCatalogCut {
    fn rebuilt_to_intent(&self) -> Option<PbRebuiltConsumer> {
        self.rebuilt_consumer.as_ref().map(
            |(node, state_table_ids, fragment_type_mask, removed_upstreams)| PbRebuiltConsumer {
                node: prost::Message::encode_to_vec(node),
                state_table_ids: state_table_ids.iter().map(|id| id.as_raw_id()).collect(),
                fragment_type_mask: *fragment_type_mask as u32,
                removed_upstream_fragments: removed_upstreams
                    .iter()
                    .map(|id| id.as_raw_id())
                    .collect(),
            },
        )
    }

    fn from_intent_parts(
        staging_fragment: u32,
        producer_fragment: u32,
        consumer_fragment: u32,
        old_producer_fragment: Option<u32>,
        rebuilt_consumer: Option<&PbRebuiltConsumer>,
        high_cut_strategy: Option<&PbDispatchStrategy>,
    ) -> MetaResult<Self> {
        let rebuilt_consumer = match rebuilt_consumer {
            None => None,
            Some(rebuilt) => Some((
                <PbStreamNode as prost::Message>::decode(rebuilt.node.as_slice()).map_err(|e| {
                    MetaError::from(anyhow::anyhow!(
                        "cannot decode the node of the rebuilt consumer of a switch-over: {e}"
                    ))
                })?,
                rebuilt
                    .state_table_ids
                    .iter()
                    .copied()
                    .map(TableId::from)
                    .collect(),
                rebuilt.fragment_type_mask as i32,
                rebuilt
                    .removed_upstream_fragments
                    .iter()
                    .copied()
                    .map(FragmentId::from)
                    .collect(),
            )),
        };
        Ok(Self {
            staging_fragment: FragmentId::from(staging_fragment),
            producer_fragment: FragmentId::from(producer_fragment),
            consumer_fragment: FragmentId::from(consumer_fragment),
            old_producer_fragment: old_producer_fragment.map(FragmentId::from),
            rebuilt_consumer,
            high_cut_strategy: high_cut_strategy.cloned().ok_or_else(|| {
                MetaError::from(anyhow::anyhow!(
                    "the intent of a switch-over has no high cut strategy"
                ))
            })?,
        })
    }
}

/// What the catalog commit of a switch-over changes.
#[derive(Debug, Clone)]
pub struct AlterInPlaceCatalogSwitch {
    pub view_job_id: JobId,
    pub shadow_job_id: JobId,
    /// The new `CREATE MATERIALIZED VIEW` statement of the view.
    pub definition: String,
    /// Objects the new definition depends on.
    pub dependencies: HashSet<ObjectId>,
    pub adopted_fragments: Vec<FragmentId>,
    pub adopted_table_ids: Vec<TableId>,
    pub replaced_fragments: Vec<FragmentId>,
    /// Internal tables of the replaced fragments, and the staging tables.
    pub dropped_table_ids: Vec<TableId>,
    /// The high cuts, never empty. The staging fragment of the first one holds the table of the
    /// shadow job, and the intent.
    pub cuts: Vec<AlterInPlaceCatalogCut>,
    /// The catalog changes of the simple views altered by the statement, committed with this
    /// switch-over (set on one switch-over of the statement).
    pub view_updates: Vec<PbAlterInPlaceViewUpdate>,
    /// The shadow jobs of all the switch-overs of the statement, this one included, when it has
    /// several: they are resolved together.
    pub statement_shadow_jobs: Vec<JobId>,
}

impl AlterInPlaceCatalogSwitch {
    /// The staging fragment of the first high cut, which holds the intent.
    pub fn staging_fragment(&self) -> FragmentId {
        self.cuts[0].staging_fragment
    }

    /// The producer of the first high cut, adopted by the view once rolled forward.
    pub fn producer_fragment(&self) -> FragmentId {
        self.cuts[0].producer_fragment
    }

    /// The intent persisted on the staging fragment before the first barrier.
    pub fn to_intent(&self) -> PbAlterInPlaceSwitchIntent {
        let raw_fragments =
            |ids: &[FragmentId]| ids.iter().map(|id| id.as_raw_id()).collect::<Vec<_>>();
        let raw_tables = |ids: &[TableId]| ids.iter().map(|id| id.as_raw_id()).collect::<Vec<_>>();
        let mut dependencies: Vec<u32> =
            self.dependencies.iter().map(|id| id.as_raw_id()).collect();
        dependencies.sort_unstable();
        let first = &self.cuts[0];
        PbAlterInPlaceSwitchIntent {
            view_job_id: self.view_job_id.as_raw_id(),
            definition: self.definition.clone(),
            dependencies,
            adopted_fragments: raw_fragments(&self.adopted_fragments),
            adopted_table_ids: raw_tables(&self.adopted_table_ids),
            replaced_fragments: raw_fragments(&self.replaced_fragments),
            staging_fragment: first.staging_fragment.as_raw_id(),
            dropped_table_ids: raw_tables(&self.dropped_table_ids),
            producer_fragment: first.producer_fragment.as_raw_id(),
            consumer_fragment: first.consumer_fragment.as_raw_id(),
            old_producer_fragment: first.old_producer_fragment.map(|id| id.as_raw_id()),
            rebuilt_consumer: first.rebuilt_to_intent(),
            high_cut_strategy: Some(first.high_cut_strategy.clone()),
            view_update: self.view_updates.first().cloned(),
            more_view_updates: self.view_updates.iter().skip(1).cloned().collect(),
            statement_shadow_job_ids: self
                .statement_shadow_jobs
                .iter()
                .map(|id| id.as_raw_id())
                .collect(),
            extra_cuts: self.cuts[1..]
                .iter()
                .map(|cut| PbIntentCut {
                    staging_fragment: cut.staging_fragment.as_raw_id(),
                    producer_fragment: cut.producer_fragment.as_raw_id(),
                    consumer_fragment: cut.consumer_fragment.as_raw_id(),
                    old_producer_fragment: cut.old_producer_fragment.map(|id| id.as_raw_id()),
                    rebuilt_consumer: cut.rebuilt_to_intent(),
                    high_cut_strategy: Some(cut.high_cut_strategy.clone()),
                })
                .collect(),
        }
    }

    /// The catalog commit described by an intent held by the staging fragment of `shadow_job_id`.
    pub fn from_intent(
        shadow_job_id: JobId,
        intent: &PbAlterInPlaceSwitchIntent,
    ) -> MetaResult<Self> {
        let fragments = |ids: &[u32]| ids.iter().copied().map(FragmentId::from).collect();
        let tables = |ids: &[u32]| ids.iter().copied().map(TableId::from).collect();
        let mut cuts = vec![AlterInPlaceCatalogCut::from_intent_parts(
            intent.staging_fragment,
            intent.producer_fragment,
            intent.consumer_fragment,
            intent.old_producer_fragment,
            intent.rebuilt_consumer.as_ref(),
            intent.high_cut_strategy.as_ref(),
        )?];
        for cut in &intent.extra_cuts {
            cuts.push(AlterInPlaceCatalogCut::from_intent_parts(
                cut.staging_fragment,
                cut.producer_fragment,
                cut.consumer_fragment,
                cut.old_producer_fragment,
                cut.rebuilt_consumer.as_ref(),
                cut.high_cut_strategy.as_ref(),
            )?);
        }
        Ok(Self {
            view_job_id: JobId::from(intent.view_job_id),
            shadow_job_id,
            definition: intent.definition.clone(),
            dependencies: intent
                .dependencies
                .iter()
                .copied()
                .map(ObjectId::from)
                .collect(),
            adopted_fragments: fragments(&intent.adopted_fragments),
            adopted_table_ids: tables(&intent.adopted_table_ids),
            replaced_fragments: fragments(&intent.replaced_fragments),
            dropped_table_ids: tables(&intent.dropped_table_ids),
            cuts,
            view_updates: intent
                .view_update
                .iter()
                .chain(&intent.more_view_updates)
                .cloned()
                .collect(),
            statement_shadow_jobs: intent
                .statement_shadow_job_ids
                .iter()
                .copied()
                .map(JobId::from)
                .collect(),
        })
    }
}

/// Environment variable of the meta node: when set to `true` (or `1`), a recovery rolls back a
/// switch-over in progress whose state is not the expected one, instead of failing, as long as
/// the old shape can be loaded (section 6.5 of the design). The escape hatch of an operator.
pub const FORCE_ROLLBACK_ENV: &str = "RW_ALTER_IN_PLACE_FORCE_ROLLBACK";

/// Whether [`FORCE_ROLLBACK_ENV`] is set on this meta node.
pub fn force_rollback_from_env() -> bool {
    std::env::var(FORCE_ROLLBACK_ENV).is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

/// The epochs committed in Hummock for the tables of a switch-over in progress, read during a
/// recovery, while no epoch of their database can be committed. `None`: the table is not in
/// Hummock.
#[derive(Debug, Clone, Default)]
pub struct AlterInPlaceSwitchEpochs {
    /// The table of the view. For a sink, which has none, one of the tables it adopts.
    pub view: Option<u64>,
    /// The staging table of the shadow (that of the first high cut: the table of the shadow
    /// job).
    pub staging: Option<u64>,
    /// The staging tables of the other high cuts, internal tables of the shadow job. Stopped by
    /// the same barrier, they are committed up to the epoch of the first one.
    pub other_stagings: Vec<(TableId, Option<u64>)>,
    /// Every state table of the view in the catalog, the table of the view included: the old
    /// shape, which the catalog still describes and a rollback restarts.
    pub old_shape: Vec<(TableId, Option<u64>)>,
    /// The tables the view adopts from the shadow: the new shape, besides the tables it keeps.
    pub adopted: Vec<(TableId, Option<u64>)>,
}

impl AlterInPlaceSwitchEpochs {
    /// Why the old shape cannot be restarted, if it cannot: a recovery restarts a job only if
    /// all its tables are committed up to the same epoch, and the old shape is consistent only
    /// if none of them lost an epoch.
    pub fn old_shape_issue(&self) -> Option<String> {
        let Some(view) = self.view else {
            return Some("the table of the view is not in Hummock".to_owned());
        };
        self.old_shape
            .iter()
            .find_map(|(table_id, epoch)| match epoch {
                None => Some(format!("table {table_id} of the view is not in Hummock")),
                Some(epoch) if *epoch != view => Some(format!(
                    "table {table_id} of the view is committed up to epoch {epoch}, the table of \
                 the view up to epoch {view}"
                )),
                Some(_) => None,
            })
    }

    /// Why the staging tables of the high cuts are not all committed up to the same epoch, if
    /// they are not.
    fn stagings_issue(&self) -> Option<String> {
        self.other_stagings
            .iter()
            .find_map(|(table_id, epoch)| match epoch {
                None => Some(format!("staging table {table_id} is not in Hummock")),
                Some(epoch) if Some(*epoch) != self.staging => Some(format!(
                    "staging table {table_id} is committed up to epoch {epoch}, the first \
                     staging table up to epoch {:?}",
                    self.staging
                )),
                Some(_) => None,
            })
    }

    /// Why the new shape cannot be started, if it cannot: the adopted tables must be committed
    /// up to the epoch of the table of the view.
    fn adopted_issue(&self, view: u64) -> Option<String> {
        self.adopted
            .iter()
            .find_map(|(table_id, epoch)| match epoch {
                None => Some(format!("adopted table {table_id} is not in Hummock")),
                Some(epoch) if *epoch != view => Some(format!(
                    "adopted table {table_id} is committed up to epoch {epoch}, the table of the \
                 view up to epoch {view}"
                )),
                Some(_) => None,
            })
    }
}

/// What to do with a switch-over found in progress by a recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlterInPlaceSwitchOutcome {
    /// The epoch opened by the first barrier is committed: commit the catalog.
    RollForward,
    /// It is not: keep the catalog of the old shape and remove the intent.
    RollBack,
}

/// The decision of a recovery on a switch-over in progress
/// ([`decide_alter_in_place_switch`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlterInPlaceSwitchDecision {
    /// The expected state: the epochs prove the outcome.
    Proven(AlterInPlaceSwitchOutcome),
    /// An unexpected state (`reason`), rolled back because the old shape is intact and nothing
    /// proves that the switch epoch was committed, or because the operator forced it
    /// (`forced`, [`FORCE_ROLLBACK_ENV`]). Logged as an error.
    RollBackAnyway { reason: String, forced: bool },
    /// An unexpected state where neither shape is known to be usable: the recovery fails, with
    /// `reason`.
    Unresolvable { reason: String },
}

/// Decides the fate of a switch-over in progress from the epochs committed in Hummock.
///
/// Every table of the database is committed by every checkpoint until the first barrier `B` of
/// the switch-over. `B` stops the staging fragment (and the replaced fragments), whose tables are
/// committed one last time with the epoch that `B` closes. The first commit of the epoch that `B`
/// opens, which holds the diff absorbed downstream, therefore advances the table of the view past
/// the staging table: from then on the old shape has lost epochs and only the new shape is
/// consistent. Before, both are committed up to the same epoch, and the old shape is entirely
/// consistent at it (the replaced fragments and the staging fragment wrote everything up to `B`).
///
/// Any other state is unexpected. It never makes the recovery loop when a shape is usable: it is
/// rolled back when every table of the old shape is still committed up to the epoch of the table
/// of the view (the shape a recovery can restart) and the staging table does not prove that the
/// switch epoch was committed; with `force_rollback`, it is rolled back whenever the old shape
/// can be restarted, even if the view may then hold rows of the new definition. Otherwise the
/// recovery fails, and says why.
pub fn decide_alter_in_place_switch(
    epochs: &AlterInPlaceSwitchEpochs,
    force_rollback: bool,
) -> AlterInPlaceSwitchDecision {
    use AlterInPlaceSwitchDecision::*;
    use AlterInPlaceSwitchOutcome::*;
    let old_issue = epochs.old_shape_issue();
    // Every staging table stops at the first barrier: one apart is unexpected.
    let stagings_issue = epochs.stagings_issue();
    let reason = match (epochs.view, epochs.staging) {
        (_, Some(_)) if stagings_issue.is_some() => stagings_issue.unwrap_or_default(),
        (Some(view), Some(staging)) if view > staging => match epochs.adopted_issue(view) {
            None => return Proven(RollForward),
            Some(issue) => format!(
                "the switch epoch is committed (table of the view at epoch {view}, staging table \
                 at {staging}), but {issue}"
            ),
        },
        (Some(view), Some(staging)) if view == staging => match &old_issue {
            None => return Proven(RollBack),
            Some(issue) => format!(
                "the switch epoch is not committed (table of the view and staging table at epoch \
                 {view}), but {issue}"
            ),
        },
        (Some(view), Some(staging)) => format!(
            "the table of the view (epoch {view}) is behind the staging table (epoch {staging})"
        ),
        (None, staging) => {
            format!("the table of the view is not in Hummock (staging table at epoch {staging:?})")
        }
        (Some(view), None) => {
            format!("the staging table is not in Hummock (table of the view at epoch {view})")
        }
    };
    let switch_epoch_committed = matches!(
        (epochs.view, epochs.staging),
        (Some(view), Some(staging)) if view > staging
    );
    match old_issue {
        None if !switch_epoch_committed => RollBackAnyway {
            reason,
            forced: false,
        },
        None if force_rollback => RollBackAnyway {
            reason,
            forced: true,
        },
        None => Unresolvable {
            reason: format!(
                "{reason}. The old shape could be restarted, but the view may hold rows of the \
                 new definition: set {FORCE_ROLLBACK_ENV}=true on the meta node and restart it \
                 to roll back anyway, then recreate the view"
            ),
        },
        Some(issue) => Unresolvable {
            reason: format!("{reason}. The old shape cannot be restarted either: {issue}"),
        },
    }
}

/// Shadow jobs whose staging table the next recovery treats as missing from Hummock: a
/// controlled unexpected state, set by the debug-only test failure
/// `missing_staging_before_install` (`alter_in_place_test_failure`).
static TEST_HIDDEN_STAGING: std::sync::Mutex<Vec<JobId>> = std::sync::Mutex::new(Vec::new());

/// Makes the next recovery treat the staging table of `shadow_job_id` as missing from Hummock.
/// Only called by debug builds (test failures are refused otherwise).
pub fn test_hide_staging_table(shadow_job_id: JobId) {
    TEST_HIDDEN_STAGING.lock().unwrap().push(shadow_job_id);
}

fn test_hidden_staging_take(shadow_job_id: JobId) -> bool {
    let mut hidden = TEST_HIDDEN_STAGING.lock().unwrap();
    let before = hidden.len();
    hidden.retain(|id| *id != shadow_job_id);
    hidden.len() != before
}

/// Test hook of the simulation tests that kill a node during a switch-over: pauses at the fail
/// point `name` for the number of milliseconds it returns (`fail::cfg(name, "return(60000)")`),
/// after evaluating the fail point `<name>_hit`, which tells the test (`fail::cfg_callback`)
/// that the pause has begun. A no-op unless the `failpoints` feature of `fail` is enabled.
#[allow(unused_variables)]
pub async fn test_pause_at(name: &str) {
    fn pause_ms(name: &str) -> Option<u64> {
        fail::fail_point!(name, |ms: Option<String>| ms
            .and_then(|ms| ms.parse::<u64>().ok()));
        None
    }
    if let Some(ms) = pause_ms(name) {
        tracing::warn!(
            fail_point = name,
            ms,
            "paused at a test fail point of a switch-over"
        );
        let hit = format!("{name}_hit");
        fail::fail_point!(hit.as_str());
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
    }
}

/// The intent held by the root `Materialize` of a node, if any.
fn intent_of(node: &PbStreamNode) -> Option<&PbAlterInPlaceSwitchIntent> {
    match &node.node_body {
        Some(PbNodeBody::Materialize(m)) => m.alter_in_place_switch_intent.as_ref(),
        _ => None,
    }
}

/// The node of the staging fragment `staging_fragment` of the shadow job `shadow_job_id`, if the
/// fragment exists and belongs to that job.
async fn load_staging_node<C: ConnectionTrait>(
    db: &C,
    shadow_job_id: JobId,
    staging_fragment: FragmentId,
) -> MetaResult<Option<PbStreamNode>> {
    let row: Option<(JobId, StreamNode)> = Fragment::find_by_id(staging_fragment)
        .select_only()
        .columns([fragment::Column::JobId, fragment::Column::StreamNode])
        .into_tuple()
        .one(db)
        .await?;
    Ok(row
        .filter(|(job_id, _)| *job_id == shadow_job_id)
        .map(|(_, node)| node.to_protobuf()))
}

async fn store_staging_node<C: ConnectionTrait>(
    db: &C,
    staging_fragment: FragmentId,
    node: &PbStreamNode,
) -> MetaResult<()> {
    Fragment::update(fragment::ActiveModel {
        fragment_id: Set(staging_fragment),
        stream_node: Set(StreamNode::from(node)),
        ..Default::default()
    })
    .exec(db)
    .await?;
    Ok(())
}

/// Whether other objects depend on the object `oid`.
async fn has_dependents<C: ConnectionTrait>(db: &C, oid: ObjectId) -> MetaResult<bool> {
    Ok(ObjectDependency::find()
        .filter(object_dependency::Column::Oid.eq(oid))
        .count(db)
        .await?
        > 0)
}

/// Removes the intent of a switch-over from its staging fragment. Returns false, with nothing
/// changed, when there is none.
async fn remove_intent_in_txn(
    txn: &sea_orm::DatabaseTransaction,
    shadow_job_id: JobId,
    staging_fragment: FragmentId,
) -> MetaResult<bool> {
    let Some(mut node) = load_staging_node(txn, shadow_job_id, staging_fragment).await? else {
        return Ok(false);
    };
    match node.node_body.as_mut() {
        Some(PbNodeBody::Materialize(m)) if m.alter_in_place_switch_intent.is_some() => {
            m.alter_in_place_switch_intent = None;
        }
        _ => return Ok(false),
    }
    store_staging_node(txn, staging_fragment, &node).await?;
    Ok(true)
}

/// What the catalog commit of one switch-over changed, to notify once the transaction of the
/// statement is committed.
struct AppliedSwitch {
    view_job_id: JobId,
    adopted_table_ids: Vec<TableId>,
    /// The replaced fragments and the staging fragments.
    stopped_fragments: Vec<FragmentId>,
    /// The adopted fragments and the consumers of the high cuts.
    updated_fragments: Vec<FragmentId>,
    dropped_table_ids: Vec<TableId>,
    dropped_objects: Vec<PartialObject>,
    dropped_catalogs: Vec<risingwave_pb::catalog::PbTable>,
    updated_user_ids: Vec<UserId>,
    view_updates: Vec<ViewUpdateNotification>,
}

/// The catalog commit of one switch-over, described by the intent on the staging fragment of its
/// shadow job: the view adopts the recomputed fragments and their tables, the replaced
/// fragments, their tables and the shadow job are dropped, the consumers read the producers, and
/// the view gets its new definition and dependencies.
///
/// The switch-overs of a chain commute: each changes the fragments, the relations and the tables
/// of its own view and shadow only. The edge from the table fragment of the upstream view to an
/// adopted fragment of the downstream one is already that of its shadow job, and the edge to a
/// replaced one goes with that fragment.
///
/// Returns `None`, with nothing changed, when there is no intent.
async fn apply_switch_in_txn(
    txn: &sea_orm::DatabaseTransaction,
    shadow_job_id: JobId,
    staging_fragment: FragmentId,
) -> MetaResult<Option<AppliedSwitch>> {
    let Some(intent) = load_staging_node(txn, shadow_job_id, staging_fragment)
        .await?
        .as_ref()
        .and_then(intent_of)
        .cloned()
    else {
        return Ok(None);
    };
    let switch = AlterInPlaceCatalogSwitch::from_intent(shadow_job_id, &intent)?;
    let AlterInPlaceCatalogSwitch {
        view_job_id,
        shadow_job_id,
        definition,
        dependencies,
        adopted_fragments,
        adopted_table_ids,
        replaced_fragments,
        dropped_table_ids,
        cuts,
        view_updates,
        statement_shadow_jobs: _,
    } = switch;
    let staging_fragments: Vec<FragmentId> = cuts.iter().map(|c| c.staging_fragment).collect();
    let view_oid = view_job_id.as_object_id();
    let shadow_oid = shadow_job_id.as_object_id();

    // Objects dropped: the internal tables of the replaced fragments, the internal staging
    // tables, and the shadow job, whose table is the staging table of the first high cut.
    let dropped_objects: Vec<PartialObject> = Object::find()
        .filter(
            object::Column::Oid.is_in(
                dropped_table_ids
                    .iter()
                    .map(|id| id.as_object_id())
                    .chain([shadow_oid]),
            ),
        )
        .into_partial_model()
        .all(txn)
        .await?;
    let dropped_catalogs: Vec<_> = Table::find()
        .find_also_related(Object)
        .filter(table::Column::TableId.is_in(dropped_table_ids.iter().copied()))
        .all(txn)
        .await?
        .into_iter()
        .map(|(table, obj)| {
            risingwave_pb::catalog::PbTable::from(ObjectModel(table, obj.unwrap(), None))
        })
        .collect();
    let updated_user_ids: Vec<UserId> = UserPrivilege::find()
        .select_only()
        .distinct()
        .column(user_privilege::Column::UserId)
        .filter(user_privilege::Column::Oid.is_in(dropped_objects.iter().map(|o| o.oid)))
        .into_tuple()
        .all(txn)
        .await?;

    // Fork: the evaluation error record of the view before the switch-over, merged into
    // that of its table fragment afterwards.
    let eval_error_record_before =
        crate::controller::eval_error_record::read_eval_error_record(txn, view_job_id).await?;

    // The backfill rate limit of the view, read before it adopts the recomputed fragments,
    // which were built with the one of the session (see `alter_in_place_settings`).
    let backfill_rate_limit = job_backfill_rate_limit_in_txn(txn, view_job_id).await?;

    // 1. The view adopts the recomputed fragments and their state tables.
    Fragment::update_many()
        .col_expr(fragment::Column::JobId, SimpleExpr::from(view_job_id))
        .filter(fragment::Column::FragmentId.is_in(adopted_fragments.iter().copied()))
        .filter(fragment::Column::JobId.eq(shadow_job_id))
        .exec(txn)
        .await?;
    if !adopted_table_ids.is_empty() {
        Table::update_many()
            .col_expr(table::Column::BelongsToJobId, SimpleExpr::from(view_job_id))
            .filter(table::Column::TableId.is_in(adopted_table_ids.iter().copied()))
            .exec(txn)
            .await?;
        Object::update_many()
            .col_expr(object::Column::BelongToOid, SimpleExpr::from(view_oid))
            .filter(object::Column::Oid.is_in(adopted_table_ids.iter().map(|id| id.as_object_id())))
            .exec(txn)
            .await?;
    }

    // 2. Drop the tables before their fragments (the table references its fragment), then
    //    the fragments, then the shadow job (its streaming job and dependencies cascade).
    Table::delete_many()
        .filter(table::Column::TableId.is_in(dropped_table_ids.iter().copied()))
        .exec(txn)
        .await?;
    Object::delete_many()
        .filter(
            object::Column::Oid
                .is_in(dropped_table_ids.iter().map(|id| id.as_object_id()))
                .and(object::Column::Oid.ne(shadow_oid)),
        )
        .exec(txn)
        .await?;
    Fragment::delete_many()
        .filter(
            fragment::Column::FragmentId.is_in(
                replaced_fragments
                    .iter()
                    .copied()
                    .chain(staging_fragments.iter().copied()),
            ),
        )
        .exec(txn)
        .await?;
    let res = Object::delete_by_id(shadow_oid).exec(txn).await?;
    if res.rows_affected == 0 {
        return Err(MetaError::catalog_id_not_found("shadow job", shadow_job_id));
    }
    let remaining_shadow_fragments = Fragment::find()
        .filter(fragment::Column::JobId.eq(shadow_job_id))
        .count(txn)
        .await?;
    if remaining_shadow_fragments != 0 {
        return Err(MetaError::from(anyhow::anyhow!(
            "the shadow job {shadow_job_id} still has {remaining_shadow_fragments} fragments"
        )));
    }

    // 3. Each consumer reads its producer: a kept consumer gets its `Merge` rewritten (once
    //    per high cut it consumes), a rebuilt consumer gets its new node, without the subtree
    //    below the cut.
    let mut relations = FragmentDownstreamRelation::new();
    for cut in &cuts {
        let consumer_fragment = cut.consumer_fragment;
        match &cut.rebuilt_consumer {
            Some((node, state_table_ids, fragment_type_mask, removed_upstreams)) => {
                FragmentRelation::delete_many()
                    .filter(
                        fragment_relation::Column::TargetFragmentId
                            .eq(consumer_fragment)
                            .and(
                                fragment_relation::Column::SourceFragmentId
                                    .is_in(removed_upstreams.iter().copied()),
                            ),
                    )
                    .exec(txn)
                    .await?;
                let stored_node: StreamNode = Fragment::find_by_id(consumer_fragment)
                    .select_only()
                    .column(fragment::Column::StreamNode)
                    .into_tuple()
                    .one(txn)
                    .await?
                    .ok_or_else(|| {
                        MetaError::catalog_id_not_found("fragment", consumer_fragment)
                    })?;
                let mut node = node.clone();
                keep_connector_settings(&stored_node.to_protobuf(), &mut node);
                Fragment::update(fragment::ActiveModel {
                    fragment_id: Set(consumer_fragment),
                    stream_node: Set(StreamNode::from(&node)),
                    state_table_ids: Set(state_table_ids.clone().into()),
                    fragment_type_mask: Set(*fragment_type_mask),
                    ..Default::default()
                })
                .exec(txn)
                .await?;
            }
            None => {
                let old_producer_fragment = cut.old_producer_fragment.ok_or_else(|| {
                    MetaError::from(anyhow::anyhow!(
                        "the kept consumer {consumer_fragment} has no old producer"
                    ))
                })?;
                let consumer_node: StreamNode = Fragment::find_by_id(consumer_fragment)
                    .select_only()
                    .column(fragment::Column::StreamNode)
                    .into_tuple()
                    .one(txn)
                    .await?
                    .ok_or_else(|| {
                        MetaError::catalog_id_not_found("fragment", consumer_fragment)
                    })?;
                let mut consumer_node = consumer_node.to_protobuf();
                let mut replaced_merges = 0;
                visit_stream_node_mut(&mut consumer_node, |body| {
                    if let PbNodeBody::Merge(m) = body
                        && m.upstream_fragment_id == old_producer_fragment
                    {
                        m.upstream_fragment_id = cut.producer_fragment;
                        replaced_merges += 1;
                    }
                });
                if replaced_merges != 1 {
                    return Err(MetaError::from(anyhow::anyhow!(
                        "fragment {consumer_fragment} has {replaced_merges} inputs from \
                         fragment {old_producer_fragment}, expected 1"
                    )));
                }
                Fragment::update(fragment::ActiveModel {
                    fragment_id: Set(consumer_fragment),
                    stream_node: Set(StreamNode::from(&consumer_node)),
                    ..Default::default()
                })
                .exec(txn)
                .await?;
            }
        }
        relations
            .entry(cut.producer_fragment)
            .or_default()
            .push(DownstreamFragmentRelation::from((
                consumer_fragment,
                cut.high_cut_strategy.clone(),
            )));
    }
    insert_fragment_relations(txn, &relations).await?;

    // The fragments adopted by the view, and a rebuilt consumer, take its backfill rate
    // limit.
    if let Some(rate_limit) = backfill_rate_limit {
        set_job_backfill_rate_limit_in_txn(txn, view_job_id, rate_limit).await?;
    }

    // 4. The new definition and dependencies of the view.
    update_definition_in_txn(txn, view_job_id, definition, dependencies, shadow_oid).await?;
    crate::controller::eval_error_record::merge_eval_error_record(
        txn,
        view_job_id,
        eval_error_record_before,
    )
    .await?;

    // 5. The simple views altered by the statement, if this switch-over carries them.
    let mut view_notifications = vec![];
    for update in &view_updates {
        view_notifications
            .push(apply_view_update_in_txn(txn, update, &HashSet::from([shadow_oid])).await?);
    }

    let stopped_fragments = replaced_fragments
        .into_iter()
        .chain(staging_fragments)
        .collect();
    let updated_fragments = adopted_fragments
        .into_iter()
        .chain(cuts.iter().map(|c| c.consumer_fragment))
        .collect();
    Ok(Some(AppliedSwitch {
        view_job_id,
        adopted_table_ids,
        stopped_fragments,
        updated_fragments,
        dropped_table_ids,
        dropped_objects,
        dropped_catalogs,
        updated_user_ids,
        view_updates: view_notifications,
    }))
}

/// A switch-over in progress: the shadow job and its staging fragment, which holds the intent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterInPlaceSwitchInProgress {
    pub view_job_id: JobId,
    pub shadow_job_id: JobId,
    pub staging_fragment: FragmentId,
    /// See [`AlterInPlaceCatalogSwitch::statement_shadow_jobs`].
    pub statement_shadow_jobs: Vec<JobId>,
}

/// Groups the switch-overs in progress by statement.
fn group_by_statement(
    switches: Vec<AlterInPlaceSwitchInProgress>,
) -> Vec<Vec<AlterInPlaceSwitchInProgress>> {
    let mut groups: Vec<Vec<AlterInPlaceSwitchInProgress>> = vec![];
    for switch in switches {
        match groups.iter_mut().find(|group| {
            group[0]
                .statement_shadow_jobs
                .contains(&switch.shadow_job_id)
        }) {
            Some(group) => group.push(switch),
            None => groups.push(vec![switch]),
        }
    }
    groups
}

/// The decision on the switch-overs of one statement, from the decision on each of them: they
/// were switched by the same barriers of one database, whose epochs are committed together, so
/// all the expected decisions are the same. A chain with one view of the new shape and another of
/// the old one would be inconsistent: anything else is a rollback of all of them if the state of
/// none proves that the switch epoch was committed, and unresolvable otherwise.
fn combine_decisions(decisions: Vec<AlterInPlaceSwitchDecision>) -> AlterInPlaceSwitchDecision {
    use AlterInPlaceSwitchDecision::*;
    use AlterInPlaceSwitchOutcome::*;
    let forward = decisions
        .iter()
        .filter(|d| matches!(d, Proven(RollForward)))
        .count();
    let total = decisions.len();
    let mut result = Proven(if forward > 0 { RollForward } else { RollBack });
    for decision in decisions {
        match decision {
            Proven(RollForward) => {}
            Proven(RollBack) if forward == 0 => {}
            Unresolvable { reason } => return Unresolvable { reason },
            Proven(RollBack) => {
                return Unresolvable {
                    reason: format!(
                        "the switch epoch is committed for {forward} of the {total} switch-overs \
                         of the statement only"
                    ),
                };
            }
            RollBackAnyway { reason, .. } if forward > 0 => {
                return Unresolvable {
                    reason: format!(
                        "the switch epoch is committed for {forward} of the {total} switch-overs \
                         of the statement, but for another one: {reason}"
                    ),
                };
            }
            RollBackAnyway { reason, forced } => match &mut result {
                RollBackAnyway { forced: f, .. } => *f |= forced,
                result => *result = RollBackAnyway { reason, forced },
            },
        }
    }
    result
}

impl CatalogController {
    /// Commits the switch-overs of one statement in one transaction, once both barriers are
    /// collected (see [`apply_switch_in_txn`]). `switches` are their shadow jobs with the staging
    /// fragment that holds their intent.
    ///
    /// The commit applies the persisted intents, and removes them with the staging fragments.
    /// Returns `None`, with nothing changed, when there is no intent: the switch-overs were
    /// already resolved, by a recovery. Otherwise returns the notification version and the
    /// dropped tables, to unregister from Hummock.
    pub async fn finish_alter_in_place_switches(
        &self,
        switches: &[(JobId, FragmentId)],
    ) -> MetaResult<Option<(NotificationVersion, Vec<TableId>)>> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let mut applied = vec![];
        for &(shadow_job_id, staging_fragment) in switches {
            applied.extend(apply_switch_in_txn(&txn, shadow_job_id, staging_fragment).await?);
        }
        if applied.is_empty() {
            return Ok(None);
        }
        if applied.len() != switches.len() {
            // They are committed and rolled back together: never expected.
            return Err(MetaError::from(anyhow::anyhow!(
                "only {} of the {} switch-overs of the statement are still in progress",
                applied.len(),
                switches.len()
            )));
        }

        // Catalogs to notify: the simple views, the switched views and the adopted tables, in one
        // group, so that a frontend never sees some of them only.
        let mut updated_objects: Vec<PbObject> = vec![];
        let mut dependencies = vec![];
        let mut updated_user_ids: HashSet<UserId> = HashSet::new();
        let mut updated_tables: Vec<TableId> = vec![];
        for a in &mut applied {
            for view_update in a.view_updates.drain(..) {
                updated_objects.extend(view_update.objects);
                dependencies.extend(view_update.dependencies);
            }
            updated_user_ids.extend(a.updated_user_ids.iter().copied());
            updated_tables.extend(a.adopted_table_ids.iter().copied());
            updated_objects.push(load_altered_job(&txn, a.view_job_id).await?);
            dependencies.extend(
                list_object_dependencies_by_object_id(&txn, a.view_job_id.as_object_id()).await?,
            );
        }
        for (table, obj) in Table::find()
            .find_also_related(Object)
            .filter(table::Column::TableId.is_in(updated_tables))
            .all(&txn)
            .await?
        {
            let job = streaming_job::Entity::find_by_id(table.job_id())
                .one(&txn)
                .await?;
            updated_objects.push(PbObject {
                object_info: Some(PbObjectInfo::Table(
                    ObjectModel(table, obj.unwrap(), job).into(),
                )),
            });
        }
        let user_infos =
            list_user_info_by_ids(updated_user_ids.into_iter().collect::<Vec<_>>(), &txn).await?;

        txn.commit().await?;
        drop(inner);

        let notification_manager = self.env.notification_manager();
        notification_manager.notify_serving_fragment_mapping_delete(
            applied
                .iter()
                .flat_map(|a| a.stopped_fragments.iter().copied())
                .collect(),
        );
        let mut updated_fragments: Vec<FragmentId> = applied
            .iter()
            .flat_map(|a| a.updated_fragments.iter().copied())
            .collect();
        updated_fragments.sort_unstable();
        updated_fragments.dedup();
        notification_manager.notify_serving_fragment_mapping_update(updated_fragments);

        self.notify_users_update(user_infos).await;
        self.notify_frontend(
            NotificationOperation::Update,
            NotificationInfo::ObjectGroup(PbObjectGroup {
                objects: updated_objects,
                dependencies,
            }),
        )
        .await;
        let mut dropped_objects = vec![];
        let mut dropped_catalogs = vec![];
        let mut dropped_table_ids = vec![];
        for a in applied {
            dropped_objects.extend(a.dropped_objects);
            dropped_catalogs.extend(a.dropped_catalogs);
            dropped_table_ids.extend(a.dropped_table_ids);
        }
        let version = self
            .notify_frontend(
                NotificationOperation::Delete,
                build_object_group_for_delete(dropped_objects),
            )
            .await;
        {
            let mut inner = self.inner.write().await;
            inner
                .dropped_tables
                .extend(dropped_catalogs.into_iter().map(|t| (t.id, t)));
        }
        Ok(Some((version, dropped_table_ids)))
    }

    /// Persists the intents of the switch-overs of one statement on their staging fragments, in
    /// one transaction, before the first barrier. Refused, with nothing changed, if a staging
    /// fragment is not a `Materialize` of its shadow job, or already holds an intent.
    pub async fn begin_alter_in_place_switches(
        &self,
        switches: impl IntoIterator<Item = &AlterInPlaceCatalogSwitch>,
    ) -> MetaResult<()> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        for switch in switches {
            let staging_fragment = switch.staging_fragment();
            let mut node = load_staging_node(&txn, switch.shadow_job_id, staging_fragment)
                .await?
                .ok_or_else(|| {
                    MetaError::from(anyhow::anyhow!(
                        "fragment {} is not a fragment of the shadow job {}",
                        staging_fragment,
                        switch.shadow_job_id
                    ))
                })?;
            match node.node_body.as_mut() {
                Some(PbNodeBody::Materialize(m)) if m.alter_in_place_switch_intent.is_none() => {
                    m.alter_in_place_switch_intent = Some(switch.to_intent());
                }
                Some(PbNodeBody::Materialize(_)) => {
                    return Err(MetaError::from(anyhow::anyhow!(
                        "a switch-over of the shadow job {} is already in progress",
                        switch.shadow_job_id
                    )));
                }
                _ => {
                    return Err(MetaError::from(anyhow::anyhow!(
                        "the staging fragment {staging_fragment} is not a materialize fragment"
                    )));
                }
            }
            store_staging_node(&txn, staging_fragment, &node).await?;
        }
        txn.commit().await?;
        Ok(())
    }

    /// Rolls back the switch-overs of one statement, in one transaction: removes their intents,
    /// the catalog keeps the old shapes. Returns false when one of them had no intent (already
    /// resolved).
    pub async fn abort_alter_in_place_switches(
        &self,
        switches: &[(JobId, FragmentId)],
    ) -> MetaResult<bool> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let mut all = true;
        for &(shadow_job_id, staging_fragment) in switches {
            all &= remove_intent_in_txn(&txn, shadow_job_id, staging_fragment).await?;
        }
        txn.commit().await?;
        Ok(all)
    }

    /// Rolls back, during a recovery, the switch-overs of one statement found in progress:
    /// removes their intents and marks their shadow jobs as `Initial`, in one transaction, so
    /// that the cleaning of dirty jobs that follows in the same recovery drops them, with their
    /// tables in Hummock, before the recovery loads the catalog. The rollback loses what the
    /// shadows had caught up anyway, and a leftover shadow would block the next alteration of
    /// its view.
    ///
    /// A shadow job that other objects depend on is kept (the switch-over refuses such a shadow,
    /// so this does not happen unless they were created after the intent).
    async fn roll_back_alter_in_place_switches_in_recovery(
        &self,
        switches: &[AlterInPlaceSwitchInProgress],
    ) -> MetaResult<()> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        for switch in switches {
            let shadow_job_id = switch.shadow_job_id;
            if !remove_intent_in_txn(&txn, shadow_job_id, switch.staging_fragment).await? {
                continue;
            }
            if has_dependents(&txn, shadow_job_id.as_object_id()).await? {
                tracing::warn!(
                    %shadow_job_id,
                    "the shadow of a rolled back in-place alteration has dependents: it is kept"
                );
            } else {
                StreamingJob::update(streaming_job::ActiveModel {
                    job_id: Set(shadow_job_id),
                    job_status: Set(JobStatus::Initial),
                    ..Default::default()
                })
                .exec(&txn)
                .await?;
            }
        }
        txn.commit().await?;
        Ok(())
    }

    /// At the first recovery after the meta service starts: marks as `Initial` every shadow job
    /// of an in-place alteration that holds no intent, created or still being created, so that
    /// the cleaning of dirty jobs that follows in the same recovery drops it, with its tables in
    /// Hummock. The statement that built such a shadow ran in the meta service that stopped (the
    /// switch-over) or waits on it (the creation of the shadow): it can no longer switch to it,
    /// and a leftover shadow would block the next alteration of the view. A switch-over in
    /// progress has an intent and is resolved by [`Self::resolve_alter_in_place_switches`]. A
    /// shadow kept for inspection by `alter_in_place_keep_shadow` is dropped as well.
    ///
    /// The shadows of a replacement (section 8 of the design) depend on each other: the shadows
    /// of the views downstream and of the indexes read the shadow of the replaced view. They are
    /// all marked together. A shadow that another object depends on, other than a shadow marked
    /// here, is kept (logged), and so are the shadows it reads.
    ///
    /// Returns the shadow jobs marked.
    pub async fn abandon_alter_in_place_shadows_at_startup(
        &self,
    ) -> MetaResult<Vec<(JobId, String)>> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let shadows = Table::find()
            .filter(
                table::Column::TableType
                    .is_in([table::TableType::MaterializedView, table::TableType::Index]),
            )
            .filter(table::Column::Name.like(format!("%{SHADOW_NAME_SUFFIX}")))
            .all(&txn)
            .await?;
        let mut candidates: HashMap<JobId, String> = HashMap::new();
        for shadow in shadows {
            let shadow_job_id = shadow.job_id();
            if let Some(staging_fragment) = shadow.fragment_id
                && load_staging_node(&txn, shadow_job_id, staging_fragment)
                    .await?
                    .as_ref()
                    .and_then(intent_of)
                    .is_some()
            {
                continue;
            }
            // Already marked, by the rollback of its switch-over in this recovery.
            let status: Option<JobStatus> = StreamingJob::find_by_id(shadow_job_id)
                .select_only()
                .column(streaming_job::Column::JobStatus)
                .into_tuple()
                .one(&txn)
                .await?;
            if matches!(status, None | Some(JobStatus::Initial)) {
                continue;
            }
            candidates.insert(shadow_job_id, shadow.name);
        }
        // Keep every shadow that an object other than a shadow to mark depends on, until none
        // is left to keep.
        let mut dependents: HashMap<JobId, Vec<ObjectId>> = HashMap::new();
        for &shadow_job_id in candidates.keys() {
            let used_by: Vec<ObjectId> = ObjectDependency::find()
                .select_only()
                .column(object_dependency::Column::UsedBy)
                .filter(object_dependency::Column::Oid.eq(shadow_job_id.as_object_id()))
                .into_tuple()
                .all(&txn)
                .await?;
            dependents.insert(shadow_job_id, used_by);
        }
        loop {
            let kept: Vec<JobId> = candidates
                .keys()
                .copied()
                .filter(|shadow_job_id| {
                    dependents[shadow_job_id]
                        .iter()
                        .any(|used_by| !candidates.contains_key(&used_by.as_job_id()))
                })
                .collect();
            if kept.is_empty() {
                break;
            }
            for shadow_job_id in kept {
                let name = candidates.remove(&shadow_job_id).unwrap_or_default();
                tracing::warn!(
                    %shadow_job_id,
                    shadow = %name,
                    "a shadow of an in-place alteration left by the previous meta service has \
                     dependents: it is kept, drop it with DROP MATERIALIZED VIEW"
                );
            }
        }
        let mut abandoned = vec![];
        for (shadow_job_id, name) in candidates {
            StreamingJob::update(streaming_job::ActiveModel {
                job_id: Set(shadow_job_id),
                job_status: Set(JobStatus::Initial),
                ..Default::default()
            })
            .exec(&txn)
            .await?;
            abandoned.push((shadow_job_id, name));
        }
        abandoned.sort();
        txn.commit().await?;
        Ok(abandoned)
    }

    /// Whether other objects depend on the object `oid`.
    pub async fn alter_in_place_has_dependents(&self, oid: ObjectId) -> MetaResult<bool> {
        let inner = self.inner.read().await;
        has_dependents(&inner.db, oid).await
    }

    /// The job of the fragment `fragment_id`, if it exists.
    pub async fn alter_in_place_fragment_job(
        &self,
        fragment_id: FragmentId,
    ) -> MetaResult<Option<JobId>> {
        let inner = self.inner.read().await;
        Ok(Fragment::find_by_id(fragment_id)
            .select_only()
            .column(fragment::Column::JobId)
            .into_tuple()
            .one(&inner.db)
            .await?)
    }

    /// The switch-overs in progress (shadow jobs whose staging fragment holds an intent), in
    /// one database or in all.
    pub async fn list_alter_in_place_switches(
        &self,
        database_id: Option<DatabaseId>,
    ) -> MetaResult<Vec<AlterInPlaceSwitchInProgress>> {
        let inner = self.inner.read().await;
        let mut query = Table::find()
            .find_also_related(Object)
            .filter(table::Column::TableType.eq(table::TableType::MaterializedView))
            .filter(table::Column::Name.like(format!("%{SHADOW_NAME_SUFFIX}")));
        if let Some(database_id) = database_id {
            query = query.filter(object::Column::DatabaseId.eq(database_id));
        }
        let mut result = vec![];
        for (table, _) in query.all(&inner.db).await? {
            let shadow_job_id = table.job_id();
            let Some(staging_fragment) = table.fragment_id else {
                continue;
            };
            if let Some(intent) = load_staging_node(&inner.db, shadow_job_id, staging_fragment)
                .await?
                .as_ref()
                .and_then(intent_of)
            {
                result.push(AlterInPlaceSwitchInProgress {
                    view_job_id: JobId::from(intent.view_job_id),
                    shadow_job_id,
                    staging_fragment,
                    statement_shadow_jobs: intent
                        .statement_shadow_job_ids
                        .iter()
                        .copied()
                        .map(JobId::from)
                        .collect(),
                });
            }
        }
        Ok(result)
    }

    /// Resolves, during a recovery, the switch-overs in progress in one database or in all: each
    /// is rolled forward or back according to [`decide_alter_in_place_switch`]. Must run before
    /// the recovery loads the catalog, while no epoch of the database can be committed. Fails
    /// only when neither shape of a switch-over is usable, or on an error of the meta store.
    pub async fn resolve_alter_in_place_switches(
        &self,
        hummock_manager: &HummockManager,
        database_id: Option<DatabaseId>,
    ) -> MetaResult<()> {
        // The rewirings of the replacements of materialized views whose output signature
        // changed (their own intents, on the table fragment of the replaced view).
        self.resolve_alter_in_place_replacements(hummock_manager, database_id)
            .await?;
        let force_rollback = force_rollback_from_env();
        for switches in group_by_statement(self.list_alter_in_place_switches(database_id).await?) {
            let mut decisions = vec![];
            let mut old_issue = None;
            for switch in &switches {
                let epochs = self
                    .alter_in_place_switch_epochs(hummock_manager, switch)
                    .await?;
                let decision = decide_alter_in_place_switch(&epochs, force_rollback);
                match &decision {
                    AlterInPlaceSwitchDecision::Proven(_) => tracing::warn!(
                        ?switch,
                        ?epochs,
                        ?decision,
                        "resolve the switch-over of an in-place alteration interrupted by a \
                         recovery"
                    ),
                    _ => tracing::error!(
                        ?switch,
                        ?epochs,
                        ?decision,
                        "unexpected state of the switch-over of an in-place alteration \
                         interrupted by a recovery"
                    ),
                }
                old_issue = old_issue.or_else(|| epochs.old_shape_issue());
                decisions.push(decision);
            }
            let view_job_ids: Vec<JobId> = switches.iter().map(|s| s.view_job_id).collect();
            let shadow_job_ids: Vec<JobId> = switches.iter().map(|s| s.shadow_job_id).collect();
            let mut decision = combine_decisions(decisions);
            if let AlterInPlaceSwitchDecision::Unresolvable { reason } = &decision
                && force_rollback
                && old_issue.is_none()
            {
                // Each old shape can be restarted: the escape hatch of the operator applies to
                // the statement as a whole.
                decision = AlterInPlaceSwitchDecision::RollBackAnyway {
                    reason: reason.clone(),
                    forced: true,
                };
            }
            match decision {
                AlterInPlaceSwitchDecision::Proven(AlterInPlaceSwitchOutcome::RollForward) => {
                    let to_commit: Vec<(JobId, FragmentId)> = switches
                        .iter()
                        .map(|s| (s.shadow_job_id, s.staging_fragment))
                        .collect();
                    if let Err(e) =
                        commit_alter_in_place_switches(self, hummock_manager, &to_commit).await
                    {
                        // The catalog commit is one transaction: nothing changed. The old shape
                        // lost the switch epoch, unless it can still be restarted and the
                        // operator forces the rollback.
                        if force_rollback && old_issue.is_none() {
                            tracing::error!(
                                ?switches,
                                error = %e.as_report(),
                                "the catalog commit of a switch-over failed: rolled back as \
                                 forced by {FORCE_ROLLBACK_ENV}; the view may hold rows of the \
                                 new definition, recreate it"
                            );
                            self.roll_back_alter_in_place_switches_in_recovery(&switches)
                                .await?;
                            continue;
                        }
                        let hint = match old_issue {
                            None => format!(
                                "set {FORCE_ROLLBACK_ENV}=true on the meta node and restart it to \
                                 roll back anyway, then recreate the view"
                            ),
                            Some(issue) => {
                                format!("the old shape cannot be restarted either: {issue}")
                            }
                        };
                        return Err(MetaError::from(anyhow::anyhow!(
                            "cannot roll forward the switch-over of the in-place alteration of \
                             the materialized views {view_job_ids:?} (shadows \
                             {shadow_job_ids:?}): its catalog commit failed: {}. {hint}",
                            e.as_report()
                        )));
                    }
                }
                AlterInPlaceSwitchDecision::Proven(AlterInPlaceSwitchOutcome::RollBack)
                | AlterInPlaceSwitchDecision::RollBackAnyway { .. } => {
                    self.roll_back_alter_in_place_switches_in_recovery(&switches)
                        .await?;
                }
                AlterInPlaceSwitchDecision::Unresolvable { reason } => {
                    return Err(MetaError::from(anyhow::anyhow!(
                        "cannot decide the switch-over in progress of the in-place alteration \
                         of the materialized views {view_job_ids:?} (shadows \
                         {shadow_job_ids:?}): {reason}"
                    )));
                }
            }
        }
        Ok(())
    }

    /// The epochs committed in Hummock for the tables of a switch-over in progress.
    async fn alter_in_place_switch_epochs(
        &self,
        hummock_manager: &HummockManager,
        switch: &AlterInPlaceSwitchInProgress,
    ) -> MetaResult<AlterInPlaceSwitchEpochs> {
        let mut view_table = switch.view_job_id.as_mv_table_id();
        let staging_table = switch.shadow_job_id.as_mv_table_id();
        let (old_shape, adopted, other_stagings) = {
            let inner = self.inner.read().await;
            let is_sink = is_sink_job(&inner.db, switch.view_job_id).await?;
            let mut old_shape: Vec<TableId> = Table::find()
                .select_only()
                .column(table::Column::TableId)
                .filter(table::Column::BelongsToJobId.eq(switch.view_job_id))
                .into_tuple()
                .all(&inner.db)
                .await?;
            if !is_sink {
                old_shape.push(view_table);
            }
            old_shape.sort_unstable();
            old_shape.dedup();
            let intent =
                load_staging_node(&inner.db, switch.shadow_job_id, switch.staging_fragment)
                    .await?
                    .as_ref()
                    .and_then(intent_of)
                    .cloned();
            let adopted: Vec<TableId> = intent
                .iter()
                .flat_map(|intent| intent.adopted_table_ids.iter().copied())
                .map(TableId::from)
                .collect();
            // A sink has no table. The tables that it adopts are committed by every checkpoint,
            // before the switch-over with the staging table and afterwards with the sink: they
            // tell as well whether the switch epoch is committed.
            if is_sink {
                view_table = adopted.iter().copied().min().ok_or_else(|| {
                    anyhow::anyhow!(
                        "the switch-over of the sink {} adopts no state table",
                        switch.view_job_id
                    )
                })?;
            }
            // The staging tables of the other high cuts: the state tables of their staging
            // fragments.
            let extra_staging_fragments: Vec<FragmentId> = intent
                .iter()
                .flat_map(|intent| intent.extra_cuts.iter())
                .map(|cut| FragmentId::from(cut.staging_fragment))
                .collect();
            let mut other_stagings: Vec<TableId> = vec![];
            if !extra_staging_fragments.is_empty() {
                let tables: Vec<risingwave_meta_model::TableIdArray> = Fragment::find()
                    .select_only()
                    .column(fragment::Column::StateTableIds)
                    .filter(fragment::Column::FragmentId.is_in(extra_staging_fragments))
                    .into_tuple()
                    .all(&inner.db)
                    .await?;
                other_stagings.extend(tables.into_iter().flat_map(|t| t.into_inner()));
            }
            (old_shape, adopted, other_stagings)
        };
        let hide_staging = test_hidden_staging_take(switch.shadow_job_id);
        Ok(hummock_manager
            .on_current_version(|version| {
                let info = version.state_table_info.info();
                let epoch = |table_id: &TableId| info.get(table_id).map(|i| i.committed_epoch);
                AlterInPlaceSwitchEpochs {
                    view: epoch(&view_table),
                    staging: if hide_staging {
                        None
                    } else {
                        epoch(&staging_table)
                    },
                    other_stagings: other_stagings.iter().map(|t| (*t, epoch(t))).collect(),
                    old_shape: old_shape.iter().map(|t| (*t, epoch(t))).collect(),
                    adopted: adopted.iter().map(|t| (*t, epoch(t))).collect(),
                }
            })
            .await)
    }

    /// The fragments reachable from `fragment_id` (included) through the fragment edges,
    /// across jobs, and through the cross-database reads of the tables they materialize, with
    /// their job, node and job status: the fragments that receive the diff of a switch-over.
    ///
    /// A job of another database reads a table through its change log in Hummock
    /// (`CrossDbSnapshotBackfill` scan), without any fragment edge: each fragment that
    /// materializes a table leads to the fragments that read that table this way. Those, and
    /// everything reached from them, are marked `through_cross_db`: they receive the diff from
    /// the committed change log, after the switch epoch, in the epochs of their own database.
    pub async fn alter_in_place_downstream_fragments(
        &self,
        fragment_id: FragmentId,
    ) -> MetaResult<Vec<AlterInPlaceDownstreamFragment>> {
        let inner = self.inner.read().await;
        let cross_db_readers = cross_db_readers_by_table(&inner.db).await?;
        let mut visited = HashSet::from([fragment_id]);
        let mut queue = vec![(fragment_id, false)];
        let mut result = vec![];
        while let Some((fragment_id, through_cross_db)) = queue.pop() {
            let (job_id, node): (JobId, StreamNode) = Fragment::find_by_id(fragment_id)
                .select_only()
                .columns([fragment::Column::JobId, fragment::Column::StreamNode])
                .into_tuple()
                .one(&inner.db)
                .await?
                .ok_or_else(|| MetaError::catalog_id_not_found("fragment", fragment_id))?;
            let status: JobStatus = StreamingJob::find_by_id(job_id)
                .select_only()
                .column(streaming_job::Column::JobStatus)
                .into_tuple()
                .one(&inner.db)
                .await?
                .ok_or_else(|| MetaError::catalog_id_not_found("streaming job", job_id))?;
            let node = node.to_protobuf();
            let downstreams: Vec<FragmentId> = FragmentRelation::find()
                .select_only()
                .column(fragment_relation::Column::TargetFragmentId)
                .filter(fragment_relation::Column::SourceFragmentId.eq(fragment_id))
                .into_tuple()
                .all(&inner.db)
                .await?;
            for downstream in downstreams {
                if visited.insert(downstream) {
                    queue.push((downstream, through_cross_db));
                }
            }
            for table_id in materialized_tables(&node) {
                for reader in cross_db_readers.get(&table_id).into_iter().flatten() {
                    if visited.insert(*reader) {
                        queue.push((*reader, true));
                    }
                }
            }
            result.push(AlterInPlaceDownstreamFragment {
                fragment_id,
                job_id,
                node,
                status,
                through_cross_db,
            });
        }
        Ok(result)
    }
}

/// A fragment that receives the diff of a switch-over
/// ([`CatalogController::alter_in_place_downstream_fragments`]).
#[derive(Debug, Clone)]
pub struct AlterInPlaceDownstreamFragment {
    pub fragment_id: FragmentId,
    pub job_id: JobId,
    pub node: PbStreamNode,
    pub status: JobStatus,
    /// Reached through a cross-database read of a table (the change log of the table, after the
    /// switch epoch), not through fragment edges within the switch epoch.
    pub through_cross_db: bool,
}

/// The tables materialized by the nodes of a fragment (tables and materialized views).
fn materialized_tables(node: &PbStreamNode) -> Vec<TableId> {
    let mut tables = vec![];
    visit_stream_node(node, |n| {
        if let Some(PbNodeBody::Materialize(m)) = &n.node_body
            && let Some(table) = &m.table
        {
            tables.push(table.id);
        }
    });
    tables
}

/// The upstream tables read by the cross-database scans of a fragment.
fn cross_db_scanned_tables(node: &PbStreamNode) -> Vec<TableId> {
    let mut tables = vec![];
    visit_stream_node(node, |n| {
        if let Some(PbNodeBody::StreamScan(scan)) = &n.node_body
            && scan.stream_scan_type() == PbStreamScanType::CrossDbSnapshotBackfill
        {
            tables.push(scan.table_id);
        }
    });
    tables
}

/// For each table read by jobs of another database, the fragments that read it (their
/// `CrossDbSnapshotBackfill` scans).
async fn cross_db_readers_by_table<C: ConnectionTrait>(
    db: &C,
) -> MetaResult<HashMap<TableId, Vec<FragmentId>>> {
    let fragments: Vec<(FragmentId, StreamNode)> = Fragment::find()
        .select_only()
        .columns([fragment::Column::FragmentId, fragment::Column::StreamNode])
        .filter(FragmentTypeMask::intersects(
            FragmentTypeFlag::CrossDbSnapshotBackfillStreamScan,
        ))
        .into_tuple()
        .all(db)
        .await?;
    let mut readers: HashMap<TableId, Vec<FragmentId>> = HashMap::new();
    for (fragment_id, node) in fragments {
        for table_id in cross_db_scanned_tables(&node.to_protobuf()) {
            readers.entry(table_id).or_default().push(fragment_id);
        }
    }
    Ok(readers)
}

/// Whether the job `job_id` is a sink: it has no table of its own.
async fn is_sink_job<C: ConnectionTrait>(db: &C, job_id: JobId) -> MetaResult<bool> {
    Ok(Sink::find_by_id(job_id.as_sink_id()).count(db).await? > 0)
}

/// Sets the definition and the dependencies of the view `view_job_id`. `excluded` (the shadow
/// job, about to be dropped) is never recorded as a dependency.
async fn update_definition_in_txn(
    txn: &sea_orm::DatabaseTransaction,
    view_job_id: JobId,
    definition: String,
    dependencies: HashSet<ObjectId>,
    excluded: ObjectId,
) -> MetaResult<()> {
    let view_oid = view_job_id.as_object_id();
    // A sink that reads an altered simple view keeps its definition, which names the view.
    if !is_sink_job(txn, view_job_id).await? {
        Table::update(table::ActiveModel {
            table_id: Set(view_job_id.as_mv_table_id()),
            definition: Set(definition),
            ..Default::default()
        })
        .exec(txn)
        .await?;
    }
    ObjectDependency::delete_many()
        .filter(object_dependency::Column::UsedBy.eq(view_oid))
        .exec(txn)
        .await?;
    let dependencies: Vec<_> = dependencies
        .into_iter()
        .filter(|oid| *oid != view_oid && *oid != excluded)
        .map(|oid| object_dependency::ActiveModel {
            oid: Set(oid),
            used_by: Set(view_oid),
            ..Default::default()
        })
        .collect();
    if !dependencies.is_empty() {
        ObjectDependency::insert_many(dependencies)
            .exec(txn)
            .await?;
    }
    Ok(())
}

impl CatalogController {
    /// Sets the definition and the dependencies of a view whose plan does not change (an
    /// in-place alteration with nothing to recompute), and notifies the frontends.
    pub async fn alter_in_place_update_definition(
        &self,
        view_job_id: JobId,
        definition: String,
        dependencies: HashSet<ObjectId>,
    ) -> MetaResult<NotificationVersion> {
        let view_oid = view_job_id.as_object_id();
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        update_definition_in_txn(&txn, view_job_id, definition, dependencies, view_oid).await?;
        let (table, obj) = Table::find_by_id(view_job_id.as_mv_table_id())
            .find_also_related(Object)
            .one(&txn)
            .await?
            .ok_or_else(|| MetaError::catalog_id_not_found("table", view_job_id))?;
        let job = streaming_job::Entity::find_by_id(table.job_id())
            .one(&txn)
            .await?;
        let object = PbObject {
            object_info: Some(PbObjectInfo::Table(
                ObjectModel(table, obj.unwrap(), job).into(),
            )),
        };
        let dependencies = list_object_dependencies_by_object_id(&txn, view_oid).await?;
        txn.commit().await?;
        drop(inner);
        let version = self
            .notify_frontend(
                NotificationOperation::Update,
                NotificationInfo::ObjectGroup(PbObjectGroup {
                    objects: vec![object],
                    dependencies,
                }),
            )
            .await;
        Ok(version)
    }

    /// Notifies the frontends of the current catalog of the view `view_job_id`, and returns the
    /// version of that notification: a catalog version a statement can wait for (the current
    /// notification version may belong to a notification that does not advance the catalog
    /// version of the frontends, such as a serving mapping sent by a recovery).
    pub async fn alter_in_place_notify_view(
        &self,
        view_job_id: JobId,
    ) -> MetaResult<NotificationVersion> {
        let inner = self.inner.read().await;
        let object = load_altered_job(&inner.db, view_job_id).await?;
        drop(inner);
        Ok(self
            .notify_frontend(
                NotificationOperation::Update,
                NotificationInfo::ObjectGroup(PbObjectGroup {
                    objects: vec![object],
                    dependencies: vec![],
                }),
            )
            .await)
    }
}

/// Commits the catalog of the switch-overs of one statement, whose epoch opened by the first
/// barrier is committed in Hummock, in one transaction, then unregisters the dropped tables.
/// `switches` are the shadow jobs with the staging fragment that holds their intent. Returns
/// `None` when the switch-overs were already resolved.
pub async fn commit_alter_in_place_switches(
    catalog: &CatalogController,
    hummock_manager: &HummockManager,
    switches: &[(JobId, FragmentId)],
) -> MetaResult<Option<NotificationVersion>> {
    let Some((version, dropped_table_ids)) =
        catalog.finish_alter_in_place_switches(switches).await?
    else {
        return Ok(None);
    };
    test_pause_at("alter_in_place_after_catalog_commit").await;
    hummock_manager
        .unregister_table_ids(dropped_table_ids.iter().copied())
        .await?;
    catalog.complete_dropped_tables(dropped_table_ids).await;
    Ok(Some(version))
}

#[cfg(test)]
mod tests {
    use risingwave_pb::stream_plan::{DispatcherType, PbDispatchStrategy, PbStreamNode};

    use super::*;

    /// Epochs of a view with two tables besides its own (`21` kept, `22` of a replaced
    /// fragment), one adopted table (`31`) and the staging table.
    fn epochs(
        view: Option<u64>,
        staging: Option<u64>,
        kept: Option<u64>,
        replaced: Option<u64>,
        adopted: Option<u64>,
    ) -> AlterInPlaceSwitchEpochs {
        AlterInPlaceSwitchEpochs {
            view,
            staging,
            other_stagings: vec![],
            old_shape: vec![
                (TableId::from(10), view),
                (TableId::from(21), kept),
                (TableId::from(22), replaced),
            ],
            adopted: vec![(TableId::from(31), adopted)],
        }
    }

    #[test]
    fn test_switch_decision_expected_states() {
        use AlterInPlaceSwitchDecision::*;
        use AlterInPlaceSwitchOutcome::*;
        for force in [false, true] {
            // Nothing committed since the first barrier, or only the epoch it closes.
            let e = epochs(Some(7), Some(7), Some(7), Some(7), Some(7));
            assert_eq!(decide_alter_in_place_switch(&e, force), Proven(RollBack));
            // The epoch it opens is committed: the staging and replaced tables lag behind.
            let e = epochs(Some(8), Some(7), Some(8), Some(7), Some(8));
            assert_eq!(decide_alter_in_place_switch(&e, force), Proven(RollForward));
            let e = epochs(Some(42), Some(7), Some(42), Some(7), Some(42));
            assert_eq!(decide_alter_in_place_switch(&e, force), Proven(RollForward));
        }
    }

    #[test]
    fn test_decision_of_a_statement() {
        use AlterInPlaceSwitchDecision::*;
        use AlterInPlaceSwitchOutcome::*;
        let anyway = |forced| RollBackAnyway {
            reason: "unexpected".to_owned(),
            forced,
        };
        assert_eq!(
            combine_decisions(vec![Proven(RollForward), Proven(RollForward)]),
            Proven(RollForward)
        );
        assert_eq!(
            combine_decisions(vec![Proven(RollBack), Proven(RollBack)]),
            Proven(RollBack)
        );
        // One unexpected state: all of them are rolled back, and forced if one needs it.
        assert_eq!(
            combine_decisions(vec![Proven(RollBack), anyway(false)]),
            anyway(false)
        );
        assert_eq!(
            combine_decisions(vec![anyway(false), Proven(RollBack), anyway(true)]),
            anyway(true)
        );
        // Never one forward and another back.
        for other in [Proven(RollBack), anyway(false), anyway(true)] {
            for decisions in [
                vec![Proven(RollForward), other.clone()],
                vec![other.clone(), Proven(RollForward)],
            ] {
                assert!(matches!(combine_decisions(decisions), Unresolvable { .. }));
            }
        }
        let unresolvable = Unresolvable {
            reason: "lost".to_owned(),
        };
        assert_eq!(
            combine_decisions(vec![Proven(RollBack), unresolvable.clone()]),
            unresolvable
        );
    }

    #[test]
    fn test_group_switches_by_statement() {
        let switch = |shadow: u32, statement: &[u32]| AlterInPlaceSwitchInProgress {
            view_job_id: (shadow - 1).into(),
            shadow_job_id: shadow.into(),
            staging_fragment: (shadow + 100).into(),
            statement_shadow_jobs: statement.iter().map(|id| JobId::from(*id)).collect(),
        };
        // Two statements, and a switch-over recorded without its statement (a single one).
        let groups = group_by_statement(vec![
            switch(11, &[11, 21]),
            switch(31, &[]),
            switch(41, &[41, 51]),
            switch(21, &[11, 21]),
            switch(51, &[41, 51]),
        ]);
        let ids: Vec<Vec<u32>> = groups
            .iter()
            .map(|g| g.iter().map(|s| s.shadow_job_id.as_raw_id()).collect())
            .collect();
        assert_eq!(ids, vec![vec![11, 21], vec![31], vec![41, 51]]);
    }

    #[test]
    fn test_switch_decision_unexpected_states() {
        use AlterInPlaceSwitchDecision::*;
        let decide = |e: &AlterInPlaceSwitchEpochs, force: bool| {
            let decision = decide_alter_in_place_switch(e, force);
            match &decision {
                Proven(_) => panic!("unexpected state decided as expected: {decision:?}"),
                RollBackAnyway { reason, .. } | Unresolvable { reason } => {
                    assert!(!reason.is_empty())
                }
            }
            decision
        };
        let rolled_back = |d: AlterInPlaceSwitchDecision, forced: bool| {
            assert!(
                matches!(d, RollBackAnyway { forced: f, .. } if f == forced),
                "{d:?}"
            )
        };
        let unresolvable = |d: AlterInPlaceSwitchDecision, needle: &str| match d {
            Unresolvable { reason } => assert!(reason.contains(needle), "{reason}"),
            d => panic!("{d:?}"),
        };

        // Staging table missing, the old shape intact: rolled back, forced or not.
        for force in [false, true] {
            let e = epochs(Some(7), None, Some(7), Some(7), Some(7));
            rolled_back(decide(&e, force), false);
        }
        // Staging table missing, the replaced table behind (the switch epoch was committed):
        // the old shape cannot be restarted, even forced.
        for force in [false, true] {
            let e = epochs(Some(8), None, Some(8), Some(7), Some(8));
            unresolvable(decide(&e, force), "cannot be restarted either");
        }
        // The view behind the staging table, the old shape intact: rolled back.
        let e = epochs(Some(6), Some(7), Some(6), Some(6), Some(7));
        rolled_back(decide(&e, false), false);
        // The view behind the staging table, a table of the old shape elsewhere: unresolvable.
        let e = epochs(Some(6), Some(7), Some(6), Some(7), Some(7));
        unresolvable(decide(&e, true), "cannot be restarted either");
        // Table of the view missing: unresolvable, even forced.
        for force in [false, true] {
            let e = epochs(None, Some(7), Some(7), Some(7), Some(7));
            unresolvable(decide(&e, force), "table of the view is not in Hummock");
        }
        // Equal epochs, but a table of the old shape missing or behind: the old shape cannot be
        // restarted, and nothing proves the new one.
        for replaced in [None, Some(6)] {
            let e = epochs(Some(7), Some(7), Some(7), replaced, Some(7));
            unresolvable(decide(&e, true), "the switch epoch is not committed");
        }
        // The switch epoch committed, but an adopted table missing or behind: the new shape
        // cannot be started; the old shape lost the switch epoch.
        for adopted in [None, Some(7)] {
            let e = epochs(Some(8), Some(7), Some(8), Some(7), adopted);
            unresolvable(decide(&e, true), "adopted table 31");
        }
        // Same, with no table of the old shape behind (only stateless fragments replaced): the
        // old shape can be restarted, but holds rows of the new definition. Refused unless
        // forced.
        let e = epochs(Some(8), Some(7), Some(8), Some(8), None);
        unresolvable(decide(&e, false), FORCE_ROLLBACK_ENV);
        rolled_back(decide(&e, true), true);

        // Several high cuts: every staging table stops at the first barrier. One of them
        // missing or at another epoch is unexpected: rolled back when the old shape is intact
        // and the switch epoch is not proven committed, unresolvable otherwise.
        for other in [None, Some(6)] {
            let mut e = epochs(Some(7), Some(7), Some(7), Some(7), Some(7));
            e.other_stagings = vec![(TableId::from(40), other)];
            rolled_back(decide(&e, false), false);
            let mut e = epochs(Some(8), Some(7), Some(8), Some(7), Some(8));
            e.other_stagings = vec![(TableId::from(40), other)];
            unresolvable(decide(&e, true), "staging table 40");
        }
    }

    #[test]
    fn test_switch_decision_several_stagings() {
        use AlterInPlaceSwitchDecision::*;
        use AlterInPlaceSwitchOutcome::*;
        let with = |e: AlterInPlaceSwitchEpochs, other: u64| AlterInPlaceSwitchEpochs {
            other_stagings: vec![
                (TableId::from(40), Some(other)),
                (TableId::from(41), Some(other)),
            ],
            ..e
        };
        let e = with(epochs(Some(7), Some(7), Some(7), Some(7), Some(7)), 7);
        assert_eq!(decide_alter_in_place_switch(&e, false), Proven(RollBack));
        let e = with(epochs(Some(8), Some(7), Some(8), Some(7), Some(8)), 7);
        assert_eq!(decide_alter_in_place_switch(&e, false), Proven(RollForward));
    }

    fn cut(rebuilt: bool, base: u32) -> AlterInPlaceCatalogCut {
        let f = |offset: u32| FragmentId::from(base + offset);
        AlterInPlaceCatalogCut {
            staging_fragment: f(4),
            producer_fragment: f(2),
            consumer_fragment: FragmentId::from(13),
            old_producer_fragment: (!rebuilt).then_some(FragmentId::from(11)),
            rebuilt_consumer: rebuilt.then(|| {
                (
                    PbStreamNode {
                        identity: "rebuilt".to_owned(),
                        stream_key: vec![1, 2],
                        ..Default::default()
                    },
                    vec![TableId::from(14)],
                    3,
                    vec![FragmentId::from(15)],
                )
            }),
            high_cut_strategy: PbDispatchStrategy {
                r#type: DispatcherType::Hash as i32,
                dist_key_indices: vec![0, 2],
                output_mapping: None,
            },
        }
    }

    fn switch(rebuilt: bool) -> AlterInPlaceCatalogSwitch {
        AlterInPlaceCatalogSwitch {
            view_job_id: JobId::from(10),
            shadow_job_id: JobId::from(20),
            definition: "CREATE MATERIALIZED VIEW v AS SELECT 1".to_owned(),
            dependencies: [ObjectId::from(3), ObjectId::from(1)].into_iter().collect(),
            adopted_fragments: vec![FragmentId::from(21), FragmentId::from(22)],
            adopted_table_ids: vec![TableId::from(23)],
            replaced_fragments: vec![FragmentId::from(11)],
            dropped_table_ids: vec![TableId::from(12), TableId::from(20)],
            cuts: vec![cut(rebuilt, 20)],
            view_updates: if rebuilt {
                [30, 31]
                    .map(|id: u32| PbAlterInPlaceViewUpdate {
                        view: Some(risingwave_pb::catalog::PbView {
                            id: id.into(),
                            sql: "SELECT 2".to_owned(),
                            ..Default::default()
                        }),
                        view_dependencies: vec![1, 3],
                        ..Default::default()
                    })
                    .to_vec()
            } else {
                vec![]
            },
            statement_shadow_jobs: if rebuilt {
                vec![JobId::from(20), JobId::from(60)]
            } else {
                vec![]
            },
        }
    }

    /// The intent persisted before the first barrier describes exactly the catalog commit.
    #[test]
    fn test_intent_round_trip() {
        // A second high cut into the same kept consumer, and a third into a rebuilt one.
        let mut several = switch(false);
        let mut second = cut(false, 40);
        second.old_producer_fragment = Some(FragmentId::from(41));
        several.cuts.push(second);
        let mut third = cut(true, 50);
        third.consumer_fragment = FragmentId::from(53);
        several.cuts.push(third);
        for switch in [switch(false), switch(true), several] {
            let intent = switch.to_intent();
            // Through the bytes of the catalog, as a recovery reads it.
            let intent: PbAlterInPlaceSwitchIntent =
                prost::Message::decode(prost::Message::encode_to_vec(&intent).as_slice()).unwrap();
            let mut back =
                AlterInPlaceCatalogSwitch::from_intent(JobId::from(20), &intent).unwrap();
            assert_eq!(back.dependencies, switch.dependencies);
            // Same set, same iteration order for the comparison below.
            back.dependencies = switch.dependencies.clone();
            assert_eq!(format!("{back:?}"), format!("{switch:?}"));
        }
    }

    /// The intent sits in the root `Materialize` of the staging node and nowhere else.
    #[test]
    fn test_intent_of() {
        let intent = switch(false).to_intent();
        let mut node = PbStreamNode {
            node_body: Some(PbNodeBody::Materialize(Box::default())),
            ..Default::default()
        };
        assert!(intent_of(&node).is_none());
        if let Some(PbNodeBody::Materialize(m)) = node.node_body.as_mut() {
            m.alter_in_place_switch_intent = Some(intent.clone());
        }
        assert_eq!(intent_of(&node), Some(&intent));
        let project = PbStreamNode {
            node_body: Some(PbNodeBody::Project(Box::default())),
            input: vec![node],
            ..Default::default()
        };
        assert!(intent_of(&project).is_none());
    }
}
