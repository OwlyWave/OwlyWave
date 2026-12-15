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
//! the staging fragment of the shadow job ([`CatalogController::begin_alter_in_place_switch`]).
//! The intent is removed either by the catalog commit itself, which drops the staging fragment,
//! or by a rollback. A recovery that finds an intent decides from the committed epochs in
//! Hummock ([`alter_in_place_switch_outcome`]): once the epoch opened by the first barrier is
//! committed, the tables of the old shape lag behind and only the new shape is consistent, so the
//! switch-over is rolled forward; before, every table of the old shape is committed up to the
//! recovered epoch, so it is rolled back, and the shadow job is dropped by the same recovery.

use std::collections::HashSet;

use risingwave_common::id::JobId;
use risingwave_common::util::stream_graph_visitor::visit_stream_node_mut;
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
use risingwave_pb::stream_plan::alter_in_place_switch_intent::PbRebuiltConsumer;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_pb::stream_plan::{
    PbAlterInPlaceSwitchIntent, PbAlterInPlaceViewUpdate, PbDispatchStrategy, PbStreamNode,
};
use sea_orm::ActiveValue::Set;
use sea_orm::sea_query::SimpleExpr;
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, PaginatorTrait, QueryFilter, QuerySelect,
    TransactionTrait,
};

use crate::controller::ObjectModel;
use crate::controller::alter_view_in_place::apply_view_update_in_txn;
use crate::controller::catalog::CatalogController;
use crate::controller::utils::{
    PartialObject, build_object_group_for_delete, insert_fragment_relations, list_user_info_by_ids,
};
use crate::hummock::HummockManager;
use crate::manager::NotificationVersion;
use crate::model::{DownstreamFragmentRelation, FragmentDownstreamRelation};
use crate::{MetaError, MetaResult};

/// Suffix of the name of the shadow job (`SHADOW_NAME_SUFFIX` in the frontend).
pub const SHADOW_NAME_SUFFIX: &str = "__alter_in_place_shadow";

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
    pub staging_fragment: FragmentId,
    /// Internal tables of the replaced fragments, and the staging table.
    pub dropped_table_ids: Vec<TableId>,
    pub producer_fragment: FragmentId,
    pub consumer_fragment: FragmentId,
    /// The replaced fragment that fed a kept consumer, whose `Merge` is rewritten.
    pub old_producer_fragment: Option<FragmentId>,
    /// A rebuilt consumer: its new node, state tables, fragment type mask, and the fragments
    /// whose edges to it are removed (they only fed the subtree below the cut).
    pub rebuilt_consumer: Option<(PbStreamNode, Vec<TableId>, i32, Vec<FragmentId>)>,
    /// Edge from the producer to the consumer.
    pub high_cut_strategy: PbDispatchStrategy,
    /// The catalog changes of the simple view of an `ALTER VIEW`, committed with this
    /// switch-over (set on one switch-over of the statement).
    pub view_update: Option<PbAlterInPlaceViewUpdate>,
}

impl AlterInPlaceCatalogSwitch {
    /// The intent persisted on the staging fragment before the first barrier.
    pub fn to_intent(&self) -> PbAlterInPlaceSwitchIntent {
        let raw_fragments =
            |ids: &[FragmentId]| ids.iter().map(|id| id.as_raw_id()).collect::<Vec<_>>();
        let raw_tables = |ids: &[TableId]| ids.iter().map(|id| id.as_raw_id()).collect::<Vec<_>>();
        let mut dependencies: Vec<u32> =
            self.dependencies.iter().map(|id| id.as_raw_id()).collect();
        dependencies.sort_unstable();
        PbAlterInPlaceSwitchIntent {
            view_job_id: self.view_job_id.as_raw_id(),
            definition: self.definition.clone(),
            dependencies,
            adopted_fragments: raw_fragments(&self.adopted_fragments),
            adopted_table_ids: raw_tables(&self.adopted_table_ids),
            replaced_fragments: raw_fragments(&self.replaced_fragments),
            staging_fragment: self.staging_fragment.as_raw_id(),
            dropped_table_ids: raw_tables(&self.dropped_table_ids),
            producer_fragment: self.producer_fragment.as_raw_id(),
            consumer_fragment: self.consumer_fragment.as_raw_id(),
            old_producer_fragment: self.old_producer_fragment.map(|id| id.as_raw_id()),
            rebuilt_consumer: self.rebuilt_consumer.as_ref().map(
                |(node, state_table_ids, fragment_type_mask, removed_upstreams)| {
                    PbRebuiltConsumer {
                        node: prost::Message::encode_to_vec(node),
                        state_table_ids: raw_tables(state_table_ids),
                        fragment_type_mask: *fragment_type_mask as u32,
                        removed_upstream_fragments: raw_fragments(removed_upstreams),
                    }
                },
            ),
            high_cut_strategy: Some(self.high_cut_strategy.clone()),
            view_update: self.view_update.clone(),
        }
    }

    /// The catalog commit described by an intent held by the staging fragment of `shadow_job_id`.
    pub fn from_intent(
        shadow_job_id: JobId,
        intent: &PbAlterInPlaceSwitchIntent,
    ) -> MetaResult<Self> {
        let fragments = |ids: &[u32]| ids.iter().copied().map(FragmentId::from).collect();
        let tables = |ids: &[u32]| ids.iter().copied().map(TableId::from).collect();
        let rebuilt_consumer = match &intent.rebuilt_consumer {
            None => None,
            Some(rebuilt) => Some((
                <PbStreamNode as prost::Message>::decode(rebuilt.node.as_slice()).map_err(|e| {
                    MetaError::from(anyhow::anyhow!(
                        "cannot decode the node of the rebuilt consumer of a switch-over: {e}"
                    ))
                })?,
                tables(&rebuilt.state_table_ids),
                rebuilt.fragment_type_mask as i32,
                fragments(&rebuilt.removed_upstream_fragments),
            )),
        };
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
            staging_fragment: FragmentId::from(intent.staging_fragment),
            dropped_table_ids: tables(&intent.dropped_table_ids),
            producer_fragment: FragmentId::from(intent.producer_fragment),
            consumer_fragment: FragmentId::from(intent.consumer_fragment),
            old_producer_fragment: intent.old_producer_fragment.map(FragmentId::from),
            rebuilt_consumer,
            high_cut_strategy: intent.high_cut_strategy.clone().ok_or_else(|| {
                MetaError::from(anyhow::anyhow!(
                    "the intent of a switch-over has no high cut strategy"
                ))
            })?,
            view_update: intent.view_update.clone(),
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

/// Decides the fate of a switch-over in progress from the epochs committed in Hummock for the
/// table of the view and for the staging table, read while no epoch of their database can be
/// committed (during a recovery).
///
/// Both tables are committed by every checkpoint until the first barrier `B` of the switch-over.
/// `B` stops the staging fragment (and the replaced fragments), whose tables are committed one
/// last time with the epoch that `B` closes. The first commit of the epoch that `B` opens, which
/// holds the diff absorbed downstream, therefore advances the table of the view past the staging
/// table: from then on the old shape has lost epochs and only the new shape is consistent.
/// Before, both are committed up to the same epoch, and the old shape is entirely consistent at
/// it (the replaced fragments and the staging fragment wrote everything up to `B`).
pub fn alter_in_place_switch_outcome(
    view_table_epoch: Option<u64>,
    staging_table_epoch: Option<u64>,
) -> MetaResult<AlterInPlaceSwitchOutcome> {
    match (view_table_epoch, staging_table_epoch) {
        (Some(view), Some(staging)) if view > staging => Ok(AlterInPlaceSwitchOutcome::RollForward),
        (Some(view), Some(staging)) if view == staging => Ok(AlterInPlaceSwitchOutcome::RollBack),
        (view, staging) => Err(MetaError::from(anyhow::anyhow!(
            "cannot decide the switch-over in progress: committed epoch {view:?} for the table of \
             the view, {staging:?} for the staging table"
        ))),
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

/// A switch-over in progress: the shadow job and its staging fragment, which holds the intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlterInPlaceSwitchInProgress {
    pub view_job_id: JobId,
    pub shadow_job_id: JobId,
    pub staging_fragment: FragmentId,
}

impl CatalogController {
    /// Commits the switch-over in one transaction, once both barriers are collected: the view
    /// adopts the recomputed fragments and their tables, the replaced fragments, their tables
    /// and the shadow job are dropped, the consumer reads the producer, and the view gets its
    /// new definition and dependencies.
    ///
    /// The commit applies the intent persisted on the staging fragment of `shadow_job_id`, and
    /// removes it with the staging fragment. Returns `None`, with nothing changed, when there is
    /// no intent: the switch-over was already resolved, by a recovery. Otherwise returns the
    /// notification version and the dropped tables, to unregister from Hummock.
    pub async fn finish_alter_in_place_switch(
        &self,
        shadow_job_id: JobId,
        staging_fragment: FragmentId,
    ) -> MetaResult<Option<(NotificationVersion, Vec<TableId>)>> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let Some(intent) = load_staging_node(&txn, shadow_job_id, staging_fragment)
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
            staging_fragment,
            dropped_table_ids,
            producer_fragment,
            consumer_fragment,
            old_producer_fragment,
            rebuilt_consumer,
            high_cut_strategy,
            view_update,
        } = switch;
        let view_table_id = view_job_id.as_mv_table_id();
        let view_oid = view_job_id.as_object_id();
        let shadow_oid = shadow_job_id.as_object_id();

        // Objects dropped: the internal tables of the replaced fragments and the shadow job,
        // whose table is the staging table.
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
            .all(&txn)
            .await?;
        let dropped_catalogs: Vec<_> = Table::find()
            .find_also_related(Object)
            .filter(table::Column::TableId.is_in(dropped_table_ids.iter().copied()))
            .all(&txn)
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
            .all(&txn)
            .await?;

        // 1. The view adopts the recomputed fragments and their state tables.
        Fragment::update_many()
            .col_expr(fragment::Column::JobId, SimpleExpr::from(view_job_id))
            .filter(fragment::Column::FragmentId.is_in(adopted_fragments.iter().copied()))
            .filter(fragment::Column::JobId.eq(shadow_job_id))
            .exec(&txn)
            .await?;
        if !adopted_table_ids.is_empty() {
            Table::update_many()
                .col_expr(table::Column::BelongsToJobId, SimpleExpr::from(view_job_id))
                .filter(table::Column::TableId.is_in(adopted_table_ids.iter().copied()))
                .exec(&txn)
                .await?;
            Object::update_many()
                .col_expr(object::Column::BelongToOid, SimpleExpr::from(view_oid))
                .filter(
                    object::Column::Oid.is_in(adopted_table_ids.iter().map(|id| id.as_object_id())),
                )
                .exec(&txn)
                .await?;
        }

        // 2. Drop the tables before their fragments (the table references its fragment), then
        //    the fragments, then the shadow job (its streaming job and dependencies cascade).
        Table::delete_many()
            .filter(table::Column::TableId.is_in(dropped_table_ids.iter().copied()))
            .exec(&txn)
            .await?;
        Object::delete_many()
            .filter(
                object::Column::Oid
                    .is_in(dropped_table_ids.iter().map(|id| id.as_object_id()))
                    .and(object::Column::Oid.ne(shadow_oid)),
            )
            .exec(&txn)
            .await?;
        Fragment::delete_many()
            .filter(
                fragment::Column::FragmentId
                    .is_in(replaced_fragments.iter().copied().chain([staging_fragment])),
            )
            .exec(&txn)
            .await?;
        let res = Object::delete_by_id(shadow_oid).exec(&txn).await?;
        if res.rows_affected == 0 {
            return Err(MetaError::catalog_id_not_found("shadow job", shadow_job_id));
        }
        let remaining_shadow_fragments = Fragment::find()
            .filter(fragment::Column::JobId.eq(shadow_job_id))
            .count(&txn)
            .await?;
        if remaining_shadow_fragments != 0 {
            return Err(MetaError::from(anyhow::anyhow!(
                "the shadow job {shadow_job_id} still has {remaining_shadow_fragments} fragments"
            )));
        }

        // 3. The consumer reads the producer: a kept consumer gets its `Merge` rewritten, a
        //    rebuilt consumer gets its new node, without the subtree below the cut.
        match rebuilt_consumer {
            Some((node, state_table_ids, fragment_type_mask, removed_upstreams)) => {
                FragmentRelation::delete_many()
                    .filter(
                        fragment_relation::Column::TargetFragmentId
                            .eq(consumer_fragment)
                            .and(
                                fragment_relation::Column::SourceFragmentId
                                    .is_in(removed_upstreams),
                            ),
                    )
                    .exec(&txn)
                    .await?;
                Fragment::update(fragment::ActiveModel {
                    fragment_id: Set(consumer_fragment),
                    stream_node: Set(StreamNode::from(&node)),
                    state_table_ids: Set(state_table_ids.into()),
                    fragment_type_mask: Set(fragment_type_mask),
                    ..Default::default()
                })
                .exec(&txn)
                .await?;
            }
            None => {
                let old_producer_fragment = old_producer_fragment.ok_or_else(|| {
                    MetaError::from(anyhow::anyhow!(
                        "the kept consumer {consumer_fragment} has no old producer"
                    ))
                })?;
                let consumer_node: StreamNode = Fragment::find_by_id(consumer_fragment)
                    .select_only()
                    .column(fragment::Column::StreamNode)
                    .into_tuple()
                    .one(&txn)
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
                        m.upstream_fragment_id = producer_fragment;
                        replaced_merges += 1;
                    }
                });
                if replaced_merges != 1 {
                    return Err(MetaError::from(anyhow::anyhow!(
                        "fragment {consumer_fragment} has {replaced_merges} inputs from fragment \
                         {old_producer_fragment}, expected 1"
                    )));
                }
                Fragment::update(fragment::ActiveModel {
                    fragment_id: Set(consumer_fragment),
                    stream_node: Set(StreamNode::from(&consumer_node)),
                    ..Default::default()
                })
                .exec(&txn)
                .await?;
            }
        }
        let high_cut = DownstreamFragmentRelation::from((consumer_fragment, high_cut_strategy));
        let relations: FragmentDownstreamRelation =
            [(producer_fragment, vec![high_cut])].into_iter().collect();
        insert_fragment_relations(&txn, &relations).await?;

        // 4. The new definition and dependencies of the view.
        update_definition_in_txn(&txn, view_job_id, definition, dependencies, shadow_oid).await?;

        // 5. The simple view of an `ALTER VIEW`, if this switch-over carries it.
        let view_update = match &view_update {
            Some(update) => {
                Some(apply_view_update_in_txn(&txn, update, &HashSet::from([shadow_oid])).await?)
            }
            None => None,
        };

        // Catalogs to notify: the view and the adopted tables.
        let updated_ids: Vec<TableId> = adopted_table_ids
            .iter()
            .copied()
            .chain([view_table_id])
            .collect();
        let mut updated_objects: Vec<PbObject> = vec![];
        for (table, obj) in Table::find()
            .find_also_related(Object)
            .filter(table::Column::TableId.is_in(updated_ids))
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
        let user_infos = list_user_info_by_ids(updated_user_ids, &txn).await?;

        txn.commit().await?;
        drop(inner);

        let notification_manager = self.env.notification_manager();
        notification_manager.notify_serving_fragment_mapping_delete(
            replaced_fragments
                .iter()
                .copied()
                .chain([staging_fragment])
                .collect(),
        );
        notification_manager.notify_serving_fragment_mapping_update(
            adopted_fragments
                .iter()
                .copied()
                .chain([consumer_fragment])
                .collect(),
        );

        self.notify_users_update(user_infos).await;
        if let Some(view_update) = view_update {
            self.notify_view_update(view_update).await;
        }
        self.notify_frontend(
            NotificationOperation::Update,
            NotificationInfo::ObjectGroup(PbObjectGroup {
                objects: updated_objects,
                dependencies: vec![],
            }),
        )
        .await;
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

    /// Persists the intent of a switch-over on its staging fragment, before its first barrier.
    /// Refused if the staging fragment is not a `Materialize` of the shadow job, or already holds
    /// an intent.
    pub async fn begin_alter_in_place_switch(
        &self,
        switch: &AlterInPlaceCatalogSwitch,
    ) -> MetaResult<()> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let mut node = load_staging_node(&txn, switch.shadow_job_id, switch.staging_fragment)
            .await?
            .ok_or_else(|| {
                MetaError::from(anyhow::anyhow!(
                    "fragment {} is not a fragment of the shadow job {}",
                    switch.staging_fragment,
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
                    "the staging fragment {} is not a materialize fragment",
                    switch.staging_fragment
                )));
            }
        }
        store_staging_node(&txn, switch.staging_fragment, &node).await?;
        txn.commit().await?;
        Ok(())
    }

    /// Rolls back a switch-over: removes its intent, the catalog keeps the old shape. Returns
    /// false, with nothing changed, when there is no intent (already resolved).
    pub async fn abort_alter_in_place_switch(
        &self,
        shadow_job_id: JobId,
        staging_fragment: FragmentId,
    ) -> MetaResult<bool> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let Some(mut node) = load_staging_node(&txn, shadow_job_id, staging_fragment).await? else {
            return Ok(false);
        };
        match node.node_body.as_mut() {
            Some(PbNodeBody::Materialize(m)) if m.alter_in_place_switch_intent.is_some() => {
                m.alter_in_place_switch_intent = None;
            }
            _ => return Ok(false),
        }
        store_staging_node(&txn, staging_fragment, &node).await?;
        txn.commit().await?;
        Ok(true)
    }

    /// Rolls back, during a recovery, a switch-over found in progress: removes its intent and
    /// marks its shadow job as `Initial`, in one transaction, so that the cleaning of dirty jobs
    /// that follows in the same recovery drops it, with its tables in Hummock, before the
    /// recovery loads the catalog. The rollback loses what the shadow had caught up anyway, and
    /// a leftover shadow would block the next alteration of the view.
    ///
    /// A shadow job that other objects depend on is kept (the switch-over refuses such a shadow,
    /// so this does not happen unless they were created after the intent).
    async fn roll_back_alter_in_place_switch_in_recovery(
        &self,
        shadow_job_id: JobId,
        staging_fragment: FragmentId,
    ) -> MetaResult<()> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let Some(mut node) = load_staging_node(&txn, shadow_job_id, staging_fragment).await? else {
            return Ok(());
        };
        match node.node_body.as_mut() {
            Some(PbNodeBody::Materialize(m)) if m.alter_in_place_switch_intent.is_some() => {
                m.alter_in_place_switch_intent = None;
            }
            _ => return Ok(()),
        }
        store_staging_node(&txn, staging_fragment, &node).await?;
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
        txn.commit().await?;
        Ok(())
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
                });
            }
        }
        Ok(result)
    }

    /// Resolves, during a recovery, the switch-overs in progress in one database or in all: each
    /// is rolled forward or back according to [`alter_in_place_switch_outcome`]. Must run before
    /// the recovery loads the catalog, while no epoch of the database can be committed.
    pub async fn resolve_alter_in_place_switches(
        &self,
        hummock_manager: &HummockManager,
        database_id: Option<DatabaseId>,
    ) -> MetaResult<()> {
        for switch in self.list_alter_in_place_switches(database_id).await? {
            let view_table = switch.view_job_id.as_mv_table_id();
            let staging_table = switch.shadow_job_id.as_mv_table_id();
            let (view_epoch, staging_epoch) = hummock_manager
                .on_current_version(|version| {
                    let info = version.state_table_info.info();
                    (
                        info.get(&view_table).map(|i| i.committed_epoch),
                        info.get(&staging_table).map(|i| i.committed_epoch),
                    )
                })
                .await;
            let outcome = alter_in_place_switch_outcome(view_epoch, staging_epoch)?;
            tracing::warn!(
                ?switch,
                ?view_epoch,
                ?staging_epoch,
                ?outcome,
                "resolve the switch-over of an in-place alteration interrupted by a recovery"
            );
            match outcome {
                AlterInPlaceSwitchOutcome::RollForward => {
                    commit_alter_in_place_switch(
                        self,
                        hummock_manager,
                        switch.shadow_job_id,
                        switch.staging_fragment,
                    )
                    .await?;
                }
                AlterInPlaceSwitchOutcome::RollBack => {
                    self.roll_back_alter_in_place_switch_in_recovery(
                        switch.shadow_job_id,
                        switch.staging_fragment,
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }

    /// The fragments reachable from `fragment_id` (included) through the fragment edges,
    /// across jobs, with their job, node and job status: the fragments that receive the diff
    /// of a switch-over.
    pub async fn alter_in_place_downstream_fragments(
        &self,
        fragment_id: FragmentId,
    ) -> MetaResult<Vec<(FragmentId, JobId, PbStreamNode, JobStatus)>> {
        let inner = self.inner.read().await;
        let mut visited = HashSet::from([fragment_id]);
        let mut queue = vec![fragment_id];
        let mut result = vec![];
        while let Some(fragment_id) = queue.pop() {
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
            result.push((fragment_id, job_id, node.to_protobuf(), status));
            let downstreams: Vec<FragmentId> = FragmentRelation::find()
                .select_only()
                .column(fragment_relation::Column::TargetFragmentId)
                .filter(fragment_relation::Column::SourceFragmentId.eq(fragment_id))
                .into_tuple()
                .all(&inner.db)
                .await?;
            for downstream in downstreams {
                if visited.insert(downstream) {
                    queue.push(downstream);
                }
            }
        }
        Ok(result)
    }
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
    Table::update(table::ActiveModel {
        table_id: Set(view_job_id.as_mv_table_id()),
        definition: Set(definition),
        ..Default::default()
    })
    .exec(txn)
    .await?;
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
        txn.commit().await?;
        drop(inner);
        let version = self
            .notify_frontend(
                NotificationOperation::Update,
                NotificationInfo::ObjectGroup(PbObjectGroup {
                    objects: vec![object],
                    dependencies: vec![],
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
        let (table, obj) = Table::find_by_id(view_job_id.as_mv_table_id())
            .find_also_related(Object)
            .one(&inner.db)
            .await?
            .ok_or_else(|| MetaError::catalog_id_not_found("table", view_job_id))?;
        let job = streaming_job::Entity::find_by_id(table.job_id())
            .one(&inner.db)
            .await?;
        drop(inner);
        let object = PbObject {
            object_info: Some(PbObjectInfo::Table(
                ObjectModel(table, obj.unwrap(), job).into(),
            )),
        };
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

/// Commits the catalog of a switch-over whose epoch opened by the first barrier is committed in
/// Hummock, then unregisters the dropped tables. Returns `None` when the switch-over was already
/// resolved.
pub async fn commit_alter_in_place_switch(
    catalog: &CatalogController,
    hummock_manager: &HummockManager,
    shadow_job_id: JobId,
    staging_fragment: FragmentId,
) -> MetaResult<Option<NotificationVersion>> {
    let Some((version, dropped_table_ids)) = catalog
        .finish_alter_in_place_switch(shadow_job_id, staging_fragment)
        .await?
    else {
        return Ok(None);
    };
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

    #[test]
    fn test_switch_outcome() {
        use AlterInPlaceSwitchOutcome::*;
        // Nothing committed since the first barrier, or only the epoch it closes.
        assert_eq!(
            alter_in_place_switch_outcome(Some(7), Some(7)).unwrap(),
            RollBack
        );
        // The epoch it opens is committed: the staging table lags behind.
        assert_eq!(
            alter_in_place_switch_outcome(Some(8), Some(7)).unwrap(),
            RollForward
        );
        assert_eq!(
            alter_in_place_switch_outcome(Some(42), Some(7)).unwrap(),
            RollForward
        );
        // Impossible states are errors, never a guess.
        assert!(alter_in_place_switch_outcome(Some(6), Some(7)).is_err());
        assert!(alter_in_place_switch_outcome(None, Some(7)).is_err());
        assert!(alter_in_place_switch_outcome(Some(7), None).is_err());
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
            staging_fragment: FragmentId::from(24),
            dropped_table_ids: vec![TableId::from(12), TableId::from(20)],
            producer_fragment: FragmentId::from(22),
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
            view_update: rebuilt.then(|| PbAlterInPlaceViewUpdate {
                view: Some(risingwave_pb::catalog::PbView {
                    id: 30.into(),
                    sql: "SELECT 2".to_owned(),
                    ..Default::default()
                }),
                view_dependencies: vec![1, 3],
                unchanged_jobs: vec![],
            }),
        }
    }

    /// The intent persisted before the first barrier describes exactly the catalog commit.
    #[test]
    fn test_intent_round_trip() {
        for rebuilt in [false, true] {
            let switch = switch(rebuilt);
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
