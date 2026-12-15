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
//! `docs/fork/alter-view-in-place.md`).

use std::collections::HashSet;

use risingwave_common::id::JobId;
use risingwave_common::util::stream_graph_visitor::visit_stream_node_mut;
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::{
    FragmentId, JobStatus, ObjectId, StreamNode, TableId, UserId, fragment, fragment_relation,
    object, object_dependency, streaming_job, table, user_privilege,
};
use risingwave_pb::meta::object::PbObjectInfo;
use risingwave_pb::meta::subscribe_response::{
    Info as NotificationInfo, Operation as NotificationOperation,
};
use risingwave_pb::meta::{PbObject, PbObjectGroup};
use risingwave_pb::stream_plan::PbStreamNode;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use sea_orm::ActiveValue::Set;
use sea_orm::sea_query::SimpleExpr;
use sea_orm::{
    ColumnTrait, EntityTrait, PaginatorTrait, QueryFilter, QuerySelect, TransactionTrait,
};

use crate::controller::ObjectModel;
use crate::controller::catalog::CatalogController;
use crate::controller::utils::{
    PartialObject, build_object_group_for_delete, insert_fragment_relations, list_user_info_by_ids,
};
use crate::manager::NotificationVersion;
use crate::model::{DownstreamFragmentRelation, FragmentDownstreamRelation};
use crate::{MetaError, MetaResult};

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
    pub high_cut: DownstreamFragmentRelation,
}

impl CatalogController {
    /// Commits the switch-over in one transaction, once both barriers are collected: the view
    /// adopts the recomputed fragments and their tables, the replaced fragments, their tables
    /// and the shadow job are dropped, the consumer reads the producer, and the view gets its
    /// new definition and dependencies.
    pub async fn finish_alter_in_place_switch(
        &self,
        switch: AlterInPlaceCatalogSwitch,
    ) -> MetaResult<NotificationVersion> {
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
            high_cut,
        } = switch;
        let view_table_id = view_job_id.as_mv_table_id();
        let view_oid = view_job_id.as_object_id();
        let shadow_oid = shadow_job_id.as_object_id();

        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;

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
        let relations: FragmentDownstreamRelation =
            [(producer_fragment, vec![high_cut])].into_iter().collect();
        insert_fragment_relations(&txn, &relations).await?;

        // 4. The new definition and dependencies of the view.
        update_definition_in_txn(&txn, view_job_id, definition, dependencies, shadow_oid).await?;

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
        Ok(version)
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
}
