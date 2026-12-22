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

//! Fork: catalog side of `ALTER VIEW ... AS` / `CREATE OR REPLACE VIEW` of a simple view with
//! `alter_in_place` (lot 5 of `docs/fork/alter-view-in-place.md`).
//!
//! The new definition of the simple view is committed with the switch-over of the materialized
//! views that read it: it travels in the intent of one of their switch-overs
//! ([`PbAlterInPlaceViewUpdate`]), so that a recovery that rolls the switch-over forward commits
//! it too. When no materialized view changes its plan, it is committed alone
//! ([`CatalogController::alter_in_place_update_views`]).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use risingwave_common::id::JobId;
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::{
    JobStatus, ObjectId, TableId, ViewId, object, object_dependency, streaming_job, table, view,
};
use risingwave_pb::catalog::PbView;
use risingwave_pb::meta::object::PbObjectInfo;
use risingwave_pb::meta::subscribe_response::{
    Info as NotificationInfo, Operation as NotificationOperation,
};
use risingwave_pb::meta::{PbObject, PbObjectDependency, PbObjectGroup};
use risingwave_pb::stream_plan::{PbAlterInPlaceViewColumns, PbAlterInPlaceViewUpdate};
use sea_orm::ActiveValue::Set;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect,
    RelationTrait, TransactionTrait,
};

use crate::controller::ObjectModel;
use crate::controller::alter_view_columns::store_view_columns;
use crate::controller::catalog::CatalogController;
use crate::controller::utils::list_object_dependencies_by_object_id;
use crate::manager::NotificationVersion;
use crate::{MetaError, MetaResult};

/// An object that reads a simple view, as seen by an in-place alteration of the view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlterInPlaceViewDependent {
    /// Another simple view: its query names the view, nothing to replan.
    View(ObjectId),
    /// A materialized view, with the status of its streaming job.
    MaterializedView(JobId, JobStatus),
    /// A sink, with the status of its streaming job.
    Sink(JobId, JobStatus),
    /// Anything else (index, subscription...), with its object type for the message.
    Other(ObjectId, String),
}

async fn job_status<C: ConnectionTrait>(db: &C, job_id: JobId) -> MetaResult<Option<JobStatus>> {
    Ok(StreamingJob::find_by_id(job_id)
        .select_only()
        .column(streaming_job::Column::JobStatus)
        .into_tuple()
        .one(db)
        .await?)
}

/// The catalog of a materialized view or a sink, as notified to the frontends.
pub(super) async fn load_altered_job<C: ConnectionTrait>(
    db: &C,
    job_id: JobId,
) -> MetaResult<PbObject> {
    let job = StreamingJob::find_by_id(job_id).one(db).await?;
    let sink = Sink::find_by_id(job_id.as_sink_id())
        .find_also_related(Object)
        .one(db)
        .await?;
    let object_info = if let Some((sink, obj)) = sink {
        PbObjectInfo::Sink(ObjectModel(sink, obj.unwrap(), job).into())
    } else {
        let (table, obj) = Table::find_by_id(job_id.as_mv_table_id())
            .find_also_related(Object)
            .one(db)
            .await?
            .ok_or_else(|| MetaError::catalog_id_not_found("table", job_id))?;
        PbObjectInfo::Table(ObjectModel(table, obj.unwrap(), job).into())
    };
    Ok(PbObject {
        object_info: Some(object_info),
    })
}

/// Keeps a simple view registered as altered in place; unregisters it when dropped.
pub struct ViewAlteredInPlaceGuard {
    views: Arc<parking_lot::Mutex<HashSet<ViewId>>>,
    view_id: ViewId,
}

impl Drop for ViewAlteredInPlaceGuard {
    fn drop(&mut self) {
        self.views.lock().remove(&self.view_id);
    }
}

/// Replaces the objects that `used_by` depends on. `excluded` is never recorded.
pub(super) async fn replace_dependencies_in_txn(
    txn: &DatabaseTransaction,
    used_by: ObjectId,
    dependencies: impl IntoIterator<Item = ObjectId>,
    excluded: &HashSet<ObjectId>,
) -> MetaResult<()> {
    ObjectDependency::delete_many()
        .filter(object_dependency::Column::UsedBy.eq(used_by))
        .exec(txn)
        .await?;
    let mut seen = HashSet::new();
    let dependencies: Vec<_> = dependencies
        .into_iter()
        .filter(|oid| *oid != used_by && !excluded.contains(oid) && seen.insert(*oid))
        .map(|oid| object_dependency::ActiveModel {
            oid: Set(oid),
            used_by: Set(used_by),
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

/// What a committed view update notifies to the frontends.
#[derive(Default)]
pub(super) struct ViewUpdateNotification {
    pub objects: Vec<PbObject>,
    pub dependencies: Vec<PbObjectDependency>,
}

/// Applies the catalog changes of an `ALTER VIEW` in `txn`: the new query, columns and
/// dependencies of the simple view, if any, the new columns of the simple views that read the
/// altered ones, and the new definition and dependencies of the materialized views whose plan
/// does not change. `excluded` (shadow jobs about to be dropped) is never recorded as a
/// dependency.
pub(super) async fn apply_view_update_in_txn(
    txn: &DatabaseTransaction,
    update: &PbAlterInPlaceViewUpdate,
    excluded: &HashSet<ObjectId>,
) -> MetaResult<ViewUpdateNotification> {
    let mut notification = ViewUpdateNotification::default();
    let mut changed_views = vec![];
    if let Some(new_view) = &update.view {
        let view_id: ViewId = new_view.id;
        let view_oid = view_id.as_object_id();
        let res = View::update(view::ActiveModel {
            view_id: Set(view_id),
            definition: Set(new_view.sql.clone()),
            columns: Set(new_view.columns.clone().into()),
            ..Default::default()
        })
        .exec(txn)
        .await;
        if let Err(e) = res {
            return Err(MetaError::from(anyhow::anyhow!(
                "cannot update the view {view_id}: {e}"
            )));
        }
        replace_dependencies_in_txn(
            txn,
            view_oid,
            update.view_dependencies.iter().copied().map(ObjectId::from),
            excluded,
        )
        .await?;
        notification
            .dependencies
            .extend(list_object_dependencies_by_object_id(txn, view_oid).await?);
        changed_views.push(view_id);
    }
    changed_views.extend(store_view_columns(txn, &update.dependent_views).await?);
    for view_id in changed_views {
        let (view, obj) = View::find_by_id(view_id)
            .find_also_related(Object)
            .one(txn)
            .await?
            .ok_or_else(|| MetaError::catalog_id_not_found("view", view_id))?;
        notification.objects.push(PbObject {
            object_info: Some(PbObjectInfo::View(
                ObjectModel(view, obj.unwrap(), None).into(),
            )),
        });
    }

    for unchanged in &update.unchanged_jobs {
        let job_id = JobId::from(unchanged.job_id);
        let job_oid = job_id.as_object_id();
        replace_dependencies_in_txn(
            txn,
            job_oid,
            unchanged.dependencies.iter().copied().map(ObjectId::from),
            excluded,
        )
        .await?;
        notification
            .dependencies
            .extend(list_object_dependencies_by_object_id(txn, job_oid).await?);
        if let Some(definition) = &unchanged.definition {
            Table::update(table::ActiveModel {
                table_id: Set(job_id.as_mv_table_id()),
                definition: Set(definition.clone()),
                ..Default::default()
            })
            .exec(txn)
            .await?;
        }
        notification
            .objects
            .push(load_altered_job(txn, job_id).await?);
    }
    Ok(notification)
}

/// A materialized view, or a sink, of an in-place alteration whose plan does not change.
#[derive(Debug, Clone)]
pub struct AlterInPlaceUnchangedJob {
    pub job_id: JobId,
    /// `None`: unchanged.
    pub definition: Option<String>,
    pub dependencies: HashSet<ObjectId>,
}

/// The catalog changes, besides those of the switch-overs, of an alteration of `views` (with the
/// objects their new query reads), as carried by a switch-over intent. `dependent_views` are the
/// new columns of the simple views that read them.
pub fn alter_in_place_view_updates(
    views: Vec<(PbView, HashSet<ObjectId>)>,
    unchanged_jobs: Vec<AlterInPlaceUnchangedJob>,
    dependent_views: Vec<PbAlterInPlaceViewColumns>,
) -> Vec<PbAlterInPlaceViewUpdate> {
    let sorted = |ids: &HashSet<ObjectId>| {
        let mut ids: Vec<u32> = ids.iter().map(|id| id.as_raw_id()).collect();
        ids.sort_unstable();
        ids
    };
    let mut updates: Vec<_> = views
        .into_iter()
        .map(|(view, dependencies)| PbAlterInPlaceViewUpdate {
            view: Some(view),
            view_dependencies: sorted(&dependencies),
            unchanged_jobs: vec![],
            dependent_views: vec![],
        })
        .collect();
    if !dependent_views.is_empty() {
        if updates.is_empty() {
            updates.push(PbAlterInPlaceViewUpdate::default());
        }
        updates[0].dependent_views = dependent_views;
    }
    if !unchanged_jobs.is_empty() {
        if updates.is_empty() {
            updates.push(PbAlterInPlaceViewUpdate::default());
        }
        updates[0].unchanged_jobs = unchanged_jobs
            .into_iter()
            .map(
                |job| risingwave_pb::stream_plan::alter_in_place_view_update::PbDependencyUpdate {
                    job_id: job.job_id.as_raw_id(),
                    dependencies: sorted(&job.dependencies),
                    definition: job.definition,
                },
            )
            .collect();
    }
    updates
}

impl CatalogController {
    /// Registers the simple view `view_id` as altered in place until the guard is dropped. Call
    /// it before reading the readers of the view: a streaming job that reads it is either
    /// created before (and seen as a reader) or refused by
    /// [`Self::check_no_view_altered_in_place`]. Both take `inner`, which makes them exclusive.
    pub async fn alter_in_place_register_view(
        &self,
        view_id: ViewId,
    ) -> MetaResult<ViewAlteredInPlaceGuard> {
        let _inner = self.inner.read().await;
        if !self.views_altered_in_place.lock().insert(view_id) {
            return Err(MetaError::permission_denied(format!(
                "the view {view_id} is already being altered in place"
            )));
        }
        Ok(ViewAlteredInPlaceGuard {
            views: self.views_altered_in_place.clone(),
            view_id,
        })
    }

    /// Refuses the creation of a streaming job or of a simple view that reads (`dependencies`) a simple view being
    /// altered in place. Called with `inner` locked for writing, in the transaction that records
    /// the object.
    pub(crate) fn check_no_view_altered_in_place(
        &self,
        dependencies: &HashSet<ObjectId>,
    ) -> MetaResult<()> {
        let views = self.views_altered_in_place.lock();
        if let Some(view_id) = views
            .iter()
            .find(|view_id| dependencies.contains(&view_id.as_object_id()))
        {
            return Err(MetaError::permission_denied(format!(
                "the view {view_id} that the new object reads is being altered in place (ALTER VIEW \
                 with alter_in_place): retry once the alteration is finished"
            )));
        }
        Ok(())
    }

    /// The simple view `view_id`.
    pub async fn alter_in_place_get_view(&self, view_id: ViewId) -> MetaResult<PbView> {
        let inner = self.inner.read().await;
        let (view, obj) = View::find_by_id(view_id)
            .find_also_related(Object)
            .one(&inner.db)
            .await?
            .ok_or_else(|| MetaError::catalog_id_not_found("view", view_id))?;
        Ok(ObjectModel(view, obj.unwrap(), None).into())
    }

    /// The objects that read the simple view `view_id` (its direct dependents). A materialized
    /// view that reads it through other simple views depends on it directly too: binding a view
    /// records every view it goes through.
    pub async fn alter_in_place_view_dependents(
        &self,
        view_id: ViewId,
    ) -> MetaResult<Vec<AlterInPlaceViewDependent>> {
        let inner = self.inner.read().await;
        let used_by: Vec<(ObjectId, object::ObjectType)> = ObjectDependency::find()
            .select_only()
            .column(object_dependency::Column::UsedBy)
            .column(object::Column::ObjType)
            .join(
                sea_orm::JoinType::InnerJoin,
                object_dependency::Relation::Object1.def(),
            )
            .filter(object_dependency::Column::Oid.eq(view_id.as_object_id()))
            .into_tuple()
            .all(&inner.db)
            .await?;
        let mut result = vec![];
        for (oid, obj_type) in used_by {
            let dependent = match obj_type {
                object::ObjectType::View => AlterInPlaceViewDependent::View(oid),
                object::ObjectType::Table => {
                    let table_type: Option<table::TableType> =
                        Table::find_by_id(TableId::from(oid.as_raw_id()))
                            .select_only()
                            .column(table::Column::TableType)
                            .into_tuple()
                            .one(&inner.db)
                            .await?;
                    let status = job_status(&inner.db, oid.as_job_id()).await?;
                    match (table_type, status) {
                        (Some(table::TableType::MaterializedView), Some(status)) => {
                            AlterInPlaceViewDependent::MaterializedView(oid.as_job_id(), status)
                        }
                        (table_type, _) => {
                            AlterInPlaceViewDependent::Other(oid, format!("{table_type:?}"))
                        }
                    }
                }
                object::ObjectType::Sink => match job_status(&inner.db, oid.as_job_id()).await? {
                    Some(status) => AlterInPlaceViewDependent::Sink(oid.as_job_id(), status),
                    None => AlterInPlaceViewDependent::Other(oid, "Sink".to_owned()),
                },
                other => AlterInPlaceViewDependent::Other(oid, format!("{other:?}")),
            };
            result.push(dependent);
        }
        Ok(result)
    }

    /// The objects that each object reads directly.
    pub async fn alter_in_place_object_dependencies(
        &self,
    ) -> MetaResult<HashMap<ObjectId, Vec<ObjectId>>> {
        let inner = self.inner.read().await;
        let edges: Vec<(ObjectId, ObjectId)> = ObjectDependency::find()
            .select_only()
            .columns([
                object_dependency::Column::UsedBy,
                object_dependency::Column::Oid,
            ])
            .into_tuple()
            .all(&inner.db)
            .await?;
        let mut reads: HashMap<ObjectId, Vec<ObjectId>> = HashMap::new();
        for (used_by, oid) in edges {
            reads.entry(used_by).or_default().push(oid);
        }
        Ok(reads)
    }

    /// Commits, in one transaction, the catalog changes of an alteration that switches no
    /// materialized view (none reads the altered views, or none changes its plan), and notifies
    /// the frontends.
    pub async fn alter_in_place_update_views(
        &self,
        updates: &[PbAlterInPlaceViewUpdate],
    ) -> MetaResult<NotificationVersion> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let mut group = PbObjectGroup::default();
        for update in updates {
            let notification = apply_view_update_in_txn(&txn, update, &HashSet::new()).await?;
            group.objects.extend(notification.objects);
            group.dependencies.extend(notification.dependencies);
        }
        txn.commit().await?;
        drop(inner);
        Ok(self
            .notify_frontend(
                NotificationOperation::Update,
                NotificationInfo::ObjectGroup(group),
            )
            .await)
    }
}
