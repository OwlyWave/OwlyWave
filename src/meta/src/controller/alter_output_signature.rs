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

//! Fork: catalog side of an in-place `ALTER MATERIALIZED VIEW ... AS` whose output signature
//! changes (section 8 of `docs/fork/alter-view-in-place.md`).
//!
//! The frontend builds a complete new materialized view under the name
//! `<view>__alter_in_place_shadow`, the same for each materialized view downstream of it (planned
//! on the new views), and a shadow of each of their indexes. Then one catalog transaction ([`CatalogController::commit_alter_in_place_replacement`]) makes each
//! shadow take the place of the object it replaces:
//!
//! - the privileges, the owner and the comments of the replaced object move to its shadow;
//! - the simple views that read the replaced view now depend on the new one (their query names
//!   the view, which keeps its name);
//! - the replaced objects are deleted, then each shadow gets the name of the object it replaces
//!   (and its internal tables the matching names).
//!
//! No barrier takes part in the commit: both jobs run side by side until then, each consistent
//! at every committed epoch. A crash before the commit leaves everything unchanged (the shadows
//! stay, to be dropped); a crash after it leaves the new shape, and the recovery, which loads
//! the catalog, never restarts the deleted jobs. The caller stops their actors afterwards, as
//! for a `DROP`.

use std::collections::{BTreeSet, HashMap, HashSet};

use risingwave_common::id::JobId;
use risingwave_meta_model::object::ObjectType;
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::table::TableType;
use risingwave_meta_model::{
    DatabaseId, FragmentId, JobStatus, ObjectId, SourceId, TableId, UserId, index, object,
    object_dependency, streaming_job, subscription, table, user_privilege,
};
use risingwave_pb::ddl_service::PbBoundCatalogSnapshot;
use risingwave_pb::meta::subscribe_response::{
    Info as NotificationInfo, Operation as NotificationOperation,
};
use risingwave_pb::meta::{PbObject, PbObjectGroup};
use sea_orm::ActiveValue::Set;
use sea_orm::sea_query::Expr;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, PaginatorTrait, QueryFilter,
    QuerySelect, TransactionTrait,
};

use crate::controller::alter_in_place::SHADOW_NAME_SUFFIX;
use crate::controller::alter_in_place_guard::{
    BoundCatalogSubject, check_bound_catalog_snapshot_of,
};
use crate::controller::catalog::{CatalogController, load_object_models};
use crate::controller::utils::{
    PartialObject, build_object_group_for_delete, get_belong_objects_by_ids,
    get_fragments_for_jobs, get_referring_objects, get_referring_objects_cascade,
    list_object_dependencies_by_object_id, list_user_info_by_ids, rename_relation,
    rename_relation_refer,
};
use crate::manager::NotificationVersion;
use crate::{MetaError, MetaResult};

/// What the caller releases once the replaced objects are deleted from the catalog: their
/// actors stop and their state tables are unregistered, as for a `DROP`.
#[derive(Debug, Default)]
pub struct ReplacementRelease {
    pub database_id: DatabaseId,
    pub job_ids: Vec<JobId>,
    pub state_table_ids: Vec<TableId>,
    pub source_fragments: HashMap<SourceId, BTreeSet<FragmentId>>,
    pub fragments: HashSet<FragmentId>,
}

fn refused(reason: impl std::fmt::Display) -> MetaError {
    MetaError::invalid_parameter(format!(
        "cannot replace the materialized view by its new definition: {reason}"
    ))
}

/// The name of the internal table `name` of the job `job_name` once the job is named
/// `new_job_name` (`__internal_<job>_<fragment>_<type>_<id>`), if it has the expected form.
pub fn renamed_internal_table(name: &str, job_name: &str, new_job_name: &str) -> Option<String> {
    let prefix = format!("__internal_{job_name}_");
    let rest = name.strip_prefix(&prefix)?;
    Some(format!("__internal_{new_job_name}_{rest}"))
}

/// Copies the comments of the columns of `old` to the columns of `new` with the same name.
pub fn copy_column_comments(
    old: &[risingwave_pb::plan_common::PbColumnCatalog],
    new: &mut [risingwave_pb::plan_common::PbColumnCatalog],
) {
    let comments: HashMap<&str, &Option<String>> = old
        .iter()
        .filter_map(|c| c.column_desc.as_ref())
        .map(|d| (d.name.as_str(), &d.description))
        .collect();
    for column in new {
        if let Some(desc) = column.column_desc.as_mut()
            && let Some(comment) = comments.get(desc.name.as_str())
        {
            desc.description = (*comment).clone();
        }
    }
}

/// One object replaced by its shadow, loaded in the transaction.
struct Replacement {
    old: object::Model,
    new: object::Model,
    old_name: String,
    new_name: String,
}

async fn relation_name(
    txn: &DatabaseTransaction,
    obj: &object::Model,
) -> MetaResult<Option<String>> {
    Ok(match obj.obj_type {
        ObjectType::Table => Table::find_by_id(obj.oid.as_table_id())
            .one(txn)
            .await?
            .map(|t| t.name),
        ObjectType::Index => Index::find_by_id(obj.oid.as_index_id())
            .one(txn)
            .await?
            .map(|i| i.name),
        _ => None,
    })
}

async fn job_status(txn: &DatabaseTransaction, oid: ObjectId) -> MetaResult<Option<JobStatus>> {
    Ok(StreamingJob::find_by_id(oid.as_job_id())
        .select_only()
        .column(streaming_job::Column::JobStatus)
        .into_tuple()
        .one(txn)
        .await?)
}

/// Loads and checks one pair: same kind (materialized view or index), same schema, the new one
/// named after the old one, both jobs created.
async fn load_replacement(
    txn: &DatabaseTransaction,
    old_id: ObjectId,
    new_id: ObjectId,
) -> MetaResult<Replacement> {
    let load = |oid: ObjectId| async move {
        Object::find_by_id(oid)
            .one(txn)
            .await?
            .ok_or_else(|| refused(format!("object {oid} not found")))
    };
    let old = load(old_id).await?;
    let new = load(new_id).await?;
    if old.obj_type != new.obj_type {
        return Err(refused(format!(
            "objects {old_id} and {new_id} are not of the same kind"
        )));
    }
    match old.obj_type {
        ObjectType::Table => {
            for oid in [old_id, new_id] {
                let table_type: Option<TableType> = Table::find_by_id(oid.as_table_id())
                    .select_only()
                    .column(table::Column::TableType)
                    .into_tuple()
                    .one(txn)
                    .await?;
                if table_type != Some(TableType::MaterializedView) {
                    return Err(refused(format!("object {oid} is not a materialized view")));
                }
            }
        }
        ObjectType::Index => {}
        other => {
            return Err(refused(format!(
                "object {old_id} is a {}: only materialized views and indexes are replaced",
                other.as_str()
            )));
        }
    }
    let (Some(old_name), Some(new_name)) = (
        relation_name(txn, &old).await?,
        relation_name(txn, &new).await?,
    ) else {
        return Err(refused(format!("objects {old_id} or {new_id} not found")));
    };
    if new_name != format!("{old_name}{SHADOW_NAME_SUFFIX}")
        || old.schema_id != new.schema_id
        || old.database_id != new.database_id
    {
        return Err(refused(format!(
            "\"{new_name}\" is not the shadow of \"{old_name}\""
        )));
    }
    for (oid, name) in [(old_id, &old_name), (new_id, &new_name)] {
        if job_status(txn, oid).await? != Some(JobStatus::Created) {
            return Err(refused(format!("\"{name}\" is not created")));
        }
    }
    Ok(Replacement {
        old,
        new,
        old_name,
        new_name,
    })
}

impl CatalogController {
    /// Replaces each object of `replacements` (old, new) by its shadow in one transaction, then
    /// notifies the frontends: the altered view, the materialized views downstream of it and
    /// their indexes switch together. Refused, with nothing changed, if an object is not what the
    /// frontend planned, or if anything but a simple view or a replaced object reads a replaced
    /// object, directly or through simple views. The returned version is the one of a catalog notification.
    ///
    /// For tests (`error_after_catalog_commit`), `notification_delay` sends the notifications
    /// that long after the commit, in the background, as a frontend that lost its connection to
    /// the meta service would see them; the returned version is then not to be waited for.
    pub async fn commit_alter_in_place_replacement(
        &self,
        replacements: &[(ObjectId, ObjectId)],
        bound_catalogs: &HashMap<ObjectId, PbBoundCatalogSnapshot>,
        notification_delay: Option<std::time::Duration>,
    ) -> MetaResult<(ReplacementRelease, NotificationVersion)> {
        let mut inner = self.inner.write().await;
        let txn = inner.db.begin().await?;

        let mut pairs = Vec::with_capacity(replacements.len());
        for &(old_id, new_id) in replacements {
            pairs.push(load_replacement(&txn, old_id, new_id).await?);
        }
        let olds: HashSet<ObjectId> = pairs.iter().map(|p| p.old.oid).collect();
        let news: HashSet<ObjectId> = pairs.iter().map(|p| p.new.oid).collect();
        if olds.len() != pairs.len() || news.len() != pairs.len() || !olds.is_disjoint(&news) {
            return Err(refused("an object is replaced twice"));
        }
        let Some(database_id) = pairs.first().and_then(|p| p.old.database_id) else {
            return Err(refused("nothing to replace"));
        };
        // Each shadow was planned against the catalog of the frontend, checked at its creation;
        // checked again in this transaction, for what changed while the shadows were built,
        // before anything is replaced (the shadows read the objects they replace).
        for pair in &pairs {
            let Some(snapshot) = bound_catalogs.get(&pair.new.oid) else {
                continue;
            };
            let read: HashSet<ObjectId> = ObjectDependency::find()
                .select_only()
                .column(object_dependency::Column::Oid)
                .filter(object_dependency::Column::UsedBy.eq(pair.new.oid))
                .into_tuple::<ObjectId>()
                .all(&txn)
                .await?
                .into_iter()
                .collect();
            check_bound_catalog_snapshot_of(
                &txn,
                &read,
                Some(snapshot),
                BoundCatalogSubject::Alteration(&pair.old_name),
            )
            .await?;
        }

        // Who reads the replaced objects: simple views (kept, retargeted) and the replaced
        // objects themselves only. Nobody reads a shadow but another shadow.
        let mut retargeted_views: Vec<(ObjectId, ObjectId, ObjectId)> = vec![];
        for pair in &pairs {
            for reader in get_referring_objects(pair.old.oid, &txn).await? {
                if olds.contains(&reader.oid) || news.contains(&reader.oid) {
                    continue;
                }
                if reader.obj_type == ObjectType::View {
                    retargeted_views.push((reader.oid, pair.old.oid, pair.new.oid));
                    continue;
                }
                return Err(refused(format!(
                    "\"{}\" is read by the {} {}, which would have to be replaced too: not \
                     supported yet",
                    pair.old_name,
                    reader.obj_type.as_str(),
                    reader.oid
                )));
            }
            for reader in get_referring_objects(pair.new.oid, &txn).await? {
                if !news.contains(&reader.oid) {
                    return Err(refused(format!(
                        "the shadow \"{}\" is read by the {} {}",
                        pair.new_name,
                        reader.obj_type.as_str(),
                        reader.oid
                    )));
                }
            }
            let indexes: Vec<ObjectId> = Index::find()
                .select_only()
                .column(index::Column::IndexId)
                .filter(index::Column::PrimaryTableId.eq(pair.old.oid))
                .into_tuple()
                .all(&txn)
                .await?;
            if let Some(index) = indexes.iter().find(|i| !olds.contains(*i)) {
                return Err(refused(format!(
                    "the index {index} of \"{}\" has no shadow",
                    pair.old_name
                )));
            }
            let subscriptions = Subscription::find()
                .filter(subscription::Column::DependentTableId.eq(pair.old.oid))
                .count(&txn)
                .await?;
            if subscriptions != 0 {
                return Err(refused(format!(
                    "\"{}\" has a subscription, whose change log would change schema",
                    pair.old_name
                )));
            }
        }

        // A job that reads a replaced view through simple views reads it after the switch by
        // name, through the views that stay: it must be replaced too. (The binder records the
        // tables read through a view as dependencies, so this only guards the frontend's walk.)
        for &(view, _, _) in &retargeted_views {
            for reader in get_referring_objects_cascade(view, &txn).await? {
                if reader.obj_type != ObjectType::View
                    && !olds.contains(&reader.oid)
                    && !news.contains(&reader.oid)
                {
                    return Err(refused(format!(
                        "the {} {} reads a replaced view through the view {view}, and is not \
                         replaced",
                        reader.obj_type.as_str(),
                        reader.oid
                    )));
                }
            }
        }

        // Privileges: those of the replaced object move to its shadow, which loses its own.
        let all_ids: Vec<ObjectId> = olds.iter().chain(news.iter()).copied().collect();
        let updated_user_ids: Vec<UserId> = UserPrivilege::find()
            .select_only()
            .distinct()
            .column(user_privilege::Column::UserId)
            .filter(user_privilege::Column::Oid.is_in(all_ids))
            .into_tuple()
            .all(&txn)
            .await?;
        for pair in &pairs {
            UserPrivilege::delete_many()
                .filter(user_privilege::Column::Oid.eq(pair.new.oid))
                .exec(&txn)
                .await?;
            UserPrivilege::update_many()
                .col_expr(user_privilege::Column::Oid, Expr::value(pair.new.oid))
                .filter(user_privilege::Column::Oid.eq(pair.old.oid))
                .exec(&txn)
                .await?;
        }

        // Owner (of the shadow and of everything that belongs to it) and comments.
        for pair in &pairs {
            let mut owned: Vec<ObjectId> = get_belong_objects_by_ids(&txn, [pair.new.oid])
                .await?
                .into_iter()
                .map(|o| o.oid)
                .collect();
            owned.push(pair.new.oid);
            Object::update_many()
                .col_expr(object::Column::OwnerId, Expr::value(pair.old.owner_id))
                .filter(object::Column::Oid.is_in(owned))
                .exec(&txn)
                .await?;
            // The table of a materialized view, or of an index, has the id of its object.
            let old_table = Table::find_by_id(pair.old.oid.as_table_id())
                .one(&txn)
                .await?;
            let new_table = Table::find_by_id(pair.new.oid.as_table_id())
                .one(&txn)
                .await?;
            if let (Some(old_table), Some(new_table)) = (old_table, new_table) {
                let mut columns = new_table.columns.to_protobuf();
                copy_column_comments(&old_table.columns.to_protobuf(), &mut columns);
                table::ActiveModel {
                    table_id: Set(new_table.table_id),
                    description: Set(old_table.description.clone()),
                    columns: Set(columns.into()),
                    ..Default::default()
                }
                .update(&txn)
                .await?;
            }
        }

        // What the caller releases, read before the deletion cascades.
        let old_objects: Vec<object::Model> = pairs.iter().map(|p| p.old.clone()).collect();
        let belonging = get_belong_objects_by_ids(&txn, olds.iter().copied()).await?;
        let mut removed_objects = old_objects.clone();
        removed_objects.extend(belonging);
        let removed_catalog_models = load_object_models(&txn, &removed_objects).await?;
        let removed_ids: Vec<ObjectId> = removed_objects.iter().map(|o| o.oid).collect();
        let state_table_ids: Vec<TableId> = removed_objects
            .iter()
            .filter(|o| o.obj_type == ObjectType::Table || o.obj_type == ObjectType::Index)
            .map(|o| o.oid.as_table_id())
            .collect();
        let job_ids: Vec<JobId> = StreamingJob::find()
            .select_only()
            .column(streaming_job::Column::JobId)
            .filter(streaming_job::Column::JobId.is_in(removed_ids))
            .into_tuple()
            .all(&txn)
            .await?;
        let (source_fragments, _sink_fragments, fragments) =
            get_fragments_for_jobs(&txn, job_ids.clone()).await?;

        // Each shadow takes the name of the object it replaces (names are unique by check, not
        // by constraint, so the replaced objects may still exist here). The definitions of the
        // shadows of the indexes name the shadow of the view: they now name the view. This runs
        // before the simple views are retargeted, so that their definitions are not rewritten.
        for pair in &pairs {
            rename_relation(&txn, pair.new.obj_type, pair.new.oid, &pair.old_name).await?;
        }
        for pair in &pairs {
            if pair.new.obj_type == ObjectType::Table {
                rename_relation_refer(
                    &txn,
                    ObjectType::Table,
                    pair.new.oid,
                    &pair.old_name,
                    &pair.new_name,
                )
                .await?;
            }
            let internal_tables = Table::find()
                .filter(table::Column::BelongsToJobId.eq(pair.new.oid.as_job_id()))
                .filter(table::Column::TableType.eq(TableType::Internal))
                .all(&txn)
                .await?;
            for internal in internal_tables {
                if let Some(name) =
                    renamed_internal_table(&internal.name, &pair.new_name, &pair.old_name)
                {
                    table::ActiveModel {
                        table_id: Set(internal.table_id),
                        name: Set(name),
                        ..Default::default()
                    }
                    .update(&txn)
                    .await?;
                }
            }
        }

        // The simple views that read a replaced view read its shadow now.
        let mut view_ids = HashSet::new();
        for &(view, old, new) in &retargeted_views {
            object_dependency::Entity::update_many()
                .col_expr(object_dependency::Column::Oid, Expr::value(new))
                .filter(object_dependency::Column::Oid.eq(old))
                .filter(object_dependency::Column::UsedBy.eq(view))
                .exec(&txn)
                .await?;
            view_ids.insert(view);
        }
        // The replaced objects go last: the self foreign key cascades to their internal
        // tables, fragments, remaining dependencies (the retargeted ones are kept) and
        // privileges.
        Object::delete_many()
            .filter(object::Column::Oid.is_in(olds.iter().copied()))
            .exec(&txn)
            .await?;

        let mut dependencies = vec![];
        for view in &view_ids {
            dependencies.extend(list_object_dependencies_by_object_id(&txn, *view).await?);
        }

        // The new state of the shadows, their internal tables and the retargeted views.
        let mut updated_objects: Vec<object::Model> = Object::find()
            .filter(object::Column::Oid.is_in(news.iter().copied()))
            .all(&txn)
            .await?;
        updated_objects.extend(get_belong_objects_by_ids(&txn, news.iter().copied()).await?);
        updated_objects.extend(
            Object::find()
                .filter(object::Column::Oid.is_in(view_ids.iter().copied()))
                .all(&txn)
                .await?,
        );
        let mut updated_infos = load_object_models(&txn, &updated_objects).await?;
        for view in View::find()
            .find_also_related(Object)
            .filter(
                risingwave_meta_model::view::Column::ViewId
                    .is_in(view_ids.iter().map(|v| v.as_view_id())),
            )
            .all(&txn)
            .await?
        {
            let (view, obj) = view;
            updated_infos.push(risingwave_pb::meta::object::PbObjectInfo::View(
                crate::controller::ObjectModel(view, obj.unwrap(), None).into(),
            ));
        }
        let user_infos = list_user_info_by_ids(updated_user_ids, &txn).await?;

        txn.commit().await?;

        inner
            .dropped_tables
            .extend(
                removed_catalog_models
                    .into_iter()
                    .filter_map(|info| match info {
                        risingwave_pb::meta::object::PbObjectInfo::Table(t) => Some((t.id, t)),
                        _ => None,
                    }),
            );
        drop(inner);

        let env = self.env.clone();
        let notify = async move {
            let notification_manager = env.notification_manager();
            // Deletions first: a frontend never sees two relations with the same name.
            notification_manager
                .notify_frontend(
                    NotificationOperation::Delete,
                    build_object_group_for_delete(
                        removed_objects
                            .into_iter()
                            .map(PartialObject::from)
                            .collect(),
                    ),
                )
                .await;
            for info in user_infos {
                notification_manager
                    .notify_frontend(NotificationOperation::Update, NotificationInfo::User(info))
                    .await;
            }
            notification_manager
                .notify_frontend(
                    NotificationOperation::Update,
                    NotificationInfo::ObjectGroup(PbObjectGroup {
                        objects: updated_infos
                            .into_iter()
                            .map(|info| PbObject {
                                object_info: Some(info),
                            })
                            .collect(),
                        dependencies,
                    }),
                )
                .await
        };
        let version = match notification_delay {
            None => notify.await,
            Some(delay) => {
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    notify.await;
                });
                crate::manager::IGNORED_NOTIFICATION_VERSION
            }
        };

        Ok((
            ReplacementRelease {
                database_id,
                job_ids,
                state_table_ids,
                source_fragments,
                fragments,
            },
            version,
        ))
    }
}

#[cfg(test)]
mod tests {
    use risingwave_pb::plan_common::{PbColumnCatalog, PbColumnDesc};

    use super::*;

    #[test]
    fn test_renamed_internal_table() {
        assert_eq!(
            renamed_internal_table(
                "__internal_mv__alter_in_place_shadow_12_hashaggstate_34",
                "mv__alter_in_place_shadow",
                "mv"
            )
            .as_deref(),
            Some("__internal_mv_12_hashaggstate_34")
        );
        assert_eq!(
            renamed_internal_table(
                "__internal_other_12_x_34",
                "mv__alter_in_place_shadow",
                "mv"
            ),
            None
        );
    }

    #[test]
    fn test_copy_column_comments() {
        let column = |name: &str, description: Option<&str>| PbColumnCatalog {
            column_desc: Some(PbColumnDesc {
                name: name.to_owned(),
                description: description.map(str::to_owned),
                ..Default::default()
            }),
            ..Default::default()
        };
        let old = vec![column("a", Some("first")), column("b", Some("second"))];
        let mut new = vec![column("b", None), column("c", Some("kept"))];
        copy_column_comments(&old, &mut new);
        assert_eq!(
            new[0].column_desc.as_ref().unwrap().description.as_deref(),
            Some("second")
        );
        assert_eq!(
            new[1].column_desc.as_ref().unwrap().description.as_deref(),
            Some("kept")
        );
    }
}
