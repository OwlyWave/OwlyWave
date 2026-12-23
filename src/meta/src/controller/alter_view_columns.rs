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

//! Fork: the columns of the simple views with a `SELECT *` over a relation altered in place
//! (section 10 of `docs/fork/alter-view-in-place.md`).
//!
//! The query of such a view stays `SELECT *`; its stored columns are those its query gives on the
//! relations it reads. When an in-place alteration changes the columns of one of them, the
//! frontend computes the new columns of each simple view that reads it, directly or through other
//! simple views, and the meta service stores them in the catalog transaction of the alteration.
//! They were computed when the alteration was planned: it is refused if a view changed since.
//!
//! The same goes, with or without `alter_in_place`, for a table or a source whose columns change
//! (`ALTER TABLE`, `ALTER SOURCE`, schema changes of a CDC table), see
//! [`CatalogController::start_relation_columns_change`].

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use risingwave_common::catalog::Field;
use risingwave_meta_model::object::ObjectType;
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::{DatabaseId, ObjectId, ViewId, object, object_dependency, view};
use risingwave_pb::meta::PbObject;
use risingwave_pb::meta::object::PbObjectInfo;
use risingwave_pb::plan_common::PbField;
use risingwave_pb::stream_plan::{PbAlterInPlaceViewColumns, PbDependentViewColumns};
use sea_orm::ActiveValue::{NotSet, Set};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, JoinType, QueryFilter,
    QuerySelect, RelationTrait,
};

use crate::controller::ObjectModel;
use crate::controller::alter_view_in_place::replace_dependencies_in_txn;
use crate::controller::catalog::CatalogController;
use crate::controller::utils::get_referring_objects;
use crate::error::MetaErrorInner;
use crate::{MetaError, MetaResult};

fn view_of(change: &PbAlterInPlaceViewColumns) -> MetaResult<&risingwave_pb::catalog::PbView> {
    change
        .view
        .as_ref()
        .ok_or_else(|| MetaError::invalid_parameter("a change of view columns has no view"))
}

/// Whether two lists of stored columns have the same names and types.
pub fn same_view_columns(left: &[PbField], right: &[PbField]) -> bool {
    left.len() == right.len()
        // The equality of `Field` ignores the names.
        && left
            .iter()
            .map(|f| (&f.name, Field::from(f).data_type))
            .eq(right.iter().map(|f| (&f.name, Field::from(f).data_type)))
}

/// Why the simple view of `change` is not as it was when its new columns were planned, if so:
/// dropped, with another query or other columns, since its new columns were computed from these.
async fn changed_since_planned<C: ConnectionTrait>(
    db: &C,
    change: &PbAlterInPlaceViewColumns,
) -> MetaResult<Option<&'static str>> {
    let planned = view_of(change)?;
    let Some(in_place) = View::find_by_id(planned.id).one(db).await? else {
        return Ok(Some("was dropped"));
    };
    let same = in_place.definition == planned.sql
        && same_view_columns(&in_place.columns.to_protobuf(), &change.old_columns);
    Ok((!same).then_some("was altered"))
}

/// Refuses an alteration that changes the columns of simple views (`changes`) if one of them is
/// not as it was when the alteration was planned: dropped, with another query, other columns, or
/// reading other objects (another alteration replaced one of them), since its new columns were
/// computed from these.
pub(super) async fn check_view_columns_as_planned<C: ConnectionTrait>(
    db: &C,
    changes: &[PbAlterInPlaceViewColumns],
) -> MetaResult<()> {
    for change in changes {
        let planned = view_of(change)?;
        let refused = |what: &str| {
            MetaError::concurrent_ddl(format!(
                "the view \"{}\", whose columns change with this alteration, {what} since the \
                 statement was planned: nothing was changed; retry the statement, which binds \
                 the current catalog",
                planned.name
            ))
        };
        if let Some(what) = changed_since_planned(db, change).await? {
            return Err(refused(what));
        }
        let reads: HashSet<ObjectId> = ObjectDependency::find()
            .select_only()
            .column(object_dependency::Column::Oid)
            .filter(object_dependency::Column::UsedBy.eq(planned.id.as_object_id()))
            .into_tuple::<ObjectId>()
            .all(db)
            .await?
            .into_iter()
            .collect();
        let planned_reads: HashSet<ObjectId> = change
            .dependencies
            .iter()
            .copied()
            .map(ObjectId::from)
            .collect();
        if reads != planned_reads {
            return Err(refused("reads other objects (one of them was replaced)"));
        }
    }
    Ok(())
}

/// Stores the new columns of the simple views `changes`, their new query if they have one, and the
/// objects they depend on if these change: the object that takes the place of each one that is
/// replaced (`replaced_by`), and never one of `excluded`. Returns the ids of these views. A view
/// that no longer exists is left out: a recovery that rolls an alteration forward must not fail
/// on it.
pub(super) async fn store_view_columns(
    db: &DatabaseTransaction,
    changes: &[PbAlterInPlaceViewColumns],
    replaced_by: &HashMap<ObjectId, ObjectId>,
    excluded: &HashSet<ObjectId>,
) -> MetaResult<Vec<ViewId>> {
    let mut stored = vec![];
    for change in changes {
        let view = view_of(change)?;
        if View::find_by_id(view.id).one(db).await?.is_none() {
            continue;
        }
        View::update(view::ActiveModel {
            view_id: Set(view.id),
            columns: Set(view.columns.clone().into()),
            definition: match &change.new_query {
                Some(query) => Set(query.clone()),
                None => NotSet,
            },
            ..Default::default()
        })
        .exec(db)
        .await?;
        // A new query may read nothing.
        if change.new_query.is_some() || !change.new_dependencies.is_empty() {
            let dependencies = change.new_dependencies.iter().map(|id| {
                let oid = ObjectId::from(*id);
                replaced_by.get(&oid).copied().unwrap_or(oid)
            });
            replace_dependencies_in_txn(db, view.id.as_object_id(), dependencies, excluded).await?;
        }
        stored.push(view.id);
    }
    Ok(stored)
}

/// Refuses the replacement of a set (`changes` has simple views with a new query) unless every
/// simple view that reads one of these is in `changes` too: the columns of a missing one,
/// created meanwhile, could be out of date.
pub(super) async fn check_readers_of_altered_views<C: ConnectionTrait>(
    db: &C,
    changes: &[PbAlterInPlaceViewColumns],
) -> MetaResult<()> {
    let mut listed = HashSet::new();
    for change in changes {
        listed.insert(view_of(change)?.id.as_object_id());
    }
    for change in changes.iter().filter(|c| c.new_query.is_some()) {
        let view = view_of(change)?;
        for reader in get_referring_objects(view.id.as_object_id(), db).await? {
            if reader.obj_type == ObjectType::View && !listed.contains(&reader.oid) {
                return Err(MetaError::concurrent_ddl(format!(
                    "the view {} started reading the view \"{}\" since the statement was \
                     planned: nothing was changed; retry the statement, which binds the current \
                     catalog",
                    reader.oid, view.name
                )));
            }
        }
    }
    Ok(())
}

/// The simple views `view_ids`, as notified to the frontends.
pub(super) async fn load_views(
    db: &DatabaseTransaction,
    view_ids: Vec<ViewId>,
) -> MetaResult<Vec<PbObject>> {
    let views = View::find()
        .find_also_related(Object)
        .filter(view::Column::ViewId.is_in(view_ids))
        .all(db)
        .await?;
    Ok(views
        .into_iter()
        .map(|(view, obj)| PbObject {
            object_info: Some(PbObjectInfo::View(
                ObjectModel(view, obj.unwrap(), None).into(),
            )),
        })
        .collect())
}

/// Held by the change of the columns of a table or of a source that simple views read, from the
/// check of these views to its catalog commit.
pub struct RelationColumnsChangeGuard {
    /// Two changes could each compute the columns of a view that reads both relations without
    /// those of the other one: they go one after the other.
    _changes: tokio::sync::OwnedMutexGuard<()>,
    relations: Arc<parking_lot::Mutex<HashSet<ObjectId>>>,
    relation: ObjectId,
}

impl Drop for RelationColumnsChangeGuard {
    fn drop(&mut self) {
        self.relations.lock().remove(&self.relation);
    }
}

impl CatalogController {
    /// Starts the change of the columns of `relation` (a table or a source), with the columns of
    /// the simple views that read it as planned by the frontend. Until the guard is dropped, no
    /// simple view may start reading the relation: it would be created with the former columns.
    ///
    /// Refused ([`MetaError::is_stale_dependent_views`]) if a view was created, dropped or
    /// altered since the planning. Called under the reschedule lock, held until the catalog
    /// commit, which keeps the in-place alterations of views and materialized views out.
    pub async fn start_relation_columns_change(
        &self,
        relation: ObjectId,
        dependent_views: &PbDependentViewColumns,
    ) -> MetaResult<RelationColumnsChangeGuard> {
        let changes = self.relation_columns_change_lock.clone().lock_owned().await;
        let inner = self.inner.read().await;
        self.relations_changing_columns.lock().insert(relation);
        let guard = RelationColumnsChangeGuard {
            _changes: changes,
            relations: self.relations_changing_columns.clone(),
            relation,
        };
        let stale = |name: &str, what: &str| {
            MetaErrorInner::StaleDependentViews(format!(
                "the view \"{name}\" {what} since the statement, which changes the columns that \
                 the view reads, was planned: nothing was changed; retry the statement"
            ))
        };
        let mut planned = HashSet::new();
        for change in &dependent_views.views {
            let view = view_of(change)?;
            planned.insert(view.id);
            if let Some(what) = changed_since_planned(&inner.db, change).await? {
                return Err(stale(&view.name, what).into());
            }
        }
        // The frontend only knows the views of the database of the relation.
        let database_id: Option<DatabaseId> = Object::find_by_id(relation)
            .select_only()
            .column(object::Column::DatabaseId)
            .into_tuple()
            .one(&inner.db)
            .await?
            .flatten();
        let readers: Vec<(ViewId, String)> = View::find()
            .select_only()
            .column(view::Column::ViewId)
            .column(view::Column::Name)
            .join(JoinType::InnerJoin, view::Relation::Object.def())
            .join(
                JoinType::InnerJoin,
                object_dependency::Relation::Object1.def().rev(),
            )
            .filter(object_dependency::Column::Oid.eq(relation))
            .filter(object::Column::DatabaseId.eq(database_id))
            .into_tuple()
            .all(&inner.db)
            .await?;
        if let Some((_, name)) = readers.iter().find(|(id, _)| !planned.contains(id)) {
            return Err(stale(name, "was created").into());
        }
        Ok(guard)
    }

    /// Refuses the creation of a simple view that reads (`dependencies`) a relation whose columns
    /// are changing. Called with `inner` locked for writing, in the transaction that records the
    /// view.
    pub(super) fn check_no_relation_changing_columns(
        &self,
        dependencies: &HashSet<ObjectId>,
    ) -> MetaResult<()> {
        if self
            .relations_changing_columns
            .lock()
            .is_disjoint(dependencies)
        {
            return Ok(());
        }
        Err(MetaError::permission_denied(
            "the columns of a table or a source that the new view reads are being changed: retry \
             once the change is finished",
        ))
    }

    /// Refuses an in-place `ALTER VIEW` unless `changes` has every simple view that reads the
    /// view (`dependents`), each as it was when the alteration was planned. Called under the reschedule lock held until the catalog commit.
    pub(crate) async fn check_dependent_view_columns(
        &self,
        dependents: &HashSet<ViewId>,
        changes: &[PbAlterInPlaceViewColumns],
    ) -> MetaResult<()> {
        let mut listed = HashMap::new();
        for change in changes {
            listed.insert(view_of(change)?.id, change);
        }
        if let Some(missing) = dependents.iter().find(|id| !listed.contains_key(*id)) {
            return Err(MetaError::invalid_parameter(format!(
                "the view {missing} reads the altered view without being part of the alteration \
                 (created meanwhile?)"
            )));
        }
        let inner = self.inner.read().await;
        check_view_columns_as_planned(&inner.db, changes).await
    }
}

#[cfg(test)]
mod tests {
    use risingwave_common::types::DataType;

    use super::*;

    #[test]
    fn test_same_view_columns() {
        let columns = |names: &[&str], data_type: DataType| {
            names
                .iter()
                .map(|name| Field::new(*name, data_type.clone()).to_prost())
                .collect::<Vec<_>>()
        };
        let ab = columns(&["a", "b"], DataType::Int32);
        assert!(same_view_columns(&ab, &ab.clone()));
        assert!(!same_view_columns(
            &ab,
            &columns(&["a", "c"], DataType::Int32)
        ));
        assert!(!same_view_columns(
            &ab,
            &columns(&["a", "b"], DataType::Int64)
        ));
        assert!(!same_view_columns(&ab, &columns(&["a"], DataType::Int32)));
    }
}
