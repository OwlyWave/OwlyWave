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

use std::collections::{HashMap, HashSet};

use risingwave_common::catalog::Field;
use risingwave_meta_model::object::ObjectType;
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::{ObjectId, ViewId, object_dependency, view};
use risingwave_pb::plan_common::PbField;
use risingwave_pb::stream_plan::PbAlterInPlaceViewColumns;
use sea_orm::ActiveValue::{NotSet, Set};
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QuerySelect};

use crate::controller::catalog::CatalogController;
use crate::controller::utils::get_referring_objects;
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
        let Some(in_place) = View::find_by_id(planned.id).one(db).await? else {
            return Err(refused("was dropped"));
        };
        if in_place.definition != planned.sql
            || !same_view_columns(&in_place.columns.to_protobuf(), &change.old_columns)
        {
            return Err(refused("was altered"));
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

/// Stores the new columns of the simple views `changes`, and returns the ids of these views. A
/// view that no longer exists is left out: a recovery that rolls an alteration forward must not
/// fail on it.
pub(super) async fn store_view_columns<C: ConnectionTrait>(
    db: &C,
    changes: &[PbAlterInPlaceViewColumns],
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

impl CatalogController {
    /// Refuses an in-place `ALTER VIEW` that changes the columns of the view unless `changes`
    /// has every simple view that reads it (`dependents`), each as it was when the alteration
    /// was planned. Called under the reschedule lock held until the catalog commit.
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
                "the new query changes the columns of the view, which the view {missing} reads \
                 without being part of the alteration (created meanwhile?)"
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
