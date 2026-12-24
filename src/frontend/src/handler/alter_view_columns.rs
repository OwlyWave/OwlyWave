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

//! Simple views and materialized views whose definition takes in every column of what it reads
//! (`SELECT *`), when an in-place alteration changes these columns (sections 8 and 10 of
//! `docs/fork/alter-view-in-place.md`).
//!
//! A simple view with a `SELECT *` keeps its query: its stored columns are those the query gives
//! on the relations it reads. They are fixed when the view is created, and computed again here
//! when an alteration changes the columns of one of these relations ([`refreshed_view`]); the meta
//! service stores them with the alteration. A view whose select list names its columns, or that
//! was created with a list of column names, is not refreshed: the alteration is refused if it
//! would change its columns.
//!
//! The same views follow a table or a source whose columns change (`ALTER TABLE`, `ALTER SOURCE`,
//! schema changes of a CDC table), with or without `alter_in_place`: [`views_following_table`],
//! [`views_following_source`]. The materialized views already created on them do not change. Here
//! a view created with a list of column names follows too: each name stays with its column.
//!
//! A materialized view may also depend on the whole list of the columns it reads without
//! reading them all in its plan. [`compare_reader_plans`] tells whether the plan in place of such
//! a reader still is the plan of its definition.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use itertools::Itertools;
use risingwave_common::catalog::{ColumnCatalog, Field, SYS_CATALOG_START_ID, TableId};
use risingwave_common::id::{ObjectId, SecretId, SourceId};
use risingwave_common::session_config::SearchPath;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_pb::catalog::PbView;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_pb::stream_plan::{
    PbAlterInPlaceViewColumns, PbDependentViewColumns, PbStreamFragmentGraph, PbStreamNode,
};
use risingwave_sqlparser::ast::{Query, SelectItem, SetExpr, Statement};
use thiserror_ext::AsReport;

use crate::TableCatalog;
use crate::binder::Binder;
use crate::catalog::ViewId;
use crate::catalog::source_catalog::SourceCatalog;
use crate::catalog::view_catalog::{ViewCatalog, view_columns_to_prost};
use crate::error::Result;
use crate::session::SessionImpl;

/// The catalogs that the binder resolves instead of those in place, for an alteration.
#[derive(Debug, Clone, Default)]
pub(super) struct CatalogOverrides {
    pub tables: HashMap<TableId, Arc<TableCatalog>>,
    pub sources: HashMap<SourceId, SourceCatalog>,
    pub views: HashMap<ViewId, ViewCatalog>,
}

/// Makes the binder of the session resolve [`CatalogOverrides`] until dropped.
pub(super) struct CatalogOverrideGuard<'a>(&'a SessionImpl);

impl<'a> CatalogOverrideGuard<'a> {
    pub fn new(session: &'a SessionImpl, overrides: &CatalogOverrides) -> Self {
        session.set_table_overrides(overrides.tables.clone());
        session.set_source_overrides(overrides.sources.clone());
        session.set_view_definition_overrides(overrides.views.clone());
        Self(session)
    }
}

impl Drop for CatalogOverrideGuard<'_> {
    fn drop(&mut self) {
        self.0.set_table_overrides(HashMap::new());
        self.0.set_source_overrides(HashMap::new());
        self.0.set_view_definition_overrides(HashMap::new());
    }
}

/// Whether the select list of `body` has a star, in any branch of its set operations.
pub(super) fn select_list_has_star(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(select) => select.projection.iter().any(|item| {
            matches!(
                item,
                SelectItem::Wildcard(_)
                    | SelectItem::QualifiedWildcard(..)
                    | SelectItem::ExprQualifiedWildcard(..)
            )
        }),
        SetExpr::Query(query) => select_list_has_star(&query.body),
        SetExpr::SetOperation { left, right, .. } => {
            select_list_has_star(left) || select_list_has_star(right)
        }
        SetExpr::Values(_) => false,
    }
}

/// On whose behalf the query of a simple view is bound again.
#[derive(Clone, Copy)]
enum BindViewAs<'a> {
    /// The user and the search path of the session, for a statement that alters views.
    Session,
    /// Without checking privileges, with this search path: the view follows a table or a source
    /// whose owner may not have the right to read the view, nor its search path.
    System(&'a SearchPath),
}

/// What the query of a simple view gives.
struct BoundViewQuery {
    columns: Vec<Field>,
    /// The relations it reads, system relations included.
    relations: HashSet<ObjectId>,
    secrets: HashSet<SecretId>,
}

impl BoundViewQuery {
    /// The objects that a view created with this query depends on.
    fn dependencies(&self) -> HashSet<ObjectId> {
        let relations = self.relations.iter().copied();
        relations
            .filter(|oid| !is_system(*oid))
            .chain(self.secrets.iter().map(|id| id.as_object_id()))
            .collect()
    }
}

fn bind_view_query(
    session: &SessionImpl,
    query: &Query,
    bind_as: BindViewAs<'_>,
) -> Result<BoundViewQuery> {
    let mut binder = match bind_as {
        BindViewAs::Session => Binder::new_for_batch(session),
        BindViewAs::System(path) => Binder::new_for_system(session).with_search_path(path.clone()),
    };
    let bound = binder.bind_query(query)?;
    Ok(BoundViewQuery {
        columns: bound.schema().fields().to_vec(),
        relations: binder.included_relations().clone(),
        secrets: binder.included_secrets().clone(),
    })
}

/// The objects that `object` reads according to the catalog (`reads`), with what the simple
/// views among them read.
fn reads_through_views(
    object: ObjectId,
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
    is_simple_view: impl Fn(ObjectId) -> bool,
) -> HashSet<ObjectId> {
    let mut found = HashSet::new();
    let mut queue = vec![object];
    while let Some(oid) = queue.pop() {
        for &read in reads.get(&oid).into_iter().flatten() {
            if found.insert(read) && is_simple_view(read) {
                queue.push(read);
            }
        }
    }
    found
}

pub(super) fn describe_columns(fields: &[Field]) -> String {
    fields
        .iter()
        .map(|f| format!("{} {}", f.name, f.data_type))
        .join(", ")
}

/// A simple view that the statement gives a new query, as it is while the definitions that read
/// it are checked: its columns in place, but not its query, which the binder skips.
pub(super) fn opaque_view(view: &ViewCatalog) -> ViewCatalog {
    ViewCatalog {
        sql: String::new(),
        ..view.clone()
    }
}

fn opaque_views(altered: &[&ViewCatalog]) -> HashMap<ViewId, ViewCatalog> {
    altered
        .iter()
        .map(|view| (view.id, opaque_view(view)))
        .collect()
}

/// The refusal of an alteration because the definition of `name`, that reads `altered`, is not
/// redefined by the statement and would read `now` instead of `before` in this session.
pub(super) fn other_relations_message(
    name: &str,
    altered: &str,
    now: &BTreeSet<ObjectId>,
    before: &BTreeSet<ObjectId>,
) -> String {
    format!(
        "the definition of \"{name}\", downstream of \"{altered}\", resolves to other relations in \
         this session than when it was created (objects {now:?} instead of {before:?}); set the \
         search path it was created with, then retry"
    )
}

/// `relations` without the indexes that the optimizer chose to read one of the others with: a job
/// depends on them as on what its definition names, but which one it reads, if any, depends on the
/// indexes that exist when it is planned. `indexed_table` gives the table of an index, and `None`
/// for any other relation.
pub(super) fn without_chosen_indexes(
    relations: &BTreeSet<ObjectId>,
    indexed_table: impl Fn(ObjectId) -> Option<ObjectId>,
) -> BTreeSet<ObjectId> {
    relations
        .iter()
        .copied()
        .filter(|oid| !indexed_table(*oid).is_some_and(|table| relations.contains(&table)))
        .collect()
}

/// Checks that the query of the job `job_id` (`kind` and `name` for the messages), a materialized
/// view or a sink, reads the same relations in this session as when it was created: another search path could resolve its names to other objects. The simple
/// views `altered`, that the statement gives a new query, and what they read are left out: they
/// may change. `reads` is what each object reads according to the catalog. The error is why the
/// alteration must be refused.
pub(super) fn check_same_relations(
    session: &SessionImpl,
    kind: &str,
    name: &str,
    job_id: ObjectId,
    query: &Query,
    altered: &[&ViewCatalog],
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
) -> std::result::Result<(), String> {
    let now = {
        let _guard = CatalogOverrideGuard::new(
            session,
            &CatalogOverrides {
                views: opaque_views(altered),
                ..Default::default()
            },
        );
        let mut binder = Binder::new_for_stream(session);
        binder.bind_query(query).map_err(|e| {
            format!(
                "the {kind} \"{name}\" that reads the view cannot be planned again in this \
                 session: {}",
                e.as_report()
            )
        })?;
        binder.included_relations().clone()
    };
    let reader = session.env().catalog_reader().read_guard();
    let db_name = session.database();
    let is_view = |oid: ObjectId| reader.get_view_by_id(&db_name, oid.as_raw_id()).is_ok();
    let recorded = reads.get(&job_id).cloned().unwrap_or_default();
    let of_altered: HashSet<ObjectId> = altered
        .iter()
        .flat_map(|view| reads_through_views(view.id.as_object_id(), reads, is_view))
        .collect();
    // The dependencies of a materialized view also have functions, secrets and connections.
    let is_relation = |oid: ObjectId| {
        is_view(oid)
            || reader
                .get_any_table_by_id(TableId::from(oid.as_raw_id()))
                .is_ok()
    };
    let indexed_table = |oid: ObjectId| {
        let index = reader.get_index_by_id(&db_name, oid.as_raw_id()).ok()?;
        Some(index.primary_table.id.as_object_id())
    };
    match changed_relations(&now, &recorded, &of_altered, is_relation, indexed_table) {
        None => Ok(()),
        Some((now, before)) => Err(other_relations_message(
            name,
            &altered.iter().map(|view| &view.name).join("\", \""),
            &now,
            &before,
        )),
    }
}

/// What a definition reads `now` and what it read according to `recorded`, or `None` if they are
/// the same relations. The recorded relations also have those read through the altered view
/// (`of_altered`), whose query is not bound: they are not missing. Nor are the indexes that the
/// optimizer chose (`indexed_table` gives the table of an index): binding does not find them.
fn changed_relations(
    now: &HashSet<ObjectId>,
    recorded: &HashSet<ObjectId>,
    of_altered: &HashSet<ObjectId>,
    is_relation: impl Fn(ObjectId) -> bool,
    indexed_table: impl Fn(ObjectId) -> Option<ObjectId>,
) -> Option<(BTreeSet<ObjectId>, BTreeSet<ObjectId>)> {
    let chosen_index =
        |oid: ObjectId| indexed_table(oid).is_some_and(|table| recorded.contains(&table));
    let before: BTreeSet<ObjectId> = recorded
        .iter()
        .copied()
        .filter(|oid| {
            now.contains(oid)
                || (!of_altered.contains(oid) && is_relation(*oid) && !chosen_index(*oid))
        })
        .collect();
    let now: BTreeSet<ObjectId> = now.iter().copied().filter(|oid| !is_system(*oid)).collect();
    (now != before).then_some((now, before))
}

fn is_system(oid: ObjectId) -> bool {
    oid.as_raw_id() >= SYS_CATALOG_START_ID as u32
}

/// The simple view `view` with the columns its query gives once the binder resolves
/// `overrides`, or `None` if they do not change. `reads` is what each object reads. The error is
/// why the columns cannot change, or why the query no longer binds. `altered` are the simple
/// views that the statement gives a new query: their query in place does not matter.
pub(super) fn refreshed_view(
    session: &SessionImpl,
    view: &ViewCatalog,
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
    overrides: &CatalogOverrides,
    altered: &[&ViewCatalog],
) -> std::result::Result<Option<ViewCatalog>, String> {
    rebind_view(
        session,
        view,
        reads,
        overrides,
        altered,
        BindViewAs::Session,
    )
    .map(|r| r.refreshed)
}

/// A simple view whose query was bound again.
pub(super) struct ReboundView {
    /// The view with its new columns, or `None` if they do not change.
    pub refreshed: Option<ViewCatalog>,
    /// The objects it depends on.
    pub dependencies: HashSet<ObjectId>,
}

/// As [`refreshed_view`], for a view that reads one of the simple views `altered`, that the
/// statement gives a new query: what the view depends on changes too, since a view depends on
/// everything it reads through other views.
pub(super) fn rebound_reader_of_view(
    session: &SessionImpl,
    view: &ViewCatalog,
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
    overrides: &CatalogOverrides,
    altered: &[&ViewCatalog],
) -> std::result::Result<ReboundView, String> {
    rebind_view(
        session,
        view,
        reads,
        overrides,
        altered,
        BindViewAs::Session,
    )
}

fn rebind_view(
    session: &SessionImpl,
    view: &ViewCatalog,
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
    overrides: &CatalogOverrides,
    altered: &[&ViewCatalog],
    bind_as: BindViewAs<'_>,
) -> std::result::Result<ReboundView, String> {
    let Statement::Query(query) = view.sql_ast().map_err(|e| e.to_string())? else {
        return Err("its definition is not a query".to_owned());
    };
    let (in_place, relations) = {
        let _guard = CatalogOverrideGuard::new(
            session,
            &CatalogOverrides {
                views: opaque_views(altered),
                ..Default::default()
            },
        );
        let bound = bind_view_query(session, &query, bind_as).map_err(|e| e.to_string())?;
        (bound.columns, bound.relations)
    };
    // The query is bound in this session: another search path could resolve its names to other
    // relations.
    let recorded = {
        let reader = session.env().catalog_reader().read_guard();
        let db_name = session.database();
        reads_through_views(view.id.as_object_id(), reads, |oid| {
            reader.get_view_by_id(&db_name, oid.as_raw_id()).is_ok()
        })
    };
    if relations
        .iter()
        .any(|oid| !is_system(*oid) && !recorded.contains(oid))
    {
        return Err(
            "its query resolves to other relations in this session than when it was created; set \
             the search path it was created with, then retry"
                .to_owned(),
        );
    }
    let new = {
        let _guard = CatalogOverrideGuard::new(session, overrides);
        bind_view_query(session, &query, bind_as).map_err(|e| e.to_string())?
    };
    let dependencies = new.dependencies();
    let new = new.columns;
    if same_columns(&new, &in_place)
        && itertools::equal(types(&new), types(&view.columns))
        && view.given_names_fit(&new)
    {
        return Ok(ReboundView {
            refreshed: None,
            dependencies,
        });
    }
    let change = format!(
        "its columns would be ({}) instead of ({})",
        describe_columns(&new),
        describe_columns(&view.columns)
    );
    if !select_list_has_star(&query.body) {
        return Err(change);
    }
    let has_given_names = !view.query_column_names.is_empty()
        || (!same_columns(&in_place, &view.columns) && !is_out_of_date(&view.columns, &in_place));
    // Only the change of a table or a source: an in-place alteration that would change the columns
    // of such a view is refused.
    if has_given_names && matches!(bind_as, BindViewAs::System(_)) {
        let columns = columns_with_given_names(view, &in_place, &new)?;
        return Ok(ReboundView {
            refreshed: Some(ViewCatalog {
                columns,
                query_column_names: new.into_iter().map(|f| f.name).collect(),
                ..view.clone()
            }),
            dependencies,
        });
    }
    if has_given_names {
        return Err(format!(
            "{change}, and it was created with a list of column names, which only fits the columns \
             in place"
        ));
    }
    Ok(ReboundView {
        refreshed: Some(ViewCatalog {
            columns: new,
            ..view.clone()
        }),
        dependencies,
    })
}

/// The columns of the simple view `view`, created with a list of column names, once its query gives
/// `new` instead of `in_place`: each name of the list stays with the column it was given to, and
/// goes away with it; a column that the list does not have keeps the name that the query gives it.
/// The error is why it cannot be told which column has which name.
fn columns_with_given_names(
    view: &ViewCatalog,
    in_place: &[Field],
    new: &[Field],
) -> std::result::Result<Vec<Field>, String> {
    let names = |fields: &[Field]| fields.iter().map(|f| f.name.clone()).collect_vec();
    // A view created before the names of its query were recorded: they are those of its columns in
    // place, as long as these are the ones it was created with.
    let named = if !view.query_column_names.is_empty() {
        view.query_column_names.clone()
    } else if itertools::equal(types(in_place), types(&view.columns)) {
        names(in_place)
    } else {
        return Err(
            "it was created with a list of column names, and the columns that it reads changed \
             before the fork recorded which one each name stands for; create it again"
                .to_owned(),
        );
    };
    let in_place = names(in_place);
    let mut columns = vec![];
    let mut added = vec![];
    // How many columns of each name were met: a join may give several of the same name.
    let mut met: HashMap<&str, usize> = HashMap::new();
    for column in new {
        let name = column.name.as_str();
        let before = named.iter().positions(|n| n == name).collect_vec();
        if before.is_empty() {
            added.push(name);
            columns.push(column.clone());
            continue;
        }
        let nth = met.entry(name).or_default();
        let position = before.get(*nth).copied();
        *nth += 1;
        let several = before.len() > 1 || new.iter().filter(|f| f.name == name).count() > 1;
        // With several columns of this name, their order only tells them apart if none came or went.
        let told_apart = !several
            || (in_place == named && before.len() == new.iter().filter(|f| f.name == name).count());
        let Some(position) = position.filter(|_| told_apart) else {
            return Err(format!(
                "it was created with a list of column names, and its query gives several columns \
                 \"{name}\", that cannot be told apart"
            ));
        };
        columns.push(Field::with_name(
            column.data_type.clone(),
            view.columns[position].name.clone(),
        ));
    }
    if let Some(name) = added
        .into_iter()
        .find(|name| columns.iter().filter(|c| c.name == *name).count() > 1)
    {
        return Err(format!(
            "it was created with a list of column names, and it would have several columns \
             \"{name}\""
        ));
    }
    Ok(columns)
}

/// Whether the columns `stored` of a simple view with a `SELECT *` are those that its query gave
/// before columns were added to, or removed from, what it reads: older versions did not store the
/// change. A list of column names given at the creation of the view does not look like this.
fn is_out_of_date(stored: &[Field], in_place: &[Field]) -> bool {
    let is_part_of = |part: &[Field], all: &[Field]| {
        let mut all = all.iter();
        part.iter()
            .all(|p| all.any(|a| a.name == p.name && a.data_type == p.data_type))
    };
    stored.len() != in_place.len() && (is_part_of(stored, in_place) || is_part_of(in_place, stored))
}

/// Sorts simple views so that each comes after those it reads. `None` if they read each other.
pub(super) fn sort_views_by_reads(
    mut pending: Vec<Arc<ViewCatalog>>,
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
) -> Option<Vec<Arc<ViewCatalog>>> {
    let mut sorted = vec![];
    while !pending.is_empty() {
        let ids: HashSet<ObjectId> = pending.iter().map(|v| v.id.as_object_id()).collect();
        let (ready, blocked): (Vec<_>, Vec<_>) = pending.into_iter().partition(|v| {
            reads
                .get(&v.id.as_object_id())
                .is_none_or(|read| read.is_disjoint(&ids))
        });
        if ready.is_empty() {
            return None;
        }
        sorted.extend(ready);
        pending = blocked;
    }
    Some(sorted)
}

/// The simple views that read a table or a source whose columns change with a statement.
#[derive(Default)]
pub struct ViewsFollowingRelation {
    /// For the meta service, which stores their new columns with the change. `None` if the
    /// visible columns do not change.
    pub changes: Option<PbDependentViewColumns>,
    /// Why each view that cannot follow may no longer be readable.
    pub not_refreshed: Vec<String>,
}

impl ViewsFollowingRelation {
    /// Tells the user, once the statement succeeded, which views did not follow.
    pub fn notify_user(&self, session: &SessionImpl) {
        for message in &self.not_refreshed {
            session.notice_to_user(message);
        }
    }
}

/// The simple views that follow the change of the columns of the table `old` to those of `new`.
pub fn views_following_table(
    session: &SessionImpl,
    old: &TableCatalog,
    new: &TableCatalog,
) -> ViewsFollowingRelation {
    let mut table = old.clone();
    table.columns = new.columns.clone();
    views_following_relation(
        session,
        old.id.as_object_id(),
        [&old.columns, &new.columns],
        CatalogOverrides {
            tables: HashMap::from([(old.id, Arc::new(table))]),
            ..Default::default()
        },
    )
}

/// The simple views that follow the change of the columns of a source, `old` before, to `new`.
pub fn views_following_source(
    session: &SessionImpl,
    old: &[ColumnCatalog],
    new: &SourceCatalog,
) -> ViewsFollowingRelation {
    views_following_relation(
        session,
        new.id.as_object_id(),
        [old, &new.columns],
        CatalogOverrides {
            sources: HashMap::from([(new.id, new.clone())]),
            ..Default::default()
        },
    )
}

/// Binds again each simple view that reads `relation`, directly or through other simple views,
/// once the binder resolves `overrides`, which has the relation with its new columns. A view that
/// cannot follow keeps its columns: the change of the relation is not refused for it, as before.
fn views_following_relation(
    session: &SessionImpl,
    relation: ObjectId,
    [old_columns, new_columns]: [&[ColumnCatalog]; 2],
    mut overrides: CatalogOverrides,
) -> ViewsFollowingRelation {
    let visible = |columns: &[ColumnCatalog]| -> Vec<Field> {
        let columns = columns.iter().filter(|c| !c.is_hidden);
        columns.map(|c| Field::from(&c.column_desc)).collect()
    };
    if same_columns(&visible(old_columns), &visible(new_columns)) {
        return Default::default();
    }
    let session_path = session.config().search_path();
    // The views with, for each, the search paths to try: the one of the session, then the
    // schemas of the view and of what it reads.
    let (views, reads, paths) = {
        let reader = session.env().catalog_reader().read_guard();
        let mut reads: HashMap<ObjectId, HashSet<ObjectId>> = HashMap::new();
        for dependency in reader.iter_object_dependencies() {
            reads
                .entry(dependency.object_id)
                .or_default()
                .insert(dependency.referenced_object_id);
        }
        let schemas = match reader.iter_schemas(&session.database()) {
            Ok(schemas) => schemas.collect_vec(),
            Err(_) => vec![],
        };
        let is_view = |oid: ObjectId| {
            let id = ViewId::new(oid.as_raw_id());
            schemas.iter().any(|s| s.get_view_by_id(id).is_some())
        };
        let mut views = vec![];
        let mut paths: HashMap<ViewId, SearchPath> = HashMap::new();
        for schema in &schemas {
            for view in schema.iter_view() {
                let read = reads_through_views(view.id.as_object_id(), &reads, is_view);
                if view.is_system_view() || !read.contains(&relation) {
                    continue;
                }
                let schemas_read = schemas.iter().filter(|s| {
                    read.iter().any(|oid| {
                        let id = oid.as_raw_id();
                        s.get_table_by_id(TableId::new(id)).is_some()
                            || s.get_source_by_id(SourceId::new(id)).is_some()
                            || s.get_view_by_id(ViewId::new(id)).is_some()
                    })
                });
                let path = std::iter::once(schema.name())
                    .chain(schemas_read.map(|s| s.name()))
                    .unique()
                    .join(", ");
                paths.insert(view.id, path.parse().expect("infallible"));
                views.push(view.clone());
            }
        }
        (views, reads, paths)
    };
    let mut changes = vec![];
    let mut not_refreshed = vec![];
    let mut failed: HashSet<ObjectId> = HashSet::new();
    // The views never read each other: the binder could not have bound them.
    for view in sort_views_by_reads(views, &reads).unwrap_or_default() {
        let oid = view.id.as_object_id();
        let read_failed = reads
            .get(&oid)
            .is_some_and(|read| !read.is_disjoint(&failed));
        let rebound = if read_failed {
            Err("a view that it reads cannot follow".to_owned())
        } else {
            let rebind = |path: &SearchPath| {
                let bind_as = BindViewAs::System(path);
                rebind_view(session, &view, &reads, &overrides, &[], bind_as)
            };
            rebind(&session_path).or_else(|e| rebind(&paths[&view.id]).map_err(|_| e))
        };
        let refreshed = match rebound {
            Ok(rebound) => rebound.refreshed,
            Err(e) => {
                tracing::warn!(view = %view.name, error = %e, "the columns of a view cannot follow");
                not_refreshed.push(format!(
                    "the view \"{}\" may no longer be readable, as it cannot follow the change of \
                     the columns: {e}",
                    view.name
                ));
                failed.insert(oid);
                None
            }
        };
        changes.push(view_columns_change(
            &view,
            refreshed.as_ref().unwrap_or(&view),
            &reads,
            &HashSet::new(),
        ));
        if let Some(new) = refreshed {
            overrides.views.insert(view.id, new);
        }
    }
    ViewsFollowingRelation {
        changes: Some(PbDependentViewColumns { views: changes }),
        not_refreshed,
    }
}

/// Whether two lists of columns have the same names and types (the equality of [`Field`] ignores
/// the names).
pub(super) fn same_columns(a: &[Field], b: &[Field]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip_eq_fast(b)
            .all(|(a, b)| a.name == b.name && a.data_type == b.data_type)
}

fn types(fields: &[Field]) -> impl Iterator<Item = &risingwave_common::types::DataType> {
    fields.iter().map(|f| &f.data_type)
}

/// The change of the columns of the simple view `old` to those of `new`, for the meta service.
/// `new_dependencies` are the objects it depends on afterwards, empty if they do not change.
pub(super) fn view_columns_change(
    old: &ViewCatalog,
    new: &ViewCatalog,
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
    new_dependencies: &HashSet<ObjectId>,
) -> PbAlterInPlaceViewColumns {
    let sorted = |ids: &HashSet<ObjectId>| ids.iter().map(|oid| oid.as_raw_id()).sorted().collect();
    PbAlterInPlaceViewColumns {
        view: Some(PbView {
            id: old.id,
            schema_id: old.schema_id,
            database_id: old.database_id,
            name: old.name.clone(),
            owner: old.owner,
            properties: Default::default(),
            sql: old.sql.clone(),
            columns: view_columns_to_prost(&new.columns, &new.query_column_names),
            created_at_epoch: None,
            created_at_cluster_version: None,
        }),
        old_columns: view_columns_to_prost(&old.columns, &old.query_column_names),
        new_query: None,
        dependencies: reads
            .get(&old.id.as_object_id())
            .map(sorted)
            .unwrap_or_default(),
        new_dependencies: sorted(new_dependencies),
    }
}

/// Clears what differs between two plans of the same definition without changing what they
/// compute: the names, the ids of the operators, and the catalog of the table `table_id` in its
/// scans, which refer to its columns by id.
fn normalize_plan(node: &mut PbStreamNode, table_id: TableId) {
    node.operator_id = Default::default();
    node.identity.clear();
    for field in &mut node.fields {
        field.name.clear();
    }
    let mut scans_table = false;
    if let Some(PbNodeBody::StreamScan(scan)) = node.node_body.as_mut()
        && scan.table_id == table_id
    {
        scan.table_desc = None;
        scan.arrangement_table = None;
        scans_table = true;
    }
    for input in &mut node.input {
        if scans_table && let Some(PbNodeBody::BatchPlan(scan)) = input.node_body.as_mut() {
            scan.table_desc = None;
        }
        normalize_plan(input, table_id);
    }
}

/// Whether two plans of one definition, before and after the columns of the table `table_id`
/// change, compute the same thing from the same columns of this table.
fn same_plan(
    mut before: PbStreamFragmentGraph,
    mut after: PbStreamFragmentGraph,
    table_id: TableId,
) -> bool {
    for graph in [&mut before, &mut after] {
        for fragment in graph.fragments.values_mut() {
            if let Some(node) = fragment.node.as_mut() {
                normalize_plan(node, table_id);
            }
        }
    }
    before == after
}

/// A plan of the definition of a materialized view: its catalog, its graph, what it reads.
pub(super) type ReaderPlan = (TableCatalog, PbStreamFragmentGraph, HashSet<ObjectId>);

/// What the change of the columns of a materialized view does to a reader of it.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ReaderPlanChange {
    /// Its definition gives the same plan on the same columns.
    Same,
    /// Its definition no longer gives the plan in place, for this reason.
    Changed(String),
    /// Its definition cannot be planned in this session, even without the alteration, for this
    /// reason (privileges, search path).
    NotComparable(String),
}

/// Compares the plans of the definition of a reader of the table `table_id`, planned by `plan`
/// in this session before and after the alteration (`overrides`). A definition that names every
/// column it reads gives the same plan; one that takes in every column (`SELECT *`, natural
/// join), directly or through a simple view, may not, even if its output stays the same
/// (`SELECT count(*) FROM (SELECT DISTINCT * FROM v)`). `same_relations` tells whether what a
/// plan reads is what the reader reads according to the catalog.
pub(super) fn compare_reader_plans(
    session: &SessionImpl,
    table_id: TableId,
    overrides: &CatalogOverrides,
    plan: impl Fn() -> Result<ReaderPlan>,
    same_relations: impl Fn(&HashSet<ObjectId>) -> bool,
) -> ReaderPlanChange {
    let (table_before, graph_before, relations) = match plan() {
        Ok(planned) => planned,
        Err(e) => return ReaderPlanChange::NotComparable(e.to_string()),
    };
    if !same_relations(&relations) {
        return ReaderPlanChange::NotComparable(
            "its definition resolves to other relations in this session than when it was created"
                .to_owned(),
        );
    }
    let after = {
        let _guard = CatalogOverrideGuard::new(session, overrides);
        plan()
    };
    let (table_after, graph_after, _) = match after {
        Ok(planned) => planned,
        Err(e) => {
            return ReaderPlanChange::Changed(format!(
                "it cannot be planned again on the new definition: {e}"
            ));
        }
    };
    let columns = |table: &TableCatalog| {
        table
            .columns
            .iter()
            .filter(|c| !c.is_hidden)
            .map(|c| (c.name().to_owned(), c.data_type().clone()))
            .collect_vec()
    };
    if columns(&table_before) != columns(&table_after) {
        return ReaderPlanChange::Changed(
            "its own columns change, as it reads all the columns (SELECT *)".to_owned(),
        );
    }
    if !same_plan(graph_before, graph_after, table_id) {
        return ReaderPlanChange::Changed(
            "its definition gives another plan on the new columns".to_owned(),
        );
    }
    ReaderPlanChange::Same
}

#[cfg(test)]
mod tests {
    use risingwave_pb::stream_plan::stream_fragment_graph::PbStreamFragment;
    use risingwave_pb::stream_plan::{PbBatchPlanNode, PbStreamScanNode};
    use risingwave_sqlparser::parser::Parser;

    use super::*;

    #[test]
    fn test_select_list_has_star() {
        let has_star = |sql: &str| {
            let Statement::Query(query) = Parser::parse_exactly_one(sql).unwrap() else {
                unreachable!()
            };
            select_list_has_star(&query.body)
        };
        for sql in [
            "SELECT * FROM t",
            "SELECT t.* FROM t",
            "SELECT * EXCEPT (a) FROM t",
            "SELECT a + 1, * FROM t",
            "SELECT (s).* FROM t",
            "SELECT a FROM t UNION ALL SELECT * FROM t",
            "(SELECT * FROM t)",
            "WITH c AS (SELECT a FROM t) SELECT * FROM c",
        ] {
            assert!(has_star(sql), "{sql}");
        }
        for sql in [
            "SELECT a, b FROM t",
            "SELECT count(*) FROM t",
            "SELECT a FROM (SELECT * FROM t) s",
            "VALUES (1)",
        ] {
            assert!(!has_star(sql), "{sql}");
        }
    }

    #[test]
    fn test_changed_relations() {
        let set =
            |ids: &[u32]| -> HashSet<ObjectId> { ids.iter().map(|id| (*id).into()).collect() };
        // 1 is the altered view, which read 2; 3 and 4 are read by the definition; 9 is a function;
        // 20 is an index of 2 and 40 of 4, chosen by the optimizer; 50 is an index of 5.
        let changed = |now: &[u32]| {
            changed_relations(
                &set(now),
                &set(&[1, 2, 3, 4, 9, 20, 40]),
                &set(&[2]),
                |oid| oid.as_raw_id() != 9,
                |oid| match oid.as_raw_id() {
                    index @ (20 | 40 | 50) => Some((index / 10).into()),
                    _ => None,
                },
            )
            .map(|(now, before)| {
                let ids = |set: BTreeSet<ObjectId>| -> Vec<u32> {
                    set.into_iter().map(|oid| oid.as_raw_id()).collect()
                };
                (ids(now), ids(before))
            })
        };
        assert_eq!(changed(&[1, 3, 4]), None);
        // It also reads 2 by itself.
        assert_eq!(changed(&[1, 2, 3, 4]), None);
        // Another relation instead of 4, unknown or already read through the altered view.
        assert_eq!(changed(&[1, 3, 5]), Some((vec![1, 3, 5], vec![1, 3, 4])));
        assert_eq!(changed(&[1, 2, 3]), Some((vec![1, 2, 3], vec![1, 2, 3, 4])));
        // An index that the definition names itself.
        assert_eq!(changed(&[1, 3, 4, 40]), None);
        assert_eq!(
            changed(&[1, 3, 4, 50]),
            Some((vec![1, 3, 4, 50], vec![1, 3, 4]))
        );
        // System relations are not recorded.
        assert_eq!(changed(&[1, 3, 4, SYS_CATALOG_START_ID as u32]), None);
    }

    #[test]
    fn test_without_chosen_indexes() {
        let set =
            |ids: &[u32]| -> BTreeSet<ObjectId> { ids.iter().map(|id| (*id).into()).collect() };
        // 10 is an index of 1, 20 of 2.
        let indexed_table = |oid: ObjectId| match oid.as_raw_id() {
            index @ (10 | 20) => Some((index / 10).into()),
            _ => None,
        };
        assert_eq!(
            without_chosen_indexes(&set(&[1, 3, 10]), indexed_table),
            set(&[1, 3])
        );
        // The index of a relation that is not read.
        assert_eq!(
            without_chosen_indexes(&set(&[1, 20]), indexed_table),
            set(&[1, 20])
        );
    }

    #[test]
    fn test_is_out_of_date() {
        use risingwave_common::types::DataType;
        let columns = |names: &[&str]| {
            let names = names.iter();
            names
                .map(|n| Field::new(*n, DataType::Int32))
                .collect::<Vec<_>>()
        };
        let out_of_date =
            |stored: &[&str], now: &[&str]| is_out_of_date(&columns(stored), &columns(now));
        assert!(out_of_date(&["a", "b"], &["a", "b", "c"]));
        assert!(out_of_date(&["a", "b", "c"], &["a", "c"]));
        // Names given at the creation of the view.
        assert!(!out_of_date(&["x", "y"], &["a", "b"]));
        assert!(!out_of_date(&["x", "y"], &["a", "b", "c"]));
        assert!(!out_of_date(&["b", "a"], &["a", "b"]));
        assert!(!out_of_date(&["b", "a"], &["a", "b", "c"]));
    }

    #[test]
    fn test_same_columns() {
        use risingwave_common::types::DataType;
        let columns = |names: [&str; 2]| names.map(|n| Field::new(n, DataType::Int32)).to_vec();
        assert!(same_columns(&columns(["a", "b"]), &columns(["a", "b"])));
        assert!(!same_columns(&columns(["a", "b"]), &columns(["a", "c"])));
        assert!(!same_columns(
            &columns(["a", "b"]),
            &columns(["a", "b"])[..1]
        ));
        assert!(!same_columns(
            &columns(["a", "b"]),
            &[
                Field::new("a", DataType::Int32),
                Field::new("b", DataType::Int64)
            ]
        ));
    }

    /// A scan of the table 7 that reads the columns `ids`, under a projection.
    fn graph(operator_id: u64, ids: &[i32], columns_of_table: usize) -> PbStreamFragmentGraph {
        let desc = risingwave_pb::plan_common::StorageTableDesc {
            columns: vec![Default::default(); columns_of_table],
            ..Default::default()
        };
        let scan = PbStreamNode {
            operator_id: operator_id.into(),
            node_body: Some(PbNodeBody::StreamScan(Box::new(PbStreamScanNode {
                table_id: 7.into(),
                upstream_column_ids: ids.to_vec(),
                table_desc: Some(desc.clone()),
                ..Default::default()
            }))),
            input: vec![PbStreamNode {
                node_body: Some(PbNodeBody::BatchPlan(Box::new(PbBatchPlanNode {
                    table_desc: Some(desc),
                    column_ids: ids.to_vec(),
                }))),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut graph = PbStreamFragmentGraph::default();
        graph.fragments.insert(
            0.into(),
            PbStreamFragment {
                node: Some(PbStreamNode {
                    identity: format!("plan {operator_id}"),
                    input: vec![scan],
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        graph
    }

    #[test]
    fn test_same_plan() {
        // A column added to the table, which the scan does not read.
        assert!(same_plan(
            graph(1, &[1, 2], 2),
            graph(5, &[1, 2], 3),
            7.into()
        ));
        // The scan reads the new column.
        assert!(!same_plan(
            graph(1, &[1, 2], 2),
            graph(5, &[1, 2, 3], 3),
            7.into()
        ));
        // The columns of another table changed.
        assert!(!same_plan(
            graph(1, &[1, 2], 2),
            graph(1, &[1, 2], 3),
            8.into()
        ));
    }

    #[test]
    fn test_reads_through_views() {
        let ids = |v: &[u32]| v.iter().map(|i| ObjectId::new(*i)).collect::<HashSet<_>>();
        // 1 reads the view 100 and the table 2; 100 reads the view 101, which reads 3; 2 reads 4.
        let reads = HashMap::from([
            (ObjectId::new(1), ids(&[100, 2])),
            (ObjectId::new(100), ids(&[101])),
            (ObjectId::new(101), ids(&[3])),
            (ObjectId::new(2), ids(&[4])),
        ]);
        assert_eq!(
            reads_through_views(ObjectId::new(1), &reads, |oid| oid.as_raw_id() >= 100),
            ids(&[100, 101, 2, 3])
        );
    }
}
