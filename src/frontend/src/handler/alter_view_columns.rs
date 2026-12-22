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
//! A materialized view may also depend on the whole list of the columns it reads without
//! reading them all in its plan. [`compare_reader_plans`] tells whether the plan in place of such
//! a reader still is the plan of its definition.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use itertools::Itertools;
use risingwave_common::catalog::{Field, SYS_CATALOG_START_ID, TableId};
use risingwave_common::id::ObjectId;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_pb::catalog::PbView;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_pb::stream_plan::{PbAlterInPlaceViewColumns, PbStreamFragmentGraph, PbStreamNode};
use risingwave_sqlparser::ast::{Query, SelectItem, SetExpr, Statement};
use thiserror_ext::AsReport;

use crate::TableCatalog;
use crate::binder::Binder;
use crate::catalog::ViewId;
use crate::catalog::view_catalog::ViewCatalog;
use crate::error::Result;
use crate::session::SessionImpl;

/// The catalogs that the binder resolves instead of those in place, for an alteration.
#[derive(Debug, Clone, Default)]
pub(super) struct CatalogOverrides {
    pub tables: HashMap<TableId, Arc<TableCatalog>>,
    pub views: HashMap<ViewId, ViewCatalog>,
}

/// Makes the binder of the session resolve [`CatalogOverrides`] until dropped.
pub(super) struct CatalogOverrideGuard<'a>(&'a SessionImpl);

impl<'a> CatalogOverrideGuard<'a> {
    pub fn new(session: &'a SessionImpl, overrides: &CatalogOverrides) -> Self {
        session.set_table_overrides(overrides.tables.clone());
        session.set_view_definition_overrides(overrides.views.clone());
        Self(session)
    }
}

impl Drop for CatalogOverrideGuard<'_> {
    fn drop(&mut self) {
        self.0.set_table_overrides(HashMap::new());
        self.0.set_view_definition_overrides(HashMap::new());
    }
}

/// Whether the select list of `body` has a star, in any branch of its set operations.
fn select_list_has_star(body: &SetExpr) -> bool {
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

/// The columns of `query` and the relations it reads, bound as the query of a simple view.
fn bind_view_query(
    session: &SessionImpl,
    query: &Query,
) -> Result<(Vec<Field>, HashSet<ObjectId>)> {
    let mut binder = Binder::new_for_batch(session);
    let bound = binder.bind_query(query)?;
    Ok((
        bound.schema().fields().to_vec(),
        binder.included_relations().clone(),
    ))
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

/// Checks that the query of the materialized view `mv` reads the same relations in this session as
/// when it was created: another search path could resolve its names to other objects. The simple
/// views `altered`, that the statement gives a new query, and what they read are left out: they
/// may change. `reads` is what each object reads according to the catalog. The error is why the
/// alteration must be refused.
pub(super) fn check_same_relations(
    session: &SessionImpl,
    mv: &TableCatalog,
    query: &Query,
    altered: &[&ViewCatalog],
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
) -> std::result::Result<(), String> {
    let now = {
        let _guard = CatalogOverrideGuard::new(
            session,
            &CatalogOverrides {
                tables: HashMap::new(),
                views: opaque_views(altered),
            },
        );
        let mut binder = Binder::new_for_stream(session);
        binder.bind_query(query).map_err(|e| {
            format!(
                "the materialized view \"{}\" that reads the view cannot be planned again in this \
                 session: {}",
                mv.name,
                e.as_report()
            )
        })?;
        binder.included_relations().clone()
    };
    let reader = session.env().catalog_reader().read_guard();
    let db_name = session.database();
    let is_view = |oid: ObjectId| reader.get_view_by_id(&db_name, oid.as_raw_id()).is_ok();
    let recorded = reads
        .get(&mv.id.as_object_id())
        .cloned()
        .unwrap_or_default();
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
    match changed_relations(&now, &recorded, &of_altered, is_relation) {
        None => Ok(()),
        Some((now, before)) => Err(other_relations_message(
            &mv.name,
            &altered.iter().map(|view| &view.name).join("\", \""),
            &now,
            &before,
        )),
    }
}

/// What a definition reads `now` and what it read according to `recorded`, or `None` if they are
/// the same relations. The recorded relations also have those read through the altered view
/// (`of_altered`), whose query is not bound: they are not missing.
fn changed_relations(
    now: &HashSet<ObjectId>,
    recorded: &HashSet<ObjectId>,
    of_altered: &HashSet<ObjectId>,
    is_relation: impl Fn(ObjectId) -> bool,
) -> Option<(BTreeSet<ObjectId>, BTreeSet<ObjectId>)> {
    let before: BTreeSet<ObjectId> = recorded
        .iter()
        .copied()
        .filter(|oid| now.contains(oid) || (!of_altered.contains(oid) && is_relation(*oid)))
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
    let Statement::Query(query) = view.sql_ast().map_err(|e| e.to_string())? else {
        return Err("its definition is not a query".to_owned());
    };
    let (in_place, relations) = {
        let _guard = CatalogOverrideGuard::new(
            session,
            &CatalogOverrides {
                tables: HashMap::new(),
                views: opaque_views(altered),
            },
        );
        bind_view_query(session, &query).map_err(|e| e.to_string())?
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
        bind_view_query(session, &query)
            .map_err(|e| e.to_string())?
            .0
    };
    if same_columns(&new, &in_place) && itertools::equal(types(&new), types(&view.columns)) {
        return Ok(None);
    }
    let change = format!(
        "its columns would be ({}) instead of ({})",
        describe_columns(&new),
        describe_columns(&view.columns)
    );
    if !select_list_has_star(&query.body) {
        return Err(change);
    }
    if !same_columns(&in_place, &view.columns) {
        return Err(format!(
            "{change}, and it was created with a list of column names, which only fits the columns \
             in place"
        ));
    }
    Ok(Some(ViewCatalog {
        columns: new,
        ..view.clone()
    }))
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
pub(super) fn view_columns_change(
    old: &ViewCatalog,
    new: &ViewCatalog,
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
) -> PbAlterInPlaceViewColumns {
    PbAlterInPlaceViewColumns {
        view: Some(PbView {
            id: old.id,
            schema_id: old.schema_id,
            database_id: old.database_id,
            name: old.name.clone(),
            owner: old.owner,
            properties: Default::default(),
            sql: old.sql.clone(),
            columns: new.columns.iter().map(|f| f.to_prost()).collect(),
            created_at_epoch: None,
            created_at_cluster_version: None,
        }),
        old_columns: old.columns.iter().map(|f| f.to_prost()).collect(),
        new_query: None,
        new_dependencies: vec![],
        dependencies: reads
            .get(&old.id.as_object_id())
            .into_iter()
            .flatten()
            .map(|oid| oid.as_raw_id())
            .sorted()
            .collect(),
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
        // 1 is the altered view, which read 2; 3 and 4 are read by the definition; 9 is a function.
        let changed = |now: &[u32]| {
            changed_relations(&set(now), &set(&[1, 2, 3, 4, 9]), &set(&[2]), |oid| {
                oid.as_raw_id() != 9
            })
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
        // System relations are not recorded.
        assert_eq!(changed(&[1, 3, 4, SYS_CATALOG_START_ID as u32]), None);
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
