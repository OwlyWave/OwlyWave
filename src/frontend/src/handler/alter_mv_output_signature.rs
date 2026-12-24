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

//! In-place `ALTER MATERIALIZED VIEW ... AS` whose output signature changes (section 8 of
//! `docs/fork/alter-view-in-place.md`): the columns, their types, the primary key or the
//! distribution of the table of the view change, so its stored rows cannot receive a diff.
//!
//! The view keeps its name and gets a new identifier. A materialized view that reads it, directly
//! or through simple views, only reads columns that keep their identifier and type, and whose
//! definition gives the same plan on the new columns is rewired onto the new view by
//! the meta service, with a projected diff, and keeps its identifier (`classify_descendance`);
//! what reads only rewired views is not touched. Every other materialized view downstream is
//! rebuilt as a whole and gets a new identifier:
//!
//! 1. every refusal is checked before anything is built: the objects that read the view,
//!    directly or not, must be materialized views of the same database (rebuilt or converted in
//!    place: the session user must own them), simple views, whose query must still bind to the
//!    same columns, or have a `SELECT *` (their columns are refreshed, see `alter_view_columns`), or indexes, whose definition must still
//!    plan on their new view. Sinks, subscriptions, tables and readers in other databases are
//!    refused. Each downstream definition is planned with the binder resolving every replaced
//!    view to its new catalog (`table_overrides`), and must still plan and read the same
//!    relations;
//! 2. the new view is built as a complete materialized view named
//!    `<view>__alter_in_place_shadow` in the schema of the view, with the column ids of the view
//!    where a column keeps its name and type; then each downstream view the same way, upstream
//!    first, planned on the new views; then a shadow of each index;
//! 3. one meta call replaces all these objects by their shadows in one catalog transaction:
//!    names, privileges, owner and comments move to the shadows, the simple views read the new
//!    views and get their new columns, and the replaced jobs are dropped. With rewired views, the call first runs the two
//!    barriers of the rewiring, then commits the same transaction from a persisted intent.
//!
//! The result is what dropping and creating the view, its downstream views and their indexes
//! again gives, without the window where they do not exist. A refusal of the meta service, or
//! any failure before it, drops the shadows (they all depend on the new view) and leaves
//! everything unchanged.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use itertools::Itertools;
use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::catalog::{
    ColumnId, CreateType, DatabaseId, ObjectId, TableId, USER_COLUMN_ID_OFFSET,
};
use risingwave_common::hash::VnodeCount;
use risingwave_common::id::JobId;
use risingwave_common::util::alter_plan_diff::{
    ConversionCheck, downstream_refusal, plan_conversion, rewire_refusal, rewire_widening,
};
use risingwave_common::util::stream_graph_visitor::visit_stream_node_mut;
use risingwave_pb::catalog::PbCreateType;
use risingwave_pb::ddl_service::alter_in_place_converted_job::Fragment as PbAlterInPlaceConvertedJobFragment;
use risingwave_pb::ddl_service::{
    PbAlterInPlaceConvertedJob, PbBoundCatalogSnapshot, streaming_job_resource_type,
};
use risingwave_pb::meta::list_table_fragments_response::TableFragmentInfo;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_pb::stream_plan::{PbAlterInPlaceViewColumns, PbStreamFragmentGraph, PbStreamNode};
use risingwave_sqlparser::ast::{Ident, ObjectName, Query, Statement};

use super::alter_mv_in_place::{SHADOW_NAME_SUFFIX, find_shadow, not_supported, shadow_name};
use super::alter_view_columns::{
    CatalogOverrideGuard, CatalogOverrides, ReaderPlanChange, compare_reader_plans,
    describe_columns, other_relations_message, refreshed_view, view_columns_change,
    without_chosen_indexes,
};
use super::alter_view_in_place::refused_by_meta;
use super::create_index::gen_create_index_plan;
use super::ddl_transaction::{SeenObject, changed_since_planning, see_objects};
use super::util::{
    LongRunningNotificationAction, delay_alteration_after_planning_for_test,
    execute_with_long_running_notification,
};
use super::{HandlerArgs, RwPgResponse, create_mv};
use crate::TableCatalog;
use crate::binder::Binder;
use crate::catalog::index_catalog::IndexCatalog;
use crate::catalog::view_catalog::ViewCatalog;
use crate::error::{ErrorCode, Result};
use crate::optimizer::OptimizerContext;
use crate::scheduler::streaming_manager::CreatingStreamingJobInfo;
use crate::session::SessionImpl;
use crate::stream_fragmenter::{GraphJobType, build_graph};

mod set;

pub(super) use set::plan_set_replacement;

/// Replaces the last identifier of `name` by `last`, keeping its qualification.
fn with_last_ident(name: &ObjectName, last: &str) -> ObjectName {
    let mut name = name.clone();
    match name.0.last_mut() {
        Some(ident) => *ident = Ident::from_real_value(last),
        None => name.0.push(Ident::from_real_value(last)),
    }
    name
}

/// Whether a column of the view in place, of type `old`, keeps its id in the new view where it
/// has type `new`: same type, or a change between numeric types, so that a consumer reading it
/// can be converted in place when the change is a lossless widening of exact types, and is
/// told why it is rebuilt otherwise (see `read_column_refusal`).
fn keeps_column_id(
    old: &risingwave_common::types::DataType,
    new: &risingwave_common::types::DataType,
) -> bool {
    use risingwave_common::util::widening::{is_exact_numeric, is_float};
    let numeric = |t: &risingwave_common::types::DataType| is_exact_numeric(t) || is_float(t);
    old == new || (numeric(old) && numeric(new))
}

/// Gives the user columns of `table` the ids of the columns of `original` with the same name and
/// type (or a numeric type changed, see [`keeps_column_id`]), and new ids above every id of
/// `original` to the others, in the table and in the `Materialize` node of `graph` (open point 1
/// of the design document). Returns the new ids, for tests.
pub(super) fn align_column_ids(
    original: &TableCatalog,
    table: &mut TableCatalog,
    graph: &mut PbStreamFragmentGraph,
) -> Vec<ColumnId> {
    let existing: HashMap<&str, (ColumnId, &risingwave_common::types::DataType)> = original
        .columns
        .iter()
        .filter(|c| c.column_id().get_id() >= USER_COLUMN_ID_OFFSET)
        .map(|c| (c.name(), (c.column_id(), c.data_type())))
        .collect();
    let mut next = original
        .columns
        .iter()
        .map(|c| c.column_id().get_id())
        .max()
        .unwrap_or(0)
        .max(USER_COLUMN_ID_OFFSET - 1)
        + 1;
    let mut by_name: HashMap<String, ColumnId> = HashMap::new();
    for column in &mut table.columns {
        if column.column_id().get_id() < USER_COLUMN_ID_OFFSET {
            continue;
        }
        let id = match existing.get(column.name()) {
            Some((id, data_type)) if keeps_column_id(data_type, column.data_type()) => *id,
            _ => {
                let id = ColumnId::new(next);
                next += 1;
                id
            }
        };
        column.column_desc.column_id = id;
        by_name.insert(column.name().to_owned(), id);
    }
    for fragment in graph.fragments.values_mut() {
        if let Some(node) = fragment.node.as_mut() {
            visit_stream_node_mut(node, |body| {
                if let PbNodeBody::Materialize(materialize) = body
                    && let Some(table) = materialize.table.as_mut()
                {
                    for column in &mut table.columns {
                        if let Some(desc) = column.column_desc.as_mut()
                            && let Some(id) = by_name.get(&desc.name)
                        {
                            desc.column_id = id.get_id();
                        }
                    }
                }
            });
        }
    }
    table.columns.iter().map(|c| c.column_id()).collect()
}

/// How the replacement treats an object that reads a replaced materialized view, directly or
/// through simple views.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ReaderKind {
    /// A created materialized view of the same database: rebuilt and replaced with the view.
    MaterializedView,
    /// A simple view of the same database: kept, its columns refreshed if it has a `SELECT *`.
    SimpleView,
    /// An index: rebuilt on the new materialized view.
    Index,
    /// Anything else (sink, subscription, table, reader of another database, job being created,
    /// shadow of another alteration): the replacement is refused. The text names the object.
    Refused(String),
}

/// The objects reached from the altered view through the dependencies of the catalog.
#[derive(Debug, Default, PartialEq, Eq)]
struct DescendanceIds {
    /// The materialized views to replace, the altered view first, each after every replaced
    /// materialized view and simple view it reads.
    views: Vec<ObjectId>,
    /// The simple views that read a replaced materialized view, directly or not.
    simple_views: Vec<ObjectId>,
    /// `views` and `simple_views` together, each after what it reads.
    order: Vec<ObjectId>,
    /// The indexes of the replaced materialized views.
    indexes: Vec<ObjectId>,
    /// The readers that make the replacement refuse, sorted.
    refused: Vec<String>,
}

/// Walks the objects that read `root` (`readers_of`: object → its readers) through materialized
/// views and simple views, and orders the materialized views to replace so that each comes after
/// what it reads.
#[cfg(test)]
fn descendance_ids(
    root: ObjectId,
    readers_of: &HashMap<ObjectId, BTreeSet<ObjectId>>,
    kind: impl Fn(ObjectId) -> ReaderKind,
) -> DescendanceIds {
    descendance_ids_of(
        BTreeMap::from([(root, ReaderKind::MaterializedView)]),
        readers_of,
        kind,
    )
}

/// [`descendance_ids`] of several altered objects, `roots` (materialized views and simple views).
fn descendance_ids_of(
    roots: BTreeMap<ObjectId, ReaderKind>,
    readers_of: &HashMap<ObjectId, BTreeSet<ObjectId>>,
    kind: impl Fn(ObjectId) -> ReaderKind,
) -> DescendanceIds {
    let mut queue: VecDeque<ObjectId> = roots.keys().copied().collect();
    let mut kinds: HashMap<ObjectId, ReaderKind> = roots.into_iter().collect();
    let mut indexes = BTreeSet::new();
    let mut refused = BTreeSet::new();
    while let Some(object) = queue.pop_front() {
        let object_is_view = kinds.get(&object) == Some(&ReaderKind::MaterializedView);
        for &reader in readers_of.get(&object).into_iter().flatten() {
            if kinds.contains_key(&reader) || indexes.contains(&reader) {
                continue;
            }
            match kind(reader) {
                k @ (ReaderKind::MaterializedView | ReaderKind::SimpleView) => {
                    kinds.insert(reader, k);
                    queue.push_back(reader);
                }
                ReaderKind::Index if object_is_view => {
                    indexes.insert(reader);
                }
                // An index reads its primary table only; anything else is not expected.
                ReaderKind::Index => {
                    refused.insert(format!("index {reader}"));
                }
                ReaderKind::Refused(text) => {
                    refused.insert(text);
                }
            }
        }
    }

    // Topological order of the reached materialized views and simple views.
    let mut in_degree: HashMap<ObjectId, usize> = kinds.keys().map(|o| (*o, 0)).collect();
    for object in kinds.keys() {
        for reader in readers_of.get(object).into_iter().flatten() {
            if let Some(degree) = in_degree.get_mut(reader) {
                *degree += 1;
            }
        }
    }
    let mut ready: BTreeSet<ObjectId> = in_degree
        .iter()
        .filter(|(_, degree)| **degree == 0)
        .map(|(o, _)| *o)
        .collect();
    let mut ids = DescendanceIds::default();
    while let Some(object) = ready.pop_first() {
        ids.order.push(object);
        match kinds[&object] {
            ReaderKind::MaterializedView => ids.views.push(object),
            _ => ids.simple_views.push(object),
        }
        for reader in readers_of.get(&object).into_iter().flatten() {
            if let Some(degree) = in_degree.get_mut(reader) {
                *degree -= 1;
                if *degree == 0 {
                    ready.insert(*reader);
                }
            }
        }
    }
    ids.indexes = indexes.into_iter().collect();
    ids.refused = refused.into_iter().collect();
    ids
}

/// The objects that the replacement rebuilds or binds again, from the catalog.
struct Descendance {
    /// The materialized views to replace, the altered view first, each after what it reads.
    views: Vec<Arc<TableCatalog>>,
    /// The simple views that read one of them, directly or not.
    simple_views: Vec<Arc<ViewCatalog>>,
    /// The ids of `views` and `simple_views` together, each after what it reads.
    order: Vec<ObjectId>,
    /// The indexes of each materialized view to replace.
    indexes: HashMap<TableId, Vec<Arc<IndexCatalog>>>,
    /// What each simple view and materialized view reads, from the catalog.
    reads: HashMap<ObjectId, HashSet<ObjectId>>,
    /// Every relation id of the catalog (tables, views, sources, sinks...), to compare the
    /// relations that a definition reads.
    relations: HashSet<ObjectId>,
    /// The table of each index of the catalog.
    indexed_tables: HashMap<ObjectId, ObjectId>,
    /// The readers that make the replacement refuse (see [`refused_readers_error`]), sorted.
    refused: Vec<String>,
}

impl Descendance {
    /// `relations` without the indexes that the optimizer chose, see [`without_chosen_indexes`].
    fn without_chosen_indexes(&self, relations: &BTreeSet<ObjectId>) -> BTreeSet<ObjectId> {
        without_chosen_indexes(relations, |oid| self.indexed_tables.get(&oid).copied())
    }

    /// An index of `table` that `object` reads, according to the catalog.
    fn index_read_by(&self, object: ObjectId, table: ObjectId) -> Option<ObjectId> {
        let mut read = self.reads.get(&object)?.iter().copied();
        read.find(|oid| self.indexed_tables.get(oid) == Some(&table))
    }

    /// The relations that `object` reads according to the catalog.
    fn recorded_relations(&self, object: ObjectId) -> BTreeSet<ObjectId> {
        self.reads
            .get(&object)
            .map(|read| relations_among(read, &self.relations))
            .unwrap_or_default()
    }

    /// Whether a plan of the definition of `object` that reads `planned` reads the same relations
    /// as when `object` was created.
    fn same_relations(&self, object: ObjectId, planned: &HashSet<ObjectId>) -> bool {
        relations_among(planned, &self.relations) == self.recorded_relations(object)
    }
}

/// The refusal of a replacement because of the readers `refused` of `original`.
fn refused_readers_error(original: &TableCatalog, refused: &[String]) -> crate::error::RwError {
    not_supported(
        "changing the output signature of a materialized view that these objects read",
        format!(
            "\"{}\" is read by {}, directly or through the objects downstream of it. \
             Materialized views, simple views and indexes are rebuilt with the new \
             definition, but sinks (they would emit again), subscriptions (their change log \
             would change schema), tables, readers in other databases, objects being \
             created and other in-place alterations are not. Drop them first, or keep the \
             output signature (same columns, types and primary key).",
            original.name,
            refused.join(", ")
        ),
    )
}

/// Finds what reads `original`, directly or not. Lists in `refused` the readers that cannot be
/// rebuilt with the new definition: a sink (it would emit everything again), a subscription (its
/// change log would change schema), a table, a reader in another database, a job or an index
/// being created.
fn find_descendance(session: &SessionImpl, original: &TableCatalog) -> Result<Descendance> {
    find_descendance_of(
        session,
        original.database_id,
        BTreeMap::from([(original.id.as_object_id(), ReaderKind::MaterializedView)]),
        &HashMap::new(),
    )
}

/// [`find_descendance`] of several altered objects of a database, `roots` (materialized views and
/// simple views). `new_reads` is what the new definitions read: these, and not those in place,
/// give the order of the descendance.
fn find_descendance_of(
    session: &SessionImpl,
    database_id: DatabaseId,
    roots: BTreeMap<ObjectId, ReaderKind>,
    new_reads: &HashMap<ObjectId, HashSet<ObjectId>>,
) -> Result<Descendance> {
    let reader = session.env().catalog_reader().read_guard();
    let mut readers_of: HashMap<ObjectId, BTreeSet<ObjectId>> = HashMap::new();
    let mut reads: HashMap<ObjectId, HashSet<ObjectId>> = HashMap::new();
    for (reader, read) in new_reads {
        for object in read {
            readers_of.entry(*object).or_default().insert(*reader);
        }
    }
    for dependency in reader.iter_object_dependencies() {
        if !new_reads.contains_key(&dependency.object_id) {
            readers_of
                .entry(dependency.referenced_object_id)
                .or_default()
                .insert(dependency.object_id);
        }
        reads
            .entry(dependency.object_id)
            .or_default()
            .insert(dependency.referenced_object_id);
    }

    let mut kinds: HashMap<ObjectId, ReaderKind> = HashMap::new();
    let mut mvs: HashMap<ObjectId, Arc<TableCatalog>> = HashMap::new();
    let mut views: HashMap<ObjectId, Arc<ViewCatalog>> = HashMap::new();
    let mut indexes: HashMap<ObjectId, Arc<IndexCatalog>> = HashMap::new();
    let mut relations: HashSet<ObjectId> = HashSet::new();
    let mut indexed_tables: HashMap<ObjectId, ObjectId> = HashMap::new();
    for database in reader.iter_databases() {
        let same_database = database.id() == database_id;
        let place = if same_database {
            String::new()
        } else {
            format!(" in database \"{}\"", database.name())
        };
        for schema in database.iter_schemas() {
            for table in schema.iter_all() {
                let oid = table.id.as_object_id();
                relations.insert(oid);
                if table.is_index() || table.is_internal_table() {
                    continue;
                }
                let kind = if !table.is_mview() {
                    ReaderKind::Refused(format!("table \"{}\"{place}", table.name))
                } else if !same_database {
                    ReaderKind::Refused(format!("materialized view \"{}\"{place}", table.name))
                } else if table.name.ends_with(SHADOW_NAME_SUFFIX) {
                    ReaderKind::Refused(format!(
                        "materialized view \"{}\" (the shadow of an in-place alteration in \
                         progress)",
                        table.name
                    ))
                } else if !table.is_created() {
                    ReaderKind::Refused(format!(
                        "materialized view \"{}\" (being created)",
                        table.name
                    ))
                } else {
                    mvs.insert(oid, table.clone());
                    ReaderKind::MaterializedView
                };
                kinds.insert(oid, kind);
            }
            for index in schema.iter_index() {
                let oid = index.id.as_object_id();
                relations.insert(oid);
                indexed_tables.insert(oid, index.primary_table.id.as_object_id());
                readers_of
                    .entry(index.primary_table.id.as_object_id())
                    .or_default()
                    .insert(oid);
                let kind = if !index.is_created() {
                    ReaderKind::Refused(format!("index \"{}\" (being created)", index.name))
                } else {
                    indexes.insert(oid, index.clone());
                    ReaderKind::Index
                };
                kinds.insert(oid, kind);
            }
            for view in schema.iter_view() {
                let oid = view.id.as_object_id();
                relations.insert(oid);
                let kind = if same_database {
                    views.insert(oid, view.clone());
                    ReaderKind::SimpleView
                } else {
                    ReaderKind::Refused(format!("view \"{}\"{place}", view.name))
                };
                kinds.insert(oid, kind);
            }
            for sink in schema.iter_sink() {
                let oid = sink.id.as_object_id();
                relations.insert(oid);
                kinds.insert(
                    oid,
                    ReaderKind::Refused(format!("sink \"{}\"{place}", sink.name)),
                );
            }
            for subscription in schema.iter_subscription() {
                let oid = subscription.id.as_object_id();
                readers_of
                    .entry(subscription.dependent_table_id.as_object_id())
                    .or_default()
                    .insert(oid);
                kinds.insert(
                    oid,
                    ReaderKind::Refused(format!("subscription \"{}\"{place}", subscription.name)),
                );
            }
            for source in schema.iter_source() {
                relations.insert(source.id.as_object_id());
            }
        }
    }

    let ids = descendance_ids_of(roots, &readers_of, |oid| {
        kinds
            .get(&oid)
            .cloned()
            .unwrap_or_else(|| ReaderKind::Refused(format!("object {oid}")))
    });
    let mut by_table: HashMap<TableId, Vec<Arc<IndexCatalog>>> = HashMap::new();
    for oid in &ids.indexes {
        let index = &indexes[oid];
        by_table
            .entry(index.primary_table.id)
            .or_default()
            .push(index.clone());
    }
    let mut replaced = vec![];
    for oid in &ids.views {
        replaced.push(mvs.get(oid).cloned().ok_or_else(|| {
            ErrorCode::InternalError(format!("materialized view {oid} not found"))
        })?);
    }
    Ok(Descendance {
        views: replaced,
        simple_views: ids
            .simple_views
            .iter()
            .map(|oid| views[oid].clone())
            .collect(),
        order: ids.order,
        indexes: by_table,
        reads,
        relations,
        indexed_tables,
        refused: ids.refused,
    })
}

/// What the replacement does with the materialized views and simple views downstream of the
/// altered view.
#[derive(Debug, Default, PartialEq, Eq)]
struct Classification {
    /// The materialized views replaced by a new one, the altered view first, each after what it
    /// reads.
    rebuilt: Vec<ObjectId>,
    /// The materialized views that read the altered view, directly or through simple views, and are rewired onto the new view,
    /// keeping their identifier, actors and state.
    rewired: Vec<ObjectId>,
    /// The simple views that read a replaced materialized view, directly or not: their query
    /// is bound again on the new views.
    simple_views: Vec<ObjectId>,
}

/// Sorts the descendance of the altered view (`views[0]`, the materialized views in topological
/// order, then the simple views; `reads`: object → what it reads): a materialized view that
/// reads the altered view, directly or through simple views, and no other replaced view, is
/// rewired if `rewirable` says so; one that reads a replaced view otherwise is rebuilt; the
/// others (readers of a rewired view only) are left untouched. A rebuilt view downstream of a
/// rewired one receives its diff as any reader does.
fn classify_descendance(
    views: &[ObjectId],
    simple_views: &[ObjectId],
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
    rewirable: impl Fn(ObjectId) -> bool,
) -> Classification {
    let Some(&root) = views.first() else {
        return Classification::default();
    };
    let reads_of = |oid: &ObjectId| reads.get(oid).into_iter().flatten();
    let simple: HashSet<ObjectId> = simple_views.iter().copied().collect();
    // Replaced views and simple views that read one: grows until stable.
    let mut affected = HashSet::from([root]);
    loop {
        let mut changed = false;
        for view in simple_views {
            if !affected.contains(view) && reads_of(view).any(|o| affected.contains(o)) {
                affected.insert(*view);
                changed = true;
            }
        }
        for view in &views[1..] {
            if affected.contains(view) {
                continue;
            }
            let reads_other =
                reads_of(view).any(|o| *o != root && affected.contains(o) && !simple.contains(o));
            // The binder records the tables read through a simple view. A reader of a simple
            // view without them is not expected: it is rebuilt.
            let reads_root = reads_of(view).any(|o| *o == root);
            let reads_view = reads_of(view).any(|o| affected.contains(o) && simple.contains(o));
            if reads_other || (reads_root && !rewirable(*view)) || (reads_view && !reads_root) {
                affected.insert(*view);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    Classification {
        rebuilt: views
            .iter()
            .filter(|v| affected.contains(*v))
            .copied()
            .collect(),
        rewired: views[1..]
            .iter()
            .filter(|v| !affected.contains(*v) && reads_of(v).any(|o| *o == root))
            .copied()
            .collect(),
        simple_views: simple_views
            .iter()
            .filter(|v| affected.contains(*v))
            .copied()
            .collect(),
    }
}

/// A reader of the altered view converted in place: it reads columns whose type widens
/// losslessly, and its plan on the new view is its plan in place with widened types.
#[derive(Debug, Clone)]
struct ConvertedConsumer {
    /// The widened columns it reads (`"x" integer to bigint`).
    widened: Vec<String>,
    /// The new root node of each of its fragments (global fragment ids).
    nodes: BTreeMap<u32, PbStreamNode>,
    check: ConversionCheck,
}

impl ConvertedConsumer {
    fn to_pb(&self, job_id: JobId) -> PbAlterInPlaceConvertedJob {
        PbAlterInPlaceConvertedJob {
            job_id: job_id.as_raw_id(),
            fragments: self
                .nodes
                .iter()
                .map(|(fragment_id, node)| PbAlterInPlaceConvertedJobFragment {
                    fragment_id: *fragment_id,
                    node: Some(node.clone()),
                })
                .collect(),
        }
    }

    /// What `EXPLAIN ALTER` says of it.
    fn explain(&self) -> String {
        let proof = match &self.check.needs_no_eval_error {
            None => "static proof, every operation on them is exact in the wider type".to_owned(),
            Some(operation) => format!(
                "{operation} is exact only if no value went out of range or lost precision, and \
                 no evaluation error was ever recorded for it"
            ),
        };
        let output = if self.check.output_changes {
            ", its own output columns widen too"
        } else {
            ""
        };
        format!(
            "converted in place, keeps its identifier and state: it reads {} ({proof}){output}",
            self.widened.join(", ")
        )
    }
}

/// Why the reader `consumer` of a replaced view, whose fragments in place are `info`, cannot be
/// converted in place onto the new view (that of `overrides`, with the simple views that read
/// it), or its conversion: its definition planned on the new
/// view must be its plan in place with widened types, exact without condition or only if it
/// never had an evaluation error (its record says), and if its own output widens nothing may
/// read it.
fn plan_consumer_conversion(
    session: &Arc<SessionImpl>,
    overrides: &CatalogOverrides,
    consumer: &Arc<TableCatalog>,
    info: &TableFragmentInfo,
    widened: Vec<String>,
    descendance: &Descendance,
) -> std::result::Result<ConvertedConsumer, String> {
    let (name, query) = definition_of(consumer).map_err(|e| e.to_string())?;
    let schema_name = schema_name_of(session, consumer).map_err(|e| e.to_string())?;
    let guard = CatalogOverrideGuard::new(session, overrides);
    let planned = plan_view_shadow(session, consumer, &schema_name, &name, &query);
    drop(guard);
    let (table, graph, ..) =
        planned.map_err(|e| format!("its definition does not plan on the new view: {e}"))?;
    let (nodes, check) = plan_conversion(info, &graph, &table.to_prost())?;
    if let Some(operation) = &check.needs_no_eval_error {
        let record = info
            .fragments
            .iter()
            .filter_map(|f| f.actors.first().and_then(|a| a.node.as_ref()))
            .find_map(|n| match &n.node_body {
                Some(PbNodeBody::Materialize(m)) => Some(m.eval_error_record),
                _ => None,
            })
            .flatten();
        match record {
            None => {
                return Err(format!(
                    "{operation} is exact in the narrow type only if no value went out of range \
                     or lost precision, and it was created before evaluation errors were \
                     recorded"
                ));
            }
            Some(record) if record.error_observed => {
                return Err(format!(
                    "{operation} is exact in the narrow type only if no value went out of range \
                     or lost precision, and an evaluation error was recorded for it (numeric \
                     out of range or precision loss)"
                ));
            }
            Some(_) => {}
        }
    }
    if check.output_changes {
        let consumer_oid = consumer.id.as_object_id();
        let reader = descendance
            .views
            .iter()
            .map(|v| {
                (
                    v.id.as_object_id(),
                    format!("materialized view \"{}\"", v.name),
                )
            })
            .chain(
                descendance
                    .simple_views
                    .iter()
                    .map(|v| (v.id.as_object_id(), format!("view \"{}\"", v.name))),
            )
            .find(|(oid, _)| {
                descendance
                    .reads
                    .get(oid)
                    .is_some_and(|reads| reads.contains(&consumer_oid))
            })
            .map(|(_, name)| name)
            .or_else(|| {
                descendance
                    .indexes
                    .get(&consumer.id)
                    .and_then(|indexes| indexes.first())
                    .map(|index| format!("index \"{}\"", index.name))
            });
        if let Some(reader) = reader {
            return Err(format!(
                "its own output columns would widen, and the {reader} reads it"
            ));
        }
    }
    Ok(ConvertedConsumer {
        widened,
        nodes,
        check,
    })
}

/// [`classify_descendance`] of the descendance of `original`, replaced by `new_table`: a reader
/// of `original` is rewirable when each of its fragments can be rewired onto the new table
/// (`rewire_refusal`) and its definition gives the same plan on the new columns
/// (`compare_reader_plans`), or converted in place when the columns it reads widen losslessly
/// ([`plan_consumer_conversion`]), and when each fragment of it and of the materialized views
/// downstream of it can absorb the diff in one epoch (`downstream_refusal`), as the meta service
/// checks again on the fragments in place. Also returns why each reader of `original` that is
/// not rewired is rebuilt, and the conversion of each converted reader.
async fn classify_consumers(
    session: &Arc<SessionImpl>,
    original: &TableCatalog,
    new_table: &TableCatalog,
    descendance: &Descendance,
) -> Result<(
    Classification,
    HashMap<ObjectId, String>,
    HashMap<ObjectId, ConvertedConsumer>,
)> {
    let views: Vec<ObjectId> = descendance
        .views
        .iter()
        .map(|v| v.id.as_object_id())
        .collect();
    let simple_views: Vec<ObjectId> = descendance
        .simple_views
        .iter()
        .map(|v| v.id.as_object_id())
        .collect();
    let root = views[0];
    let jobs: Vec<JobId> = views[1..].iter().map(|o| o.as_job_id()).collect();
    let fragments = if jobs.is_empty() {
        HashMap::new()
    } else {
        session
            .env()
            .meta_client()
            .list_table_fragments(&jobs)
            .await?
    };
    let nodes_of = |oid: ObjectId| -> Vec<PbStreamNode> {
        fragments
            .get(&oid.as_job_id())
            .map(|info| {
                info.fragments
                    .iter()
                    .filter_map(|f| f.actors.first().and_then(|a| a.node.clone()))
                    .collect()
            })
            .unwrap_or_default()
    };
    let reads_of = |oid: &ObjectId| descendance.reads.get(oid).into_iter().flatten();
    let (old_pb, new_pb) = (original.to_prost(), new_table.to_prost());
    let mut refusals: HashMap<ObjectId, String> = HashMap::new();
    let mut converted: HashMap<ObjectId, ConvertedConsumer> = HashMap::new();
    // The altered view and the simple views on it, as a reader of nothing else that is replaced
    // binds them. A simple view that cannot be bound again keeps its catalog: its readers no
    // longer plan and are rebuilt, which `check_replacement` refuses.
    let mut overrides = CatalogOverrides::default();
    overrides
        .tables
        .insert(original.id, as_view(original, new_table));
    let mut views_on_root = HashSet::new();
    for view in &descendance.simple_views {
        let oid = view.id.as_object_id();
        if reads_of(&oid).any(|o| *o == root || views_on_root.contains(o)) {
            views_on_root.insert(oid);
            if let Ok(Some(new)) =
                refreshed_view(session, view, &descendance.reads, &overrides, &[])
            {
                overrides.views.insert(view.id, new);
            }
        }
    }
    for &consumer in &views[1..] {
        if !reads_of(&consumer).any(|o| *o == root) {
            continue;
        }
        let nodes = nodes_of(consumer);
        let mut refusal = nodes
            .is_empty()
            .then(|| "its fragments were not found".to_owned());
        refusal = refusal.or_else(|| {
            let index = descendance.index_read_by(consumer, root)?;
            let mut indexes = descendance.indexes.get(&original.id)?.iter();
            let index = indexes.find(|i| i.id.as_object_id() == index)?;
            Some(format!(
                "it reads \"{}\" through its index \"{}\", which is rebuilt",
                original.name, index.name
            ))
        });
        // Whatever the columns it reads.
        let must_rebuild = refusal.is_some();
        refusal = refusal.or_else(|| {
            nodes
                .iter()
                .find_map(|n| rewire_refusal(&old_pb, &new_pb, n))
        });
        if refusal.is_some() && !must_rebuild {
            // Not rewirable as it is: converted in place if the columns it reads only widen.
            match nodes
                .iter()
                .map(|n| rewire_widening(&old_pb, &new_pb, n))
                .collect::<std::result::Result<Vec<_>, _>>()
            {
                Ok(widened) if widened.iter().any(|w| !w.is_empty()) => {
                    // A column read by several fragments (a self-join) is named once.
                    let widened: Vec<String> =
                        widened.into_iter().flatten().sorted().dedup().collect();
                    let table = descendance
                        .views
                        .iter()
                        .find(|t| t.id.as_object_id() == consumer)
                        .cloned();
                    let conversion = match (table, fragments.get(&consumer.as_job_id())) {
                        (Some(table), Some(info)) => plan_consumer_conversion(
                            session,
                            &overrides,
                            &table,
                            info,
                            widened.clone(),
                            descendance,
                        ),
                        _ => Err("its catalog or fragments were not found".to_owned()),
                    };
                    match conversion {
                        Ok(conversion) => {
                            converted.insert(consumer, conversion);
                            refusal = None;
                        }
                        Err(reason) => {
                            refusal = Some(format!(
                                "it reads {}, and cannot be converted in place: {reason}",
                                widened.join(", ")
                            ));
                        }
                    }
                }
                Ok(_) => {}
                Err(reason) => refusal = Some(reason),
            }
        }
        if refusal.is_none() {
            // The consumer and every materialized view downstream of it receive the diff.
            let mut downstream = HashSet::from([consumer]);
            loop {
                let before = downstream.len();
                for object in views[1..].iter().chain(&simple_views) {
                    if reads_of(object).any(|o| downstream.contains(o)) {
                        downstream.insert(*object);
                    }
                }
                if downstream.len() == before {
                    break;
                }
            }
            refusal = views[1..]
                .iter()
                .filter(|v| downstream.contains(*v))
                .find_map(|v| {
                    nodes_of(*v)
                        .iter()
                        .find_map(downstream_refusal)
                        .map(|reason| {
                            let name = descendance
                                .views
                                .iter()
                                .find(|t| t.id.as_object_id() == *v)
                                .map_or_else(|| v.to_string(), |t| format!("\"{}\"", t.name));
                            format!("the materialized view {name} downstream of it: {reason}")
                        })
                });
        }
        // The conversion of a reader already compared its plan on the new view with that in place.
        if refusal.is_none() && !converted.contains_key(&consumer) {
            let view = descendance
                .views
                .iter()
                .find(|v| v.id.as_object_id() == consumer)
                .expect("a materialized view of the descendance");
            let (name, query) = definition_of(view)?;
            let schema_name = schema_name_of(session, view)?;
            let change = compare_reader_plans(
                session,
                original.id,
                &overrides,
                || {
                    plan_view_shadow(session, view, &schema_name, &name, &query)
                        .map(|(table, graph, dependencies, ..)| (table, graph, dependencies))
                },
                |relations| descendance.same_relations(consumer, relations),
            );
            refusal = match change {
                ReaderPlanChange::Same => None,
                ReaderPlanChange::Changed(reason) => Some(reason),
                // Through a simple view, whose columns may have changed, only the comparison
                // tells that the plan in place still holds.
                ReaderPlanChange::NotComparable(reason)
                    if reads_of(&consumer).any(|o| views_on_root.contains(o)) =>
                {
                    Some(format!(
                        "it reads \"{}\" through a simple view and cannot be planned in this \
                         session: {reason}",
                        original.name
                    ))
                }
                ReaderPlanChange::NotComparable(reason) => {
                    tracing::info!(
                        mv = %original.name,
                        %consumer,
                        reason,
                        "a consumer rewired without comparing the plans of its definition"
                    );
                    None
                }
            };
        }
        if let Some(refusal) = refusal {
            converted.remove(&consumer);
            refusals.insert(consumer, refusal);
        }
    }
    for (consumer, reason) in &refusals {
        tracing::info!(
            mv = %original.name,
            %consumer,
            reason,
            "a consumer of the replaced materialized view is rebuilt, not rewired"
        );
    }
    let classification = classify_descendance(&views, &simple_views, &descendance.reads, |oid| {
        !refusals.contains_key(&oid)
    });
    // A converted consumer is a rewired one.
    converted.retain(|oid, _| classification.rewired.contains(oid));
    Ok((classification, refusals, converted))
}

/// The catalog that the binder resolves for `original` while checking the new definitions: its
/// identity and name, with the columns, keys and distribution of `new_table`.
fn as_view(original: &TableCatalog, new_table: &TableCatalog) -> Arc<TableCatalog> {
    Arc::new(TableCatalog {
        id: original.id,
        name: original.name.clone(),
        vnode_count: VnodeCount::set(original.vnode_count()),
        ..new_table.clone()
    })
}

/// The refusal of a replacement because the simple view `view` cannot keep its query (`reason`).
/// `overrides` gives the names of the replaced views, for the message.
fn view_columns_error(
    view: &ViewCatalog,
    overrides: &CatalogOverrides,
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
    reason: &str,
) -> crate::error::RwError {
    let read: Vec<&str> = reads
        .get(&view.id.as_object_id())
        .into_iter()
        .flatten()
        .filter_map(|oid| overrides.tables.get(&oid.as_table_id()))
        .map(|t| t.name.as_str())
        .sorted()
        .collect();
    not_supported(
        "changing the output signature of a materialized view that a simple view reads",
        format!(
            "the view \"{}\" reads \"{}\" and would no longer have the same columns with the new \
             definition: {reason}. Alter or drop the view first.",
            view.name,
            read.join("\", \"")
        ),
    )
}

/// Refuses the replacement of `original` unless the session user owns each of the other
/// materialized views it rebuilds or converts in place, see [`check_ownership_of_changed`]. The
/// views that are only rewired or not touched keep their definition, their columns and their
/// state: they are not concerned.
fn check_ownership_of_replaced(
    session: &SessionImpl,
    original: &TableCatalog,
    descendance: &Descendance,
    classification: &Classification,
    converted: &HashMap<ObjectId, ConvertedConsumer>,
) -> Result<()> {
    let changed = descendance.views.iter().filter(|view| {
        let oid = view.id.as_object_id();
        view.id != original.id
            && (classification.rebuilt.contains(&oid) || converted.contains_key(&oid))
    });
    let changed = changed
        .map(|view| Ok((view, schema_name_of(session, view)?)))
        .collect::<Result<Vec<_>>>()?;
    check_ownership_of_changed(
        session,
        &original.name,
        changed.iter().map(|(view, schema)| (&***view, &**schema)),
    )
}

/// Refuses the alteration of `altered` unless the session user could alter each of the
/// materialized views downstream that it changes (with the name of their schema): their owner,
/// the owner of their schema or a superuser, as for `ALTER MATERIALIZED VIEW` on them.
pub(super) fn check_ownership_of_changed<'a>(
    session: &SessionImpl,
    altered: &str,
    changed: impl Iterator<Item = (&'a TableCatalog, &'a str)>,
) -> Result<()> {
    match not_owned_message(session, altered, changed) {
        None => Ok(()),
        Some(message) => Err(ErrorCode::PermissionDenied(message).into()),
    }
}

/// Why [`check_ownership_of_changed`] refuses, naming every materialized view not owned.
fn not_owned_message<'a>(
    session: &SessionImpl,
    altered: &str,
    changed: impl Iterator<Item = (&'a TableCatalog, &'a str)>,
) -> Option<String> {
    let not_owned = changed
        .filter(|&(view, schema_name)| {
            session
                .check_privilege_for_drop_alter(schema_name, view)
                .is_err()
        })
        .map(|(view, _)| format!("\"{}\"", view.name))
        .join(", ");
    if not_owned.is_empty() {
        return None;
    }
    Some(format!(
        "altering \"{altered}\" rebuilds, converts or replans materialized views downstream of it \
         that the user \"{}\" does not own: {not_owned}. Only the owner of a materialized view, \
         the owner of its schema or a superuser can change it.",
        session.user_name(),
    ))
}

/// The definition of an index, with its table and its own name replaced.
struct IndexDefinition {
    statement: Statement,
    columns: Vec<risingwave_sqlparser::ast::OrderByExpr>,
    method: Option<Ident>,
    include: Vec<Ident>,
    distributed_by: Vec<risingwave_sqlparser::ast::Expr>,
}

fn index_definition(index: &IndexCatalog, table_name: &str) -> Result<IndexDefinition> {
    let statement = index.index_table().create_sql_ast()?;
    let Statement::CreateIndex {
        name,
        table_name: original_table_name,
        columns,
        method,
        include,
        distributed_by,
        unique,
        if_not_exists,
        with_properties,
    } = statement
    else {
        return Err(not_supported(
            "rebuilding this index",
            format!(
                "the definition of the index \"{}\" is not a CREATE INDEX",
                index.name
            ),
        ));
    };
    let statement = Statement::CreateIndex {
        name: with_last_ident(&name, &shadow_name(&index.name)),
        table_name: with_last_ident(&original_table_name, table_name),
        columns: columns.clone(),
        method: method.clone(),
        include: include.clone(),
        distributed_by: distributed_by.clone(),
        unique,
        if_not_exists,
        with_properties,
    };
    Ok(IndexDefinition {
        statement,
        columns,
        method,
        include,
        distributed_by,
    })
}

/// Plans the shadow of `index` on the view `table`, named after `table_name`.
fn plan_index_shadow(
    session: &Arc<SessionImpl>,
    schema_name: &str,
    index: &IndexCatalog,
    table: Arc<TableCatalog>,
    table_name: &str,
) -> Result<(
    PbStreamFragmentGraph,
    TableCatalog,
    risingwave_pb::catalog::PbIndex,
)> {
    let definition = index_definition(index, table_name)?;
    let handler_args = HandlerArgs::new(session.clone(), &definition.statement, Arc::from(""))?;
    let context = OptimizerContext::from_handler_args(handler_args);
    let (plan, mut index_table, mut pb_index) = gen_create_index_plan(
        session,
        context.into(),
        schema_name.to_owned(),
        table,
        shadow_name(&index.name),
        definition.method,
        definition.columns,
        definition.include,
        definition.distributed_by,
    )?;
    let graph = build_graph(plan, Some(GraphJobType::Index))?;
    index_table.create_type = CreateType::Foreground;
    pb_index.create_type = PbCreateType::Foreground as i32;
    Ok((graph, index_table, pb_index))
}

/// Plans the new definition of `original` as a new materialized view named `shadow`, with the
/// columns, options and emit mode of the original definition and its column ids. Also returns
/// what its binding read of the catalog (see `PbBoundCatalogSnapshot`).
fn plan_view_shadow(
    session: &Arc<SessionImpl>,
    original: &TableCatalog,
    schema_name: &str,
    name: &ObjectName,
    new_query: &Query,
) -> Result<(
    TableCatalog,
    PbStreamFragmentGraph,
    HashSet<ObjectId>,
    streaming_job_resource_type::ResourceType,
    PbBoundCatalogSnapshot,
)> {
    let shadow = shadow_name(&original.name);
    let Statement::CreateView {
        columns,
        with_options,
        emit_mode,
        ..
    } = original.create_sql_ast()?
    else {
        return Err(ErrorCode::InternalError(format!(
            "the definition of \"{}\" is not a CREATE MATERIALIZED VIEW",
            original.name
        ))
        .into());
    };
    // The definition names the shadow as the statement names the view: once renamed, it is the
    // definition that `ALTER MATERIALIZED VIEW ... AS` gives in place.
    let definition = Statement::CreateView {
        or_replace: false,
        materialized: true,
        if_not_exists: false,
        name: with_last_ident(name, &shadow),
        columns: columns.clone(),
        query: Box::new(new_query.clone()),
        with_options,
        emit_mode: emit_mode.clone(),
    };
    let handler_args = HandlerArgs::new(session.clone(), &definition, Arc::from(""))?;
    let mut binder = Binder::new_for_stream(session.as_ref());
    let bound_query = binder.bind_query(new_query)?;
    let (mut table, mut graph, dependencies, resource_type, refresh_interval_sec) =
        create_mv::gen_create_mv_graph(
            handler_args,
            ObjectName(vec![
                Ident::from_real_value(schema_name),
                Ident::from_real_value(&shadow),
            ]),
            bound_query,
            binder.included_relations().clone(),
            binder.included_udfs().clone(),
            binder.included_secrets().clone(),
            columns,
            emit_mode,
        )?;
    if refresh_interval_sec.is_some() {
        return Err(ErrorCode::InvalidInputSyntax(
            "ALTER MATERIALIZED VIEW is not supported for batch refresh materialized views"
                .to_owned(),
        )
        .into());
    }
    align_column_ids(original, &mut table, &mut graph);
    table.create_type = CreateType::Foreground;
    Ok((
        table,
        graph,
        dependencies,
        resource_type,
        binder.bound_catalog_snapshot(),
    ))
}

/// The name and the query of the definition of the materialized view `view`.
fn definition_of(view: &TableCatalog) -> Result<(ObjectName, Query)> {
    match view.create_sql_ast()? {
        Statement::CreateView { name, query, .. } => Ok((name, *query)),
        _ => Err(ErrorCode::InternalError(format!(
            "the definition of \"{}\" is not a CREATE MATERIALIZED VIEW",
            view.name
        ))
        .into()),
    }
}

/// The name of the schema `schema_id` of the database of `table`.
fn schema_name_of(session: &SessionImpl, table: &TableCatalog) -> Result<String> {
    let reader = session.env().catalog_reader().read_guard();
    Ok(reader
        .get_schema_by_id(table.database_id, table.schema_id)?
        .name())
}

/// A materialized view to replace, with what its shadow is planned from.
struct ToReplace {
    original: Arc<TableCatalog>,
    schema_name: String,
    /// The name of the statement (the view being altered) or of the definition (downstream).
    name: ObjectName,
    query: Query,
    indexes: Vec<Arc<IndexCatalog>>,
    /// What its definition reads, as it was when the alteration was planned.
    planned_reads: HashMap<ObjectId, SeenObject>,
}

/// A simple view that changes with a replacement.
struct ViewChange {
    in_place: Arc<ViewCatalog>,
    new: ViewCatalog,
    /// What the planning of its new query bound; `None` if its query does not change.
    new_query: Option<PbBoundCatalogSnapshot>,
    /// What it depends on afterwards, by the ids in place; empty if that does not change.
    new_reads: HashSet<ObjectId>,
}

impl ViewChange {
    fn to_pb(&self, reads: &HashMap<ObjectId, HashSet<ObjectId>>) -> PbAlterInPlaceViewColumns {
        let mut change = view_columns_change(&self.in_place, &self.new, reads, &self.new_reads);
        change.new_query = self.new_query.is_some().then(|| self.new.sql.clone());
        change
    }
}

/// What a replacement does, once every refusal that planning can find is checked.
struct PlannedReplacement {
    /// The materialized views to rebuild, the altered view first, each after what it reads.
    to_replace: Vec<ToReplace>,
    /// The simple views whose columns change (`SELECT *`), in place and with their new columns.
    refreshed_views: Vec<ViewChange>,
}

/// The relations among `ids`: what to compare between two plans of a definition.
fn relations_among(ids: &HashSet<ObjectId>, relations: &HashSet<ObjectId>) -> BTreeSet<ObjectId> {
    ids.iter()
        .filter(|oid| relations.contains(*oid))
        .copied()
        .collect()
}

/// Finds the descendance of `original` and plans its new definition (`name`, `new_query`) as
/// a new materialized view, to classify the materialized views downstream: rewired, rebuilt or
/// untouched. Also returns why each reader of `original` that is not rewired is rebuilt. The
/// readers that make the replacement refuse are in `refused` of the descendance.
async fn classify_replacement(
    session: &Arc<SessionImpl>,
    original: &TableCatalog,
    name: &ObjectName,
    new_query: &Query,
) -> Result<(
    Descendance,
    Classification,
    HashMap<ObjectId, String>,
    HashMap<ObjectId, ConvertedConsumer>,
)> {
    let descendance = find_descendance(session, original)?;
    // The new view planned first: which consumers can be rewired onto it, which are rebuilt.
    let (root_table, ..) = plan_view_shadow(
        session,
        original,
        &schema_name_of(session, original)?,
        name,
        new_query,
    )?;
    let (classification, reasons, converted) =
        classify_consumers(session, original, &root_table, &descendance).await?;
    Ok((descendance, classification, reasons, converted))
}

/// Every refusal of the replacement of `original` that planning can find, before anything is
/// built: the session user must own each materialized view rebuilt or converted in place; each
/// rebuilt one must still plan on the new views and read the same relations, each affected simple view must still bind, to the same
/// columns unless it has a `SELECT *`, and each index of a rebuilt view must still plan.
fn check_replacement(
    session: &Arc<SessionImpl>,
    original: &Arc<TableCatalog>,
    name: &ObjectName,
    new_query: &Query,
    descendance: &Descendance,
    classification: &Classification,
    converted: &HashMap<ObjectId, ConvertedConsumer>,
) -> Result<PlannedReplacement> {
    check_ownership_of_replaced(session, original, descendance, classification, converted)?;
    let rebuilt: HashSet<ObjectId> = classification.rebuilt.iter().copied().collect();
    let affected_views: HashSet<ObjectId> = classification.simple_views.iter().copied().collect();
    let mut to_replace = vec![];
    for (position, view) in descendance
        .views
        .iter()
        .filter(|v| rebuilt.contains(&v.id.as_object_id()))
        .enumerate()
    {
        let (name, query) = if position == 0 {
            (name.clone(), new_query.clone())
        } else {
            definition_of(view)?
        };
        to_replace.push(ToReplace {
            original: if position == 0 {
                original.clone()
            } else {
                view.clone()
            },
            schema_name: schema_name_of(session, view)?,
            name,
            query,
            indexes: descendance
                .indexes
                .get(&view.id)
                .cloned()
                .unwrap_or_default(),
            planned_reads: HashMap::new(),
        });
    }

    // Each new definition planned on the new catalogs of what it reads, under their identity:
    // the altered view first, then each downstream view after what it reads, simple views
    // included.
    let mut overrides = CatalogOverrides::default();
    let mut refreshed_views = vec![];
    for oid in &descendance.order {
        if affected_views.contains(oid) {
            let view = descendance
                .simple_views
                .iter()
                .find(|v| v.id.as_object_id() == *oid)
                .expect("a simple view of the descendance");
            let new = refreshed_view(session, view, &descendance.reads, &overrides, &[])
                .map_err(|e| view_columns_error(view, &overrides, &descendance.reads, &e))?;
            if let Some(new) = new {
                overrides.views.insert(view.id, new.clone());
                refreshed_views.push(ViewChange {
                    in_place: view.clone(),
                    new,
                    new_query: None,
                    new_reads: HashSet::new(),
                });
            }
            continue;
        }
        let Some((position, view)) = to_replace
            .iter_mut()
            .enumerate()
            .find(|(_, v)| v.original.id.as_object_id() == *oid)
        else {
            continue;
        };
        let guard = CatalogOverrideGuard::new(session, &overrides);
        let planned = plan_view_shadow(
            session,
            &view.original,
            &view.schema_name,
            &view.name,
            &view.query,
        );
        drop(guard);
        let (table, _graph, dependencies, _, _) = match planned {
            Ok(planned) => planned,
            Err(e) if position == 0 => return Err(e),
            Err(e) => {
                return Err(not_supported(
                    "changing the output signature of a materialized view that this materialized \
                     view reads",
                    format!(
                        "the materialized view \"{}\" reads \"{}\", directly or not, and cannot \
                         be planned again on the new definition: {e}. Alter or drop it first.",
                        view.original.name, original.name
                    ),
                ));
            }
        };
        if position > 0 {
            // The definition is planned in this session: it must read the same relations as when
            // it was created (another search path could resolve its names to other objects). An
            // index chosen by the optimizer does not count: the new view has none yet.
            let read_before =
                descendance.without_chosen_indexes(&descendance.recorded_relations(*oid));
            let read_now = descendance
                .without_chosen_indexes(&relations_among(&dependencies, &descendance.relations));
            if read_now != read_before {
                return Err(not_supported(
                    "rebuilding this materialized view in this session",
                    other_relations_message(
                        &view.original.name,
                        &original.name,
                        &read_now,
                        &read_before,
                    ),
                ));
            }
        }
        view.planned_reads = see_objects(session, dependencies);
        overrides
            .tables
            .insert(view.original.id, as_view(&view.original, &table));
    }
    let guard = CatalogOverrideGuard::new(session, &overrides);
    for view in &to_replace {
        for index in &view.indexes {
            if let Err(e) = plan_index_shadow(
                session,
                &view.schema_name,
                index,
                overrides.tables[&view.original.id].clone(),
                &shadow_name(&view.original.name),
            ) {
                return Err(not_supported(
                    "changing the output signature of a materialized view with this index",
                    format!(
                        "the index \"{}\" cannot be built on the new definition: {e}. Drop it \
                         first.",
                        index.name
                    ),
                ));
            }
        }
    }
    drop(guard);
    Ok(PlannedReplacement {
        to_replace,
        refreshed_views,
    })
}

/// The lines of `EXPLAIN ALTER MATERIALIZED VIEW` for a replacement: what happens to each object
/// downstream of `original` (rewired, rebuilt and why, untouched, bound again, kept), and the
/// refusal that `ALTER` would give, found the same way, before anything is built. The meta
/// service checks the rewiring again on the fragments in place when it runs.
pub(super) async fn explain_replacement(
    session: &Arc<SessionImpl>,
    original: &Arc<TableCatalog>,
    name: &ObjectName,
    new_query: &Query,
) -> Result<Vec<String>> {
    let (descendance, classification, reasons, converted) =
        classify_replacement(session, original, name, new_query).await?;
    let mut lines = vec![format!(
        "Replacement: \"{}\" gets a new identifier",
        original.name
    )];
    let planned = if descendance.refused.is_empty() {
        check_replacement(
            session,
            original,
            name,
            new_query,
            &descendance,
            &classification,
            &converted,
        )
    } else {
        Err(refused_readers_error(original, &descendance.refused))
    };
    let new_columns: HashMap<ObjectId, String> = planned
        .iter()
        .flat_map(|p| &p.refreshed_views)
        .map(|view| {
            (
                view.in_place.id.as_object_id(),
                describe_columns(&view.new.columns),
            )
        })
        .collect();
    let rebuilt: HashSet<ObjectId> = classification.rebuilt.iter().copied().collect();
    let rewired: HashSet<ObjectId> = classification.rewired.iter().copied().collect();
    let mut downstream = vec![];
    for view in &descendance.views[1..] {
        let oid = view.id.as_object_id();
        let fate = if let Some(conversion) = converted.get(&oid) {
            format!("rewired onto the new view and {}", conversion.explain())
        } else if rewired.contains(&oid) {
            "rewired onto the new view, keeps its identifier".to_owned()
        } else if rebuilt.contains(&oid) {
            match reasons.get(&oid) {
                Some(reason) => format!("rebuilt with a new identifier: {reason}"),
                None => {
                    "rebuilt with a new identifier: it reads a rebuilt materialized view".to_owned()
                }
            }
        } else {
            "untouched: it reads only rewired materialized views".to_owned()
        };
        downstream.push(format!("  materialized view \"{}\": {fate}", view.name));
    }
    let affected: HashSet<ObjectId> = classification.simple_views.iter().copied().collect();
    for view in &descendance.simple_views {
        let oid = view.id.as_object_id();
        let fate = if let Some(columns) = new_columns.get(&oid) {
            format!("bound again on the new materialized views, its columns become ({columns})")
        } else if affected.contains(&oid) {
            "bound again on the new materialized views".to_owned()
        } else {
            "untouched: it reads only rewired materialized views".to_owned()
        };
        downstream.push(format!("  view \"{}\": {fate}", view.name));
    }
    for view in &descendance.views {
        let replaced = rebuilt.contains(&view.id.as_object_id());
        for index in descendance.indexes.get(&view.id).into_iter().flatten() {
            let fate = if replaced {
                "rebuilt on the new materialized view"
            } else {
                "kept, receives the diff of its materialized view"
            };
            downstream.push(format!(
                "  index \"{}\" on \"{}\": {fate}",
                index.name, view.name
            ));
        }
    }
    if downstream.is_empty() {
        lines.push("Downstream: nothing".to_owned());
    } else {
        lines.push("Downstream:".to_owned());
        lines.extend(downstream);
    }
    if let Err(e) = planned {
        lines.push("Replacement refused:".to_owned());
        lines.extend(e.to_string().lines().map(|l| format!("  {l}")));
    }
    Ok(lines)
}

/// `ALTER MATERIALIZED VIEW name AS query` with `alter_in_place`, when the output signature of
/// the view changes: replaces the view, the materialized views downstream of it and their
/// indexes by new ones built with the new definition, under the same names.
pub(super) async fn handle_alter_mv_by_replacement(
    session: Arc<SessionImpl>,
    original: Arc<TableCatalog>,
    name: ObjectName,
    new_query: Box<Query>,
    plan_text: String,
) -> Result<RwPgResponse> {
    if session.config().alter_in_place_keep_shadow() {
        return Err(not_supported(
            "keeping the shadow of this in-place alteration",
            format!(
                "the output signature of \"{}\" changes: the view is replaced by a new \
                 materialized view, there is no shadow to keep.\n{plan_text}",
                original.name
            ),
        ));
    }

    let (descendance, classification, _, converted) =
        classify_replacement(&session, &original, &name, &new_query).await?;
    if !descendance.refused.is_empty() {
        return Err(refused_readers_error(&original, &descendance.refused));
    }
    let PlannedReplacement {
        to_replace,
        refreshed_views,
    } = check_replacement(
        &session,
        &original,
        &name,
        &new_query,
        &descendance,
        &classification,
        &converted,
    )?;
    tracing::info!(
        mv = %original.name,
        downstream = to_replace.len() - 1,
        indexes = to_replace.iter().map(|v| v.indexes.len()).sum::<usize>(),
        views = classification.simple_views.len(),
        refreshed_views = refreshed_views.len(),
        rewired = ?classification.rewired,
        "replacing a materialized view whose output signature changes:\n{plan_text}"
    );

    // Built in the order of `to_replace`; on failure, the shadows built are dropped by the meta
    // service, under the lock of the replacements.
    let mut built: Vec<(Arc<TableCatalog>, ObjectId)> = vec![];
    delay_alteration_after_planning_for_test(&session).await?;
    let rewired_jobs: Vec<JobId> = classification
        .rewired
        .iter()
        .map(|o| o.as_job_id())
        .collect();
    let converted_jobs: Vec<PbAlterInPlaceConvertedJob> = converted
        .iter()
        .map(|(oid, conversion)| conversion.to_pb(oid.as_job_id()))
        .collect();
    let result = build_and_replace(
        &session,
        &to_replace,
        &rewired_jobs,
        converted_jobs,
        &refreshed_views,
        &descendance.reads,
        &mut built,
    )
    .await;
    match result {
        Ok(()) => {
            let indexes: usize = to_replace.iter().map(|v| v.indexes.len()).sum();
            let mut rebuilt = vec![];
            if to_replace.len() > 1 {
                rebuilt.push(format!(
                    "{} materialized view(s) downstream",
                    to_replace.len() - 1
                ));
            }
            if indexes > 0 {
                rebuilt.push(format!("{indexes} index(es)"));
            }
            let kept = rewired_jobs.len() - converted.len();
            let mut rewired = String::new();
            if kept > 0 {
                rewired.push_str(&format!(
                    "; {kept} materialized view(s) downstream read only unchanged columns and \
                     were rewired onto it, keeping their identifier"
                ));
            }
            if !converted.is_empty() {
                rewired.push_str(&format!(
                    "; {} materialized view(s) downstream read widened columns and were \
                     rewired onto it and converted in place, keeping their identifier and state",
                    converted.len()
                ));
            }
            let refreshed = if refreshed_views.is_empty() {
                String::new()
            } else {
                format!(
                    "; the columns of {} view(s) with SELECT * were refreshed: {}",
                    refreshed_views.len(),
                    refreshed_views
                        .iter()
                        .map(|view| format!("\"{}\"", view.in_place.name))
                        .join(", ")
                )
            };
            Ok(PgResponse::builder(StatementType::ALTER_MATERIALIZED_VIEW)
                .notice(format!(
                    "the output signature of \"{}\" changed: it was replaced by a new \
                     materialized view with the same name and a new identifier{}{}{}",
                    original.name,
                    if rebuilt.is_empty() {
                        String::new()
                    } else {
                        format!(", and {} rebuilt", rebuilt.join(" and "))
                    },
                    rewired,
                    refreshed
                ))
                .into())
        }
        Err(e) => {
            if built.is_empty() {
                // Nothing was built (the new view itself failed): the meta service dropped what
                // it created.
                return Err(e);
            }
            let detail =
                drop_built_shadows(&session, &built, &format!("\"{}\" is", original.name)).await?;
            Err(refused_by_meta(
                &e,
                "replacing the materialized view by its new definition",
                format!("{e}\n{detail}"),
            ))
        }
    }
}

/// Asks the meta service to drop the shadows `built` of a failed replacement, the first one first,
/// and says what it did. `altered` starts the sentence that says what is unchanged (`"mv" is`).
async fn drop_built_shadows(
    session: &Arc<SessionImpl>,
    built: &[(Arc<TableCatalog>, ObjectId)],
    altered: &str,
) -> Result<String> {
    let catalog_writer = session.catalog_writer()?;
    // Never decided from the local catalog, which may lag behind the meta service after
    // a lost connection: once the replacement is committed, the shadows are the views,
    // under the same identifiers. The meta service drops a shadow, with the shadows that
    // depend on it, only if it is still the shadow of its view, serialized with the
    // replacement. It drops them itself after a refusal; this covers the other failures.
    let (root, root_shadow) = &built[0];
    Ok(
        match catalog_writer
            .drop_replacement_shadow(root.to_prost(), *root_shadow)
            .await
        {
            Ok(()) => {
                // The shadows downstream read the new view and went with it; dropping them
                // again only covers a shadow that would not depend on it.
                for (view, shadow) in &built[1..] {
                    if let Err(cleanup) = catalog_writer
                        .drop_replacement_shadow(view.to_prost(), *shadow)
                        .await
                    {
                        tracing::debug!(
                            error = %cleanup,
                            view = %view.name,
                            "no shadow left downstream of a failed replacement"
                        );
                    }
                }
                format!("The shadows were dropped; {altered} unchanged.")
            }
            Err(cleanup) => {
                tracing::info!(
                    error = %cleanup,
                    shadow = %root_shadow,
                    "the shadow of a failed replacement was not dropped by the frontend"
                );
                format!("{cleanup}")
            }
        },
    )
}

/// Creates the materialized view `table` with `graph`, for the replacement.
async fn create_shadow_view(
    session: &Arc<SessionImpl>,
    original: &TableCatalog,
    table: TableCatalog,
    graph: PbStreamFragmentGraph,
    dependencies: HashSet<ObjectId>,
    resource_type: streaming_job_resource_type::ResourceType,
    bound_catalog: PbBoundCatalogSnapshot,
) -> Result<Arc<TableCatalog>> {
    let shadow = shadow_name(&original.name);
    {
        let _job_guard =
            session
                .env()
                .creating_streaming_job_tracker()
                .guard(CreatingStreamingJobInfo::new(
                    session.session_id(),
                    original.database_id,
                    original.schema_id,
                    shadow.clone(),
                ));
        execute_with_long_running_notification(
            session.catalog_writer()?.create_materialized_view(
                table.to_prost(),
                graph,
                dependencies,
                resource_type,
                false,
                None,
                // Refused if what its planning bound changed since (a view altered in place, a
                // relation replaced).
                Some(bound_catalog),
                // It takes the settings of the view it replaces.
                Some(original.id.as_job_id()),
            ),
            session,
            "ALTER MATERIALIZED VIEW (replacement, new view)",
            LongRunningNotificationAction::MonitorBackfillJob,
        )
        .await?;
    }
    find_shadow(session, original)?.ok_or_else(|| {
        ErrorCode::InternalError(format!("\"{shadow}\" not found after creation")).into()
    })
}

/// Builds the new materialized views in order, each planned on the new views it reads, then the
/// shadow of each index on them, then asks the meta service to replace every object by its
/// shadow in one catalog transaction, with the new columns of `refreshed_views`. `reads` is what
/// each object reads. `built` receives each new view as soon as it exists.
async fn build_and_replace(
    session: &Arc<SessionImpl>,
    to_replace: &[ToReplace],
    rewired_jobs: &[JobId],
    converted_jobs: Vec<PbAlterInPlaceConvertedJob>,
    refreshed_views: &[ViewChange],
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
    built: &mut Vec<(Arc<TableCatalog>, ObjectId)>,
) -> Result<()> {
    let catalog_writer = session.catalog_writer()?;
    // The binder resolves each replaced view to its new view, and each simple view with a
    // `SELECT *` to its new columns.
    let mut overrides = CatalogOverrides {
        views: refreshed_views
            .iter()
            .map(|view| (view.in_place.id, view.new.clone()))
            .collect(),
        ..Default::default()
    };
    let mut replacements = vec![];
    for view in to_replace {
        let guard = CatalogOverrideGuard::new(session, &overrides);
        let planned = plan_view_shadow(
            session,
            &view.original,
            &view.schema_name,
            &view.name,
            &view.query,
        );
        drop(guard);
        let (table, graph, mut dependencies, resource_type, bound_catalog) =
            planned.map_err(|e| {
                // The definition planned before: a relation that it reads may have changed since,
                // which the user is told rather than the consequence. The replaced objects are
                // bound to their new catalogs, whatever happens to those in place.
                let mut planned_reads = view.planned_reads.clone();
                planned_reads.retain(|oid, _| {
                    !overrides.tables.keys().any(|id| id.as_object_id() == *oid)
                        && !overrides.views.keys().any(|id| id.as_object_id() == *oid)
                });
                let now = see_objects(session, planned_reads.keys().copied());
                changed_since_planning(&view.original.name, &planned_reads, &now).unwrap_or(e)
            })?;
        // Its dependency on the view in place is the DDL lock of the alteration.
        dependencies.insert(view.original.id.as_object_id());
        let shadow = create_shadow_view(
            session,
            &view.original,
            table,
            graph,
            dependencies,
            resource_type,
            bound_catalog.clone(),
        )
        .await?;
        built.push((view.original.clone(), shadow.id.as_object_id()));
        // Checked again by the replacement, for what changed while the shadows were built.
        replacements.push((
            view.original.id.as_object_id(),
            shadow.id.as_object_id(),
            Some(bound_catalog),
        ));
        overrides.tables.insert(view.original.id, shadow);
    }

    for view in to_replace {
        let shadow_table = &overrides.tables[&view.original.id];
        for index in &view.indexes {
            let (graph, index_table, pb_index) = plan_index_shadow(
                session,
                &view.schema_name,
                index,
                shadow_table.clone(),
                &shadow_table.name,
            )?;
            let index_shadow = pb_index.name.clone();
            {
                let _job_guard = session.env().creating_streaming_job_tracker().guard(
                    CreatingStreamingJobInfo::new(
                        session.session_id(),
                        pb_index.database_id,
                        pb_index.schema_id,
                        index_shadow.clone(),
                    ),
                );
                execute_with_long_running_notification(
                    catalog_writer.create_index(
                        pb_index,
                        index_table.to_prost(),
                        graph,
                        streaming_job_resource_type::ResourceType::Regular(true),
                        false,
                        // It takes the settings of the index it replaces.
                        Some(index.id.as_job_id()),
                    ),
                    session,
                    "ALTER MATERIALIZED VIEW (replacement, index)",
                    LongRunningNotificationAction::MonitorBackfillJob,
                )
                .await?;
            }
            let new_index = {
                let reader = session.env().catalog_reader().read_guard();
                reader
                    .get_schema_by_id(view.original.database_id, view.original.schema_id)?
                    .get_any_indexes_by_table_id(shadow_table.id)
                    .into_iter()
                    .find(|i| i.name == index_shadow)
                    .ok_or_else(|| {
                        ErrorCode::InternalError(format!(
                            "index \"{index_shadow}\" not found after creation"
                        ))
                    })?
            };
            replacements.push((index.id.as_object_id(), new_index.id.as_object_id(), None));
        }
    }

    let original = &to_replace[0].original;
    let test_failure = session.config().alter_in_place_test_failure();
    let views = refreshed_views
        .iter()
        .map(|view| (view.to_pb(reads), view.new_query.clone()))
        .collect();
    execute_with_long_running_notification(
        catalog_writer.replace_materialized_view_in_place(
            original.to_prost(),
            replacements,
            rewired_jobs.to_vec(),
            converted_jobs,
            views,
            test_failure,
        ),
        session,
        "ALTER MATERIALIZED VIEW (replacement)",
        LongRunningNotificationAction::DiagnoseBarrierLatency,
    )
    .await
}

#[cfg(test)]
mod tests {
    use risingwave_common::catalog::{ColumnCatalog, ColumnDesc};
    use risingwave_common::types::DataType;
    use risingwave_pb::stream_plan::stream_fragment_graph::PbStreamFragment;
    use risingwave_pb::stream_plan::{PbMaterializeNode, PbStreamNode};

    use super::*;

    fn table(columns: &[(&str, i32, DataType)]) -> TableCatalog {
        TableCatalog {
            columns: columns
                .iter()
                .map(|(name, id, data_type)| {
                    ColumnCatalog::visible(ColumnDesc::named(
                        *name,
                        ColumnId::new(*id),
                        data_type.clone(),
                    ))
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn test_align_column_ids() {
        // Original: k(1), sa(2), mx(3), dropped(5), and the system column `_rw_timestamp`.
        let mut original = table(&[
            ("k", 1, DataType::Int32),
            ("sa", 2, DataType::Int64),
            ("mx", 3, DataType::Int32),
            ("dropped", 5, DataType::Int64),
        ]);
        original.columns.push(ColumnCatalog::rw_timestamp_column());
        // New: sa changes to a non-numeric type, mx widens, n is new, k is kept; planned with
        // ids 1 to 4.
        let mut new = table(&[
            ("k", 1, DataType::Int32),
            ("n", 2, DataType::Int64),
            ("sa", 3, DataType::Varchar),
            ("mx", 4, DataType::Decimal),
        ]);
        new.columns.push(ColumnCatalog::rw_timestamp_column());
        let mut graph = PbStreamFragmentGraph::default();
        graph.fragments.insert(
            0.into(),
            PbStreamFragment {
                node: Some(PbStreamNode {
                    node_body: Some(PbNodeBody::Materialize(Box::new(PbMaterializeNode {
                        table: Some(new.to_prost()),
                        ..Default::default()
                    }))),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        let ids = align_column_ids(&original, &mut new, &mut graph);
        let ids: Vec<i32> = ids.iter().map(|id| id.get_id()).collect();
        // k keeps 1, and mx keeps 3 (a numeric type to another: the readers see the type change);
        // n and sa (non-numeric new type) get ids above every id of the original.
        assert_eq!(ids, vec![1, 6, 7, 3, -1]);
        let PbNodeBody::Materialize(materialize) = graph
            .fragments
            .values()
            .next()
            .unwrap()
            .node
            .as_ref()
            .unwrap()
            .node_body
            .as_ref()
            .unwrap()
        else {
            unreachable!()
        };
        let in_graph: Vec<i32> = materialize
            .table
            .as_ref()
            .unwrap()
            .columns
            .iter()
            .map(|c| c.column_desc.as_ref().unwrap().column_id)
            .filter(|id| *id >= USER_COLUMN_ID_OFFSET)
            .collect();
        assert_eq!(in_graph, vec![1, 6, 7, 3]);
    }

    fn graph(edges: &[(u32, u32)]) -> HashMap<ObjectId, BTreeSet<ObjectId>> {
        // (read, reader)
        let mut readers_of: HashMap<ObjectId, BTreeSet<ObjectId>> = HashMap::new();
        for (read, reader) in edges {
            readers_of
                .entry(ObjectId::new(*read))
                .or_default()
                .insert(ObjectId::new(*reader));
        }
        readers_of
    }

    fn ids(values: &[u32]) -> Vec<ObjectId> {
        values.iter().map(|v| ObjectId::new(*v)).collect()
    }

    /// Kinds by id range: 1-99 materialized views, 100-199 simple views, 200-299 indexes,
    /// 300 and above refused.
    fn kind(oid: ObjectId) -> ReaderKind {
        match oid.as_raw_id() {
            0..100 => ReaderKind::MaterializedView,
            100..200 => ReaderKind::SimpleView,
            200..300 => ReaderKind::Index,
            other => ReaderKind::Refused(format!("sink {other}")),
        }
    }

    #[test]
    fn test_descendance_chain_and_diamond() {
        // 1 → 2 → 3, and 4 reads 1 and 3 (diamond), 5 reads 1 through the view 100 (and
        // directly, as the binder records), 101 reads 3, index 200 on 2.
        let readers_of = graph(&[
            (1, 2),
            (2, 3),
            (1, 4),
            (3, 4),
            (1, 100),
            (100, 5),
            (1, 5),
            (3, 101),
            (2, 200),
        ]);
        let found = descendance_ids(ObjectId::new(1), &readers_of, kind);
        assert_eq!(found.refused, Vec::<String>::new());
        assert_eq!(found.indexes, ids(&[200]));
        assert_eq!(found.simple_views, ids(&[100, 101]));
        // Each view after everything it reads; the altered view first.
        let position = |v: u32| {
            found
                .views
                .iter()
                .position(|o| *o == ObjectId::new(v))
                .unwrap()
        };
        assert_eq!(found.views.len(), 5);
        assert_eq!(position(1), 0);
        assert!(position(2) < position(3));
        assert!(position(3) < position(4));
        assert!(position(1) < position(5));
    }

    #[test]
    fn test_descendance_view_only_path() {
        // 5 reads 1 only through the simple view 100: it is still rebuilt, after the view.
        let readers_of = graph(&[(1, 100), (100, 5)]);
        let found = descendance_ids(ObjectId::new(1), &readers_of, kind);
        assert_eq!(found.views, ids(&[1, 5]));
        assert_eq!(found.simple_views, ids(&[100]));
    }

    #[test]
    fn test_descendance_refused() {
        // A sink on a downstream view, and one on a simple view: both named, sorted, once.
        let readers_of = graph(&[(1, 2), (2, 301), (1, 100), (100, 300), (2, 300)]);
        let found = descendance_ids(ObjectId::new(1), &readers_of, kind);
        assert_eq!(
            found.refused,
            vec!["sink 300".to_owned(), "sink 301".to_owned()]
        );
        // Nothing reached through a refused object.
        let readers_of = graph(&[(1, 300), (300, 2)]);
        let found = descendance_ids(ObjectId::new(1), &readers_of, kind);
        assert_eq!(found.views, ids(&[1]));
        assert_eq!(found.refused, vec!["sink 300".to_owned()]);
    }

    #[test]
    fn test_descendance_alone() {
        let found = descendance_ids(ObjectId::new(7), &HashMap::new(), kind);
        assert_eq!(found.views, ids(&[7]));
        assert!(found.simple_views.is_empty() && found.indexes.is_empty());
    }

    /// What each object reads, from (read, reader) edges.
    fn reads(edges: &[(u32, u32)]) -> HashMap<ObjectId, HashSet<ObjectId>> {
        let mut reads: HashMap<ObjectId, HashSet<ObjectId>> = HashMap::new();
        for (read, reader) in edges {
            reads
                .entry(ObjectId::new(*reader))
                .or_default()
                .insert(ObjectId::new(*read));
        }
        reads
    }

    #[test]
    fn test_classify_rewired_and_untouched() {
        // 2 and 3 read the view 1; 4 reads 2 only; 5 reads 2 and 3.
        let edges = [(1, 2), (1, 3), (2, 4), (2, 5), (3, 5)];
        let found = classify_descendance(&ids(&[1, 2, 3, 4, 5]), &[], &reads(&edges), |_| true);
        assert_eq!(found.rebuilt, ids(&[1]));
        assert_eq!(found.rewired, ids(&[2, 3]));
        assert!(found.simple_views.is_empty());
    }

    #[test]
    fn test_classify_mixed() {
        // 3 is not rewirable: 5, which reads it, is rebuilt; 4 reads the rewired 2 only.
        let edges = [(1, 2), (1, 3), (2, 4), (2, 5), (3, 5)];
        let found = classify_descendance(&ids(&[1, 2, 3, 4, 5]), &[], &reads(&edges), |oid| {
            oid != ObjectId::new(3)
        });
        assert_eq!(found.rebuilt, ids(&[1, 3, 5]));
        assert_eq!(found.rewired, ids(&[2]));
    }

    #[test]
    fn test_classify_through_simple_views() {
        // 2 reads the view through the simple view 100 (the binder records both): rewired as a
        // direct reader. 3 reads the simple view 101 on the rewired 4: untouched, and 101 is not
        // checked again.
        let edges = [(1, 100), (100, 2), (1, 2), (1, 4), (4, 101), (101, 3)];
        let found = classify_descendance(
            &ids(&[1, 2, 4, 3]),
            &ids(&[100, 101]),
            &reads(&edges),
            |_| true,
        );
        assert_eq!(found.rebuilt, ids(&[1]));
        assert_eq!(found.rewired, ids(&[2, 4]));
        assert_eq!(found.simple_views, ids(&[100]));
        // 5 reads the simple view 102 on the rebuilt 4 and the altered view: rebuilt.
        let edges = [(1, 4), (4, 102), (102, 5), (4, 5), (1, 5)];
        let found = classify_descendance(&ids(&[1, 4, 5]), &ids(&[102]), &reads(&edges), |oid| {
            oid != ObjectId::new(4)
        });
        assert_eq!(found.rebuilt, ids(&[1, 4, 5]));
        assert_eq!(found.simple_views, ids(&[102]));
        // Without the dependency on the altered view, which is not expected: rebuilt.
        let edges = [(1, 100), (100, 2)];
        let found = classify_descendance(&ids(&[1, 2]), &ids(&[100]), &reads(&edges), |_| true);
        assert_eq!(found.rebuilt, ids(&[1, 2]));
    }

    #[test]
    fn test_classify_rewirable_reader_of_rebuilt_view() {
        // 3 reads the view and the rebuilt 2: rebuilt even if rewirable.
        let edges = [(1, 2), (1, 3), (2, 3)];
        let found = classify_descendance(&ids(&[1, 2, 3]), &[], &reads(&edges), |oid| {
            oid != ObjectId::new(2)
        });
        assert_eq!(found.rebuilt, ids(&[1, 2, 3]));
        assert!(found.rewired.is_empty());
    }

    #[test]
    fn test_with_last_ident() {
        let name = ObjectName(vec![Ident::new_unchecked("s"), Ident::new_unchecked("mv")]);
        assert_eq!(with_last_ident(&name, "mv__x").to_string(), "s.mv__x");
    }
}
