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

//! Fork: DDL refused while an in-place alteration is in progress (section 9.4 of
//! `docs/fork/alter-view-in-place.md`).
//!
//! An alteration is in progress while its shadow exists: a materialized view named
//! `<view>__alter_in_place_shadow` that depends on the materialized view `<view>` of its schema
//! (the DDL lock of the alteration), or on the sink of that name, altered with a simple view that
//! it reads. It is created at the start of the alteration, before it is
//! built, and disappears with the switch-over, the replacement (which renames it) or the failure
//! of the alteration. Deriving the alterations in progress from the catalog, instead of
//! registering them in memory, leaves nothing behind when a frontend stops in the middle of one:
//! a shadow left behind is reported and dropped by hand like any shadow left behind.
//!
//! While an alteration is in progress, checked in the transaction that records the new object
//! (with `inner` locked for writing, like the creation of the shadow):
//! - no streaming job, simple view or subscription may start reading the altered view, directly
//!   or through the objects downstream of it: a job still being created at the switch-over makes
//!   it refuse and wastes the shadow, and a replacement would not check a new reader;
//! - the shadow is only created if no job downstream of the view is being created, and if the
//!   view still has the name the shadow is named after;
//! - the view, its shadow and the objects that the new definition reads cannot be renamed: the
//!   shadow is tied to the view by its name, and the new definition names what it reads.
//!
//! Outside of any alteration, a new object is also refused when the catalog it was planned
//! against changed since ([`check_bound_catalog_snapshot`]): a simple view altered in place, or a
//! relation replaced or dropped, or the columns that a simple view reads changed, between the planning in the frontend and the transaction that
//! records the object. The guards above only cover the time while the alteration is in progress.
//! So is a streaming job that reads a materialized view converted in place since: the view keeps
//! its identifier, but its rows no longer have the column types of the plan
//! ([`check_planned_row_format_versions`]).

use std::collections::{HashMap, HashSet};

use risingwave_common::catalog::{ColumnCatalog, Field, SYS_CATALOG_START_ID};
use risingwave_common::util::stream_graph_visitor::visit_stream_node;
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::table::TableType;
use risingwave_meta_model::{
    ColumnCatalogArray, JobStatus, ObjectId, SchemaId, SourceId, TableId, ViewId, index, object,
    object_dependency, sink, source, streaming_job, table, view,
};
use risingwave_pb::ddl_service::PbBoundCatalogSnapshot;
use risingwave_pb::plan_common::PbField;
use risingwave_pb::stream_plan::PbStreamFragmentGraph;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QuerySelect};

use crate::controller::alter_in_place::SHADOW_NAME_SUFFIX;
use crate::controller::alter_view_columns::same_view_columns;
use crate::controller::catalog::CatalogController;
use crate::controller::utils::get_referring_objects_cascade;
use crate::{MetaError, MetaResult};

/// An in-place alteration in progress.
#[derive(Debug, Clone)]
struct AlterationInProgress {
    /// The altered materialized view, or sink.
    view_id: ObjectId,
    /// `materialized view` or `sink`.
    kind: &'static str,
    view_name: String,
    /// Its shadow.
    shadow_id: ObjectId,
}

/// The ids of every relation (table or index) named like a shadow, and the alterations in
/// progress among them.
async fn alterations_in_progress<C: ConnectionTrait>(
    db: &C,
) -> MetaResult<(HashSet<ObjectId>, Vec<AlterationInProgress>)> {
    let pattern = format!("%{SHADOW_NAME_SUFFIX}");
    // `_` is a wildcard of `LIKE`: the names are checked again below.
    let tables: Vec<(ObjectId, String, TableType)> = Table::find()
        .select_only()
        .column(table::Column::TableId)
        .column(table::Column::Name)
        .column(table::Column::TableType)
        .filter(table::Column::Name.like(pattern.as_str()))
        .into_tuple()
        .all(db)
        .await?;
    let indexes: Vec<(ObjectId, String)> = Index::find()
        .select_only()
        .column(index::Column::IndexId)
        .column(index::Column::Name)
        .filter(index::Column::Name.like(pattern.as_str()))
        .into_tuple()
        .all(db)
        .await?;
    let mut shadow_like: HashSet<ObjectId> = indexes
        .iter()
        .filter(|(_, name)| name.ends_with(SHADOW_NAME_SUFFIX))
        .map(|(oid, _)| *oid)
        .collect();
    let mut alterations = vec![];
    for (shadow_id, shadow_name, table_type) in tables {
        let Some(view_name) = shadow_name.strip_suffix(SHADOW_NAME_SUFFIX) else {
            continue;
        };
        shadow_like.insert(shadow_id);
        if table_type != TableType::MaterializedView {
            continue;
        }
        if let Some((view_id, kind)) = shadowed_job(db, shadow_id, view_name).await? {
            alterations.push(AlterationInProgress {
                view_id,
                kind,
                view_name: view_name.to_owned(),
                shadow_id,
            });
        }
    }
    Ok((shadow_like, alterations))
}

/// Among the objects that the shadow `shadow_id` depends on, the materialized view or the sink
/// named `view_name` in the schema of the shadow, with its kind.
async fn shadowed_job<C: ConnectionTrait>(
    db: &C,
    shadow_id: ObjectId,
    view_name: &str,
) -> MetaResult<Option<(ObjectId, &'static str)>> {
    let Some(shadow) = Object::find_by_id(shadow_id).one(db).await? else {
        return Ok(None);
    };
    let used: Vec<ObjectId> = ObjectDependency::find()
        .select_only()
        .column(object_dependency::Column::Oid)
        .filter(object_dependency::Column::UsedBy.eq(shadow_id))
        .into_tuple()
        .all(db)
        .await?;
    altered_job_named(db, &used, view_name, shadow.schema_id).await
}

/// Among `candidates`, the materialized view or the sink named `name` in the schema `schema_id`,
/// with its kind. The names of relations are unique in a schema.
async fn altered_job_named<C: ConnectionTrait>(
    db: &C,
    candidates: &[ObjectId],
    name: &str,
    schema_id: Option<SchemaId>,
) -> MetaResult<Option<(ObjectId, &'static str)>> {
    if candidates.is_empty() {
        return Ok(None);
    }
    let tables: Vec<(ObjectId, Option<SchemaId>)> = Table::find()
        .select_only()
        .column(table::Column::TableId)
        .column(object::Column::SchemaId)
        .inner_join(Object)
        .filter(table::Column::TableId.is_in(candidates.iter().map(|oid| oid.as_table_id())))
        .filter(table::Column::Name.eq(name))
        .filter(table::Column::TableType.eq(TableType::MaterializedView))
        .into_tuple()
        .all(db)
        .await?;
    let sinks: Vec<(ObjectId, Option<SchemaId>)> = Sink::find()
        .select_only()
        .column(sink::Column::SinkId)
        .column(object::Column::SchemaId)
        .inner_join(Object)
        .filter(sink::Column::SinkId.is_in(candidates.iter().map(|oid| oid.as_sink_id())))
        .filter(sink::Column::Name.eq(name))
        .into_tuple()
        .all(db)
        .await?;
    let in_schema =
        |(oid, schema): (ObjectId, Option<SchemaId>)| (schema == schema_id).then_some(oid);
    let materialized_view = tables.into_iter().find_map(in_schema);
    Ok(match materialized_view {
        Some(oid) => Some((oid, "materialized view")),
        None => sinks
            .into_iter()
            .find_map(in_schema)
            .map(|oid| (oid, "sink")),
    })
}

/// The objects that read `root`, directly or not.
async fn downstream_of<C: ConnectionTrait>(
    db: &C,
    root: ObjectId,
) -> MetaResult<HashSet<ObjectId>> {
    Ok(get_referring_objects_cascade(root, db)
        .await?
        .into_iter()
        .map(|o| o.oid)
        .collect())
}

fn refused(reason: String) -> MetaError {
    MetaError::permission_denied(reason)
}

/// The statement whose planning a [`PbBoundCatalogSnapshot`] describes, as the refusals name it.
#[derive(Debug, Clone, Copy)]
pub(crate) enum BoundCatalogSubject<'a> {
    /// The creation of a new object.
    Creation,
    /// An in-place alteration, whose new plan for the named object (a materialized view, its
    /// shadow, or a simple view) was planned against the catalog: nothing changed when refused.
    Alteration(&'a str),
}

impl BoundCatalogSubject<'_> {
    fn reader(&self) -> String {
        match self {
            Self::Creation => "the new object".to_owned(),
            Self::Alteration(name) => format!("the new plan of \"{name}\""),
        }
    }

    fn refused(&self, reason: String) -> MetaError {
        match self {
            Self::Creation => refused(reason),
            Self::Alteration(_) => MetaError::concurrent_ddl(reason),
        }
    }

    fn retry(&self) -> &'static str {
        match self {
            Self::Creation => {
                "nothing was created; retry the statement, which binds the current catalog"
            }
            Self::Alteration(_) => {
                "nothing was changed; retry the statement, which binds the current catalog"
            }
        }
    }
}

/// Refuses a new object that reads an object that no longer exists: dropped, or replaced by an
/// in-place alteration that changed the output of a materialized view (the replacement has a
/// new id), since the statement was planned. System catalogs, which the meta service does not
/// store, are ignored. Needs no snapshot: the frontend sent the ids it read.
pub(crate) async fn check_read_objects_exist<C: ConnectionTrait>(
    db: &C,
    read: &HashSet<ObjectId>,
    subject: BoundCatalogSubject<'_>,
) -> MetaResult<()> {
    let mut user_objects: Vec<ObjectId> = read
        .iter()
        .filter(|oid| oid.as_raw_id() < SYS_CATALOG_START_ID as u32)
        .copied()
        .collect();
    if user_objects.is_empty() {
        return Ok(());
    }
    user_objects.sort();
    let existing: HashSet<ObjectId> = Object::find()
        .select_only()
        .column(object::Column::Oid)
        .filter(object::Column::Oid.is_in(user_objects.clone()))
        .into_tuple::<ObjectId>()
        .all(db)
        .await?
        .into_iter()
        .collect();
    if let Some(missing) = user_objects.iter().find(|oid| !existing.contains(*oid)) {
        return Err(subject.refused(format!(
            "the object {missing} that {} reads was dropped or replaced (in-place alteration of \
             a materialized view) since the statement was planned: {}",
            subject.reader(),
            subject.retry()
        )));
    }
    Ok(())
}

/// The `row_format_version` with which the plan of a new job decodes the rows of each table that
/// it scans or looks up.
pub(crate) fn planned_row_format_versions(
    fragment_graph: &PbStreamFragmentGraph,
) -> HashMap<TableId, u32> {
    let mut versions = HashMap::new();
    for fragment in fragment_graph.fragments.values() {
        let Some(node) = &fragment.node else { continue };
        visit_stream_node(node, |node| {
            let desc = match node.node_body.as_ref() {
                Some(PbNodeBody::StreamScan(scan)) => scan.table_desc.as_ref(),
                Some(PbNodeBody::BatchPlan(scan)) => scan.table_desc.as_ref(),
                Some(PbNodeBody::TemporalJoin(join)) => join.table_desc.as_ref(),
                // The lookup of an index by a delta join.
                Some(PbNodeBody::Lookup(lookup)) => lookup
                    .arrangement_table_info
                    .as_ref()
                    .and_then(|info| info.table_desc.as_ref()),
                _ => None,
            };
            if let Some(desc) = desc
                && let Some(version) = desc.row_format_version
            {
                versions.insert(desc.table_id, version);
            }
        });
    }
    versions
}

/// Refuses a new job planned with other column types than those of the rows of a table it reads:
/// the table, which keeps its id, was converted in place since the statement was planned. The job
/// would decode the rows with the wrong types and store wrong values.
pub(crate) async fn check_planned_row_format_versions<C: ConnectionTrait>(
    db: &C,
    planned: &HashMap<TableId, u32>,
    subject: BoundCatalogSubject<'_>,
) -> MetaResult<()> {
    if planned.is_empty() {
        return Ok(());
    }
    let tables = Table::find()
        .filter(table::Column::TableId.is_in(planned.keys().copied()))
        .all(db)
        .await?;
    for table in tables {
        if table.row_format_version() != planned[&table.table_id] {
            return Err(subject.refused(format!(
                "the column types of \"{}\" that {} reads were widened in place (in-place \
                 alteration of a materialized view) since the statement was planned: {}",
                table.name,
                subject.reader(),
                subject.retry()
            )));
        }
    }
    Ok(())
}

/// Refuses a new object (streaming job or simple view) whose planning in the frontend bound a
/// catalog that changed since, `snapshot` being what it bound and `dependencies` the objects it
/// reads:
/// - an object it reads no longer exists: dropped, or replaced by an in-place alteration that
///   changed the output of a materialized view (the replacement has a new id);
/// - a simple view it bound has another definition: altered in place (`ALTER VIEW`, `CREATE OR
///   REPLACE VIEW`), or rewritten by the rename of an object it names. The new object was
///   planned with the former definition, which nothing would switch afterwards;
/// - a simple view it reads is missing from `snapshot`, which is then incomplete.
///
/// Nothing is checked without a snapshot (request of an older frontend). Called in the
/// transaction that records the object, with `inner` locked for writing: an alteration commits
/// either before (and the object is refused here) or after (and the object is one of the readers
/// it sees).
pub(crate) async fn check_bound_catalog_snapshot<C: ConnectionTrait>(
    db: &C,
    dependencies: &HashSet<ObjectId>,
    snapshot: Option<&PbBoundCatalogSnapshot>,
) -> MetaResult<()> {
    check_bound_catalog_snapshot_of(db, dependencies, snapshot, BoundCatalogSubject::Creation).await
}

/// [`check_bound_catalog_snapshot`] for any statement (`subject`), the new plan of an in-place
/// alteration included. A simple view that an alteration overrides with its new definition is
/// recorded in the snapshot with its definition in place: the check passes as long as it runs
/// before the alteration commits that view.
pub(crate) async fn check_bound_catalog_snapshot_of<C: ConnectionTrait>(
    db: &C,
    dependencies: &HashSet<ObjectId>,
    snapshot: Option<&PbBoundCatalogSnapshot>,
    subject: BoundCatalogSubject<'_>,
) -> MetaResult<()> {
    let Some(snapshot) = snapshot else {
        return Ok(());
    };
    check_read_objects_exist(db, dependencies, subject).await?;
    let retry = subject.retry();
    let reader = subject.reader();

    let mut bound_views: Vec<ViewId> = snapshot
        .view_definitions
        .keys()
        .map(|id| ViewId::new(*id))
        .chain(
            dependencies
                .iter()
                .filter(|oid| oid.as_raw_id() < SYS_CATALOG_START_ID as u32)
                .map(|oid| oid.as_view_id()),
        )
        .collect();
    bound_views.sort();
    bound_views.dedup();
    let views: Vec<(ViewId, String, String)> = View::find()
        .select_only()
        .column(view::Column::ViewId)
        .column(view::Column::Name)
        .column(view::Column::Definition)
        .filter(view::Column::ViewId.is_in(bound_views))
        .into_tuple()
        .all(db)
        .await?;
    let mut seen = HashSet::new();
    for (view_id, name, definition) in views {
        seen.insert(view_id.as_raw_id());
        match snapshot.view_definitions.get(&view_id.as_raw_id()) {
            Some(bound) if *bound == definition => {}
            Some(_) => {
                return Err(subject.refused(format!(
                    "the view \"{name}\" that {reader} reads was altered (ALTER VIEW, CREATE OR \
                     REPLACE VIEW, or the rename of an object it names) since the statement was \
                     planned with its former definition: {retry}"
                )));
            }
            None => {
                return Err(subject.refused(format!(
                    "the planning of {reader} did not record the definition of the view \
                     \"{name}\" that it reads: {retry}"
                )));
            }
        }
    }
    if let Some(dropped) = snapshot
        .view_definitions
        .keys()
        .find(|id| !seen.contains(*id))
    {
        return Err(subject.refused(format!(
            "the view {dropped} that {reader} reads was dropped since the statement was planned: \
             {retry}"
        )));
    }
    check_bound_relation_columns(db, snapshot, subject).await
}

/// Refuses a simple view planned with other columns than those of a table, a materialized view or
/// a source it reads: they changed since (`ALTER TABLE`, `ALTER SOURCE`, a schema change of a CDC
/// table, an in-place alteration), and the stored columns of the view would be out of date. Later
/// changes of these columns find the view among the readers of the relation.
async fn check_bound_relation_columns<C: ConnectionTrait>(
    db: &C,
    snapshot: &PbBoundCatalogSnapshot,
    subject: BoundCatalogSubject<'_>,
) -> MetaResult<()> {
    if snapshot.relation_columns.is_empty() {
        return Ok(());
    }
    let ids = || snapshot.relation_columns.keys().copied();
    let tables: Vec<(TableId, String, ColumnCatalogArray)> = Table::find()
        .select_only()
        .columns([
            table::Column::TableId,
            table::Column::Name,
            table::Column::Columns,
        ])
        .filter(table::Column::TableId.is_in(ids().map(TableId::new)))
        .into_tuple()
        .all(db)
        .await?;
    let sources: Vec<(SourceId, String, ColumnCatalogArray)> = Source::find()
        .select_only()
        .columns([
            source::Column::SourceId,
            source::Column::Name,
            source::Column::Columns,
        ])
        .filter(source::Column::SourceId.is_in(ids().map(SourceId::new)))
        .into_tuple()
        .all(db)
        .await?;
    let relations = (tables.into_iter())
        .map(|(id, name, columns)| (id.as_raw_id(), name, columns))
        .chain((sources.into_iter()).map(|(id, name, columns)| (id.as_raw_id(), name, columns)));
    for (id, name, columns) in relations {
        let in_place: Vec<PbField> = (columns.to_protobuf().into_iter())
            .map(ColumnCatalog::from)
            .filter(|c| !c.is_hidden)
            .map(|c| Field::from(&c.column_desc).to_prost())
            .collect();
        let bound = &snapshot.relation_columns[&id].columns;
        let same = if snapshot.accept_added_columns {
            bound.iter().all(|column| {
                in_place.iter().any(|c| {
                    same_view_columns(std::slice::from_ref(c), std::slice::from_ref(column))
                })
            })
        } else {
            same_view_columns(bound, &in_place)
        };
        if !same {
            return Err(subject.refused(format!(
                "the columns of \"{name}\" that {} reads changed since the statement was planned: \
                 {}",
                subject.reader(),
                subject.retry()
            )));
        }
    }
    Ok(())
}

impl CatalogController {
    /// Refuses an in-place alteration whose new plans were planned against a catalog that
    /// changed since: each item is the name of the planned object, the objects its new plan reads
    /// and what its planning bound (see [`check_bound_catalog_snapshot_of`]). Called before the
    /// alteration changes anything (its intents, its catalog update), under the reschedule lock
    /// held until its catalog commit: every other operation that changes what a plan binds (an
    /// in-place `ALTER VIEW`, switch-over or replacement) holds it until its own catalog commit,
    /// so nothing it checked changes before this alteration commits.
    pub(crate) async fn check_alteration_bound_catalogs(
        &self,
        plans: &[(&str, &HashSet<ObjectId>, Option<&PbBoundCatalogSnapshot>)],
    ) -> MetaResult<()> {
        let inner = self.inner.read().await;
        for &(name, dependencies, snapshot) in plans {
            check_bound_catalog_snapshot_of(
                &inner.db,
                dependencies,
                snapshot,
                BoundCatalogSubject::Alteration(name),
            )
            .await?;
        }
        Ok(())
    }

    /// Refuses the new plan `fragment_graph` of the materialized view `name` if a table it reads
    /// was converted in place since it was planned, see [`check_planned_row_format_versions`].
    /// Called under the reschedule lock, as [`Self::check_alteration_bound_catalogs`].
    pub(crate) async fn check_alteration_row_formats(
        &self,
        name: &str,
        fragment_graph: &PbStreamFragmentGraph,
    ) -> MetaResult<()> {
        let inner = self.inner.read().await;
        check_planned_row_format_versions(
            &inner.db,
            &planned_row_format_versions(fragment_graph),
            BoundCatalogSubject::Alteration(name),
        )
        .await
    }

    /// Refuses a new object named `name` in the schema `schema_id` that reads `dependencies` (a
    /// streaming job, a simple view or a subscription) while the materialized view it reads, directly or through the
    /// objects downstream of it, is being altered in place. The shadows of an alteration are not
    /// refused; the shadow of a materialized view (`is_materialized_view`) is checked against
    /// the view instead. Called with `inner` locked
    /// for writing, in the transaction that records the object.
    pub(crate) async fn check_no_reader_of_object_altered_in_place<C: ConnectionTrait>(
        &self,
        db: &C,
        name: &str,
        schema_id: SchemaId,
        is_materialized_view: bool,
        dependencies: &HashSet<ObjectId>,
    ) -> MetaResult<()> {
        if let Some(view_name) = name.strip_suffix(SHADOW_NAME_SUFFIX) {
            if is_materialized_view {
                return check_alter_in_place_shadow_creation(
                    db,
                    name,
                    view_name,
                    schema_id,
                    dependencies,
                )
                .await;
            }
            // The shadow of an index of a replaced view.
            return Ok(());
        }
        if dependencies.is_empty() {
            return Ok(());
        }
        let (_, alterations) = alterations_in_progress(db).await?;
        for alteration in alterations {
            let mut reached = downstream_of(db, alteration.view_id).await?;
            reached.insert(alteration.view_id);
            if dependencies.iter().any(|oid| reached.contains(oid)) {
                return Err(refused(format!(
                    "the {} \"{}\" that the new object reads, directly or not, is being altered in \
                     place (its shadow \"{}{SHADOW_NAME_SUFFIX}\" exists): retry once the \
                     alteration is finished, or drop the shadow to cancel it",
                    alteration.kind, alteration.view_name, alteration.view_name
                )));
            }
        }
        Ok(())
    }

    /// Refuses to rename `object_id` (`RENAME TO`, `SWAP WITH`) while it is altered in place, is
    /// the shadow of an alteration, or is read by the new definition of an alteration. Called
    /// with `inner` locked for writing, in the transaction of the rename.
    pub(crate) async fn check_rename_not_altered_in_place<C: ConnectionTrait>(
        &self,
        db: &C,
        object_id: ObjectId,
    ) -> MetaResult<()> {
        if self
            .views_altered_in_place
            .lock()
            .iter()
            .any(|view_id| view_id.as_object_id() == object_id)
        {
            return Err(refused(format!(
                "the view {object_id} is being altered in place (ALTER VIEW with \
                 alter_in_place): retry the rename once the alteration is finished"
            )));
        }
        let (shadow_like, alterations) = alterations_in_progress(db).await?;
        if alterations.is_empty() && !shadow_like.contains(&object_id) {
            return Ok(());
        }
        if shadow_like.contains(&object_id) {
            return Err(refused(format!(
                "the object {object_id} is the shadow of an in-place alteration, which is being \
                 altered in place: it cannot be renamed"
            )));
        }
        let shadows: HashMap<ObjectId, &AlterationInProgress> =
            alterations.iter().map(|a| (a.shadow_id, a)).collect();
        let readers: Vec<ObjectId> = ObjectDependency::find()
            .select_only()
            .column(object_dependency::Column::UsedBy)
            .filter(object_dependency::Column::Oid.eq(object_id))
            .into_tuple()
            .all(db)
            .await?;
        if let Some(alteration) = readers.iter().find_map(|oid| shadows.get(oid)) {
            return Err(refused(format!(
                "the {} \"{}\" is being altered in place (its shadow \"{}{}\" exists), and the \
                 object {object_id} is that object or is read by its new definition: retry the \
                 rename once the alteration is finished",
                alteration.kind, alteration.view_name, alteration.view_name, SHADOW_NAME_SUFFIX
            )));
        }
        Ok(())
    }
}

/// The creation of the shadow `shadow_name` of the materialized view or sink `view_name`, in the schema
/// `schema_id`: the view must still have that name (it is among the `dependencies` of the
/// shadow, its DDL lock), and no job downstream of it may be being created, which would make the
/// switch-over refuse after the shadow is built. Shadows of other alterations do not count.
async fn check_alter_in_place_shadow_creation<C: ConnectionTrait>(
    db: &C,
    shadow_name: &str,
    view_name: &str,
    schema_id: SchemaId,
    dependencies: &HashSet<ObjectId>,
) -> MetaResult<()> {
    let dependencies: Vec<ObjectId> = dependencies.iter().copied().collect();
    let Some((view_id, _)) =
        altered_job_named(db, &dependencies, view_name, Some(schema_id)).await?
    else {
        return Err(refused(format!(
            "the shadow \"{shadow_name}\" does not read a materialized view or a sink named \"{view_name}\": \
             it was renamed or dropped since the alteration was planned. Nothing was built; retry"
        )));
    };
    let (shadow_like, _) = alterations_in_progress(db).await?;
    let downstream: Vec<ObjectId> = downstream_of(db, view_id)
        .await?
        .into_iter()
        .filter(|oid| !shadow_like.contains(oid))
        .collect();
    if downstream.is_empty() {
        return Ok(());
    }
    let creating: Vec<ObjectId> = StreamingJob::find()
        .select_only()
        .column(streaming_job::Column::JobId)
        .filter(streaming_job::Column::JobId.is_in(downstream.iter().map(|oid| oid.as_job_id())))
        .filter(streaming_job::Column::JobStatus.ne(JobStatus::Created))
        .into_tuple()
        .all(db)
        .await?;
    if let Some(job) = creating.first() {
        return Err(refused(format!(
            "the job {job} that reads \"{view_name}\", directly or not, is being created: the \
             switch-over would be refused once the shadow is built. Nothing was built; retry once \
             the job is created"
        )));
    }
    Ok(())
}
