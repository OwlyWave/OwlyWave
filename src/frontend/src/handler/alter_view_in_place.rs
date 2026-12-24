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

//! `ALTER VIEW ... AS` and `CREATE OR REPLACE VIEW` of a simple view with `alter_in_place`
//! (section 10 of `docs/fork/alter-view-in-place.md`).
//!
//! A simple view has no fragment and no state: it is inlined into the materialized views that
//! read it. Changing it replans each of them with the new query of the view (the binder reads
//! the new definition instead of the catalog, [`CatalogOverrides`]),
//! and alters each of them in place. The materialized views may read each other. The same goes
//! for a set of simple views and materialized views altered at once ([`AlterationSet`]).
//!
//! The columns of the view may change: the simple views that read it with a `SELECT *` get their
//! new columns in the same commit ([`super::alter_view_columns`]); a materialized view whose own
//! columns would change makes the statement refused.
//!
//! 1. every materialized view is planned and its impact plan computed first: if any of them
//!    would be refused, by the frontend or by the dry run of the meta service, the whole
//!    statement is refused before anything is built;
//! 2. one shadow is built per materialized view whose plan changes, one after the other;
//! 3. the meta service switches all of them in one atomic switch-over and commits the new
//!    definitions of the views with them. A refusal there drops every shadow and leaves
//!    everything unchanged.
//!
//! Without the variable, `ALTER VIEW ... AS` and `CREATE OR REPLACE VIEW` keep the upstream
//! behavior (not implemented).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use itertools::Itertools;
use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::catalog::TableId;
use risingwave_common::error::code::PostgresErrorCode;
use risingwave_common::id::ObjectId;
use risingwave_common::util::alter_plan_diff::{ShadowOptions, ShadowPlan, StoredCopy};
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_connector::sink::catalog::SinkCatalog;
use risingwave_pb::catalog::{PbCreateType, PbView};
use risingwave_pb::ddl_service::{
    AlterViewInPlaceRequest, PbAlterInPlaceJob, PbAlterInPlaceView, PbBoundCatalogSnapshot,
    streaming_job_resource_type,
};
use risingwave_pb::stream_plan::PbAlterInPlaceViewColumns;
use risingwave_sqlparser::ast::{Ident, ObjectName, Query, Statement};
use thiserror_ext::AsReport;

use super::alter_mv_in_place::{
    AlterInPlacePlan, SHADOW_NAME_SUFFIX, check_no_alter_in_place_in_progress, find_shadow,
    gen_alter_in_place_plan, not_supported, shadow_name,
};
use super::alter_mv_output_signature::{check_ownership_of_changed, plan_set_replacement};
use super::alter_view_columns::{
    CatalogOverrideGuard, CatalogOverrides, ReboundView, check_same_relations, describe_columns,
    rebound_reader_of_view, same_columns, view_columns_change,
};
use super::alter_view_in_place_sink::{check_same_relations_of_sink, gen_alter_in_place_sink_plan};
use super::create_view::plan_view_query;
use super::explain::ExplainRow;
use super::util::{
    LongRunningNotificationAction, delay_alteration_after_planning_for_test,
    execute_with_long_running_notification,
};
use super::{HandlerArgs, RwPgResponse, RwPgResponseBuilderExt};
use crate::TableCatalog;
use crate::binder::Binder;
use crate::catalog::root_catalog::SchemaPath;
use crate::catalog::table_catalog::TableType;
use crate::catalog::view_catalog::{ViewCatalog, view_columns_to_prost};
use crate::error::{ErrorCode, Result, RwError};
use crate::scheduler::streaming_manager::CreatingStreamingJobInfo;
use crate::session::SessionImpl;

/// The simple view `name`, checked for alteration by the current user.
pub(super) fn fetch_view_for_alter(
    session: &SessionImpl,
    name: &ObjectName,
) -> Result<Arc<ViewCatalog>> {
    let db_name = session.database();
    let (schema_name, view_name) = Binder::resolve_schema_qualified_name(&db_name, name)?;
    let search_path = session.config().search_path();
    let user_name = session.user_name();
    let schema_path = SchemaPath::new(schema_name.as_deref(), &search_path, &user_name);
    let reader = session.env().catalog_reader().read_guard();
    let (view, schema_name) = reader.get_view_by_name(&db_name, schema_path, &view_name)?;
    session.check_privilege_for_drop_alter(schema_name, &**view)?;
    Ok(view.clone())
}

/// `CREATE OR REPLACE VIEW` with `alter_in_place`: creates the view if it does not exist,
/// alters it in place otherwise.
pub async fn handle_create_or_replace_view(
    handler_args: HandlerArgs,
    if_not_exists: bool,
    name: ObjectName,
    columns: Vec<Ident>,
    query: Query,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let exists = {
        let db_name = session.database();
        let (schema_name, view_name) = Binder::resolve_schema_qualified_name(&db_name, &name)?;
        let search_path = session.config().search_path();
        let user_name = session.user_name();
        let schema_path = SchemaPath::new(schema_name.as_deref(), &search_path, &user_name);
        let reader = session.env().catalog_reader().read_guard();
        reader
            .get_view_by_name(&db_name, schema_path, &view_name)
            .is_ok()
    };
    if !exists {
        return super::create_view::handle_create_view(
            handler_args,
            if_not_exists,
            name,
            columns,
            query,
        )
        .await;
    }
    handle_alter_view_in_place(
        handler_args,
        name,
        columns,
        Box::new(query),
        StatementType::CREATE_VIEW,
    )
    .await
}

/// A materialized view that reads an altered view or has a new definition, or a sink that reads
/// an altered view directly, replanned.
struct DependentPlan {
    plan: AlterInPlacePlan,
    /// The query of the materialized view or of the sink, as in its (new) definition.
    query: Box<Query>,
}

impl DependentPlan {
    /// `materialized view "m"`, `sink "s"`.
    fn describe(&self) -> String {
        describe_job(&self.plan)
    }
}

fn describe_job(plan: &AlterInPlacePlan) -> String {
    let kind = if plan.is_sink {
        "sink"
    } else {
        "materialized view"
    };
    format!("{kind} \"{}\"", plan.original.name)
}

/// A simple view to alter: its new columns and query, as in the statement.
pub struct ViewAlteration {
    pub view: Arc<ViewCatalog>,
    pub columns: Vec<Ident>,
    pub query: Box<Query>,
}

/// A materialized view to alter: its name, qualified by its schema, and its new query.
pub struct MaterializedViewAlteration {
    pub mv: Arc<TableCatalog>,
    pub name: ObjectName,
    pub query: Box<Query>,
}

/// Simple views and materialized views altered together, which take their new definitions in one
/// atomic switch-over ([`alter_set_in_place`]). The definitions may read each other: each one is
/// planned with the new definitions of the simple views. The materialized views that read an
/// altered simple view need not be listed. A simple view listed after another one that it reads
/// takes its new columns.
#[derive(Default)]
pub struct AlterationSet {
    pub views: Vec<ViewAlteration>,
    pub materialized_views: Vec<MaterializedViewAlteration>,
    /// Whether the materialized views may be replaced, with new identifiers, when the output
    /// signature of one of them changes (DDL transactions). Refused otherwise.
    pub allow_replacement: bool,
    /// What the new definition of each altered object reads. Only read with `allow_replacement`.
    pub new_reads: HashMap<ObjectId, HashSet<ObjectId>>,
}

impl AlterationSet {
    pub fn is_empty(&self) -> bool {
        self.views.is_empty() && self.materialized_views.is_empty()
    }

    /// The names of the altered objects, as in `"{}"`: `v", "w`.
    pub(super) fn names(&self) -> String {
        let views = self.views.iter().map(|v| &v.view.name);
        views
            .chain(self.materialized_views.iter().map(|m| &m.mv.name))
            .join("\", \"")
    }

    /// The altered objects, for the messages: `the view "v"`.
    fn describe(&self) -> String {
        let names = |one: &str, many: &str, names: Vec<&str>| match names.as_slice() {
            [] => None,
            [name] => Some(format!("the {one} \"{name}\"")),
            names => Some(format!(
                "the {many} {}",
                names
                    .iter()
                    .map(|n| format!("\"{n}\""))
                    .collect::<Vec<_>>()
                    .join(", ")
            )),
        };
        let views = self.views.iter().map(|v| v.view.name.as_str()).collect();
        let mvs = self
            .materialized_views
            .iter()
            .map(|m| m.mv.name.as_str())
            .collect();
        [
            names("view", "views", views),
            names("materialized view", "materialized views", mvs),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" and ")
    }
}

/// A simple view of the set, planned with its new query.
struct PlannedView {
    view: PbView,
    dependencies: HashSet<ObjectId>,
    bound_catalog: PbBoundCatalogSnapshot,
}

/// `ALTER VIEW name AS query` (and `CREATE OR REPLACE VIEW` of an existing view) with
/// `alter_in_place`: gives the view its new query and alters every materialized view that reads
/// it in place, in one atomic switch-over.
pub async fn handle_alter_view_in_place(
    handler_args: HandlerArgs,
    name: ObjectName,
    columns: Vec<Ident>,
    query: Box<Query>,
    statement_type: StatementType,
) -> Result<RwPgResponse> {
    let view = fetch_view_for_alter(handler_args.session.as_ref(), &name)?;
    let set = AlterationSet {
        views: vec![ViewAlteration {
            view,
            columns,
            query,
        }],
        ..Default::default()
    };
    Box::pin(alter_set_in_place(handler_args, set, statement_type)).await
}

/// The refusals of the alteration of a set, and how they name it.
struct SetNames {
    /// The altered objects.
    subject: String,
    several: bool,
    readers: &'static str,
}

impl SetNames {
    fn new(set: &AlterationSet) -> Self {
        let several = set.views.len() + set.materialized_views.len() > 1;
        Self {
            subject: set.describe(),
            several,
            readers: if several {
                "the materialized views and sinks that read them"
            } else {
                "the materialized views and sinks that read it"
            },
        }
    }

    fn refuse(&self, detail: impl std::fmt::Display) -> RwError {
        not_supported(
            if self.several {
                "altering these views in place"
            } else {
                "altering this view in place"
            },
            format!(
                "{detail}\n{} {} unchanged.",
                capitalize(&self.subject),
                if self.several { "are" } else { "is" }
            ),
        )
    }
}

/// The new definitions of a set, planned together against the catalog in place ([`plan_set`]).
struct PlannedSet {
    /// The altered simple views, in the order of the set.
    views: Vec<PlannedView>,
    /// The simple views that read one of them, with their columns and what they depend on
    /// afterwards.
    dependent_views: Vec<PbAlterInPlaceViewColumns>,
    /// The materialized views of the set, and those that read an altered simple view.
    dependents: Vec<DependentPlan>,
}

fn plan_text(plan: &AlterInPlacePlan) -> String {
    plan.diff.explain_lines().join("\n")
}

impl PlannedSet {
    /// The materialized views whose plan changes.
    ///
    /// They may read each other: the shadow of the downstream one is built on what the upstream
    /// one contains now, and the change of the upstream one reaches it during the switch-over.
    fn changed(&self) -> impl Iterator<Item = &DependentPlan> {
        self.dependents
            .iter()
            .filter(|d| !d.plan.diff.is_unchanged())
    }

    /// Why materialized views cannot be altered in place, according to their impact plans.
    fn refusals(&self) -> Vec<String> {
        self.dependents
            .iter()
            .filter(|d| !d.plan.diff.is_supported())
            .map(|d| {
                format!(
                    "{} cannot be altered in place:\n{}",
                    d.describe(),
                    plan_text(&d.plan)
                )
            })
            .collect()
    }

    /// The shadow of each materialized view whose plan changes, or why some have none.
    fn shadows(
        &self,
        subject: &str,
    ) -> std::result::Result<Vec<(&AlterInPlacePlan, ShadowPlan)>, Vec<String>> {
        let mut shadows = vec![];
        let mut refusals = vec![];
        for dependent in self.changed() {
            let plan = &dependent.plan;
            let shadow_name = shadow_name(&plan.original.name);
            let options = ShadowOptions {
                job_table: &plan.table,
                name: shadow_name.clone(),
                definition: format!(
                    "CREATE MATERIALIZED VIEW {} AS {}",
                    Ident::from_real_value(&shadow_name),
                    dependent.query
                ),
                vnode_count: plan.vnode_count,
            };
            match plan.diff.build_shadow(plan.graph.clone(), &options) {
                Ok(shadow) => {
                    tracing::info!(
                        altered = %subject,
                        mv = %plan.original.name,
                        "planned the shadow of an in-place alteration:\n{}\n{}",
                        plan_text(plan),
                        shadow.explain_lines().join("\n")
                    );
                    shadows.push((plan, shadow));
                }
                Err(e) => refusals.push(format!(
                    "{}: {e}\n{}",
                    dependent.describe(),
                    plan_text(plan)
                )),
            }
        }
        if refusals.is_empty() {
            Ok(shadows)
        } else {
            Err(refusals)
        }
    }

    /// The request of the switch-over, without the shadows, which do not exist yet.
    fn dry_run_request(&self, test_failure: String) -> AlterViewInPlaceRequest {
        let mut views = self.views.iter().map(|v| PbAlterInPlaceView {
            view: Some(v.view.clone()),
            dependencies: v.dependencies.iter().map(|id| id.as_raw_id()).collect(),
            bound_catalog: Some(v.bound_catalog.clone()),
        });
        let first_view = views.next().unwrap_or_default();
        AlterViewInPlaceRequest {
            view: first_view.view,
            view_dependencies: first_view.dependencies,
            bound_catalog: first_view.bound_catalog,
            more_views: views.collect(),
            dependent_views: self.dependent_views.clone(),
            jobs: self
                .dependents
                .iter()
                .map(|DependentPlan { plan, .. }| PbAlterInPlaceJob {
                    table: Some(plan.table.clone()),
                    fragment_graph: Some(plan.graph.clone()),
                    shadow_job_id: None,
                    dependencies: plan.dependencies.iter().map(|id| id.as_raw_id()).collect(),
                    bound_catalog: Some(plan.bound_catalog.clone()),
                    is_sink: plan.is_sink,
                })
                .collect(),
            test_failure,
            dry_run: true,
            skip_cleanup: false,
        }
    }
}

/// Plans the new definitions of `set`, and every materialized view that reads one of its simple
/// views, against the catalog and the fragments in place. Refused when one of the definitions no
/// longer binds, naming all of these; the impact plans of the materialized views may still refuse
/// the alteration ([`PlannedSet::refusals`], [`PlannedSet::shadows`]).
async fn plan_set(
    handler_args: &HandlerArgs,
    set: &AlterationSet,
    names: &SetNames,
) -> Result<PlannedSet> {
    let session = handler_args.session.clone();
    let mut references: HashMap<ObjectId, HashSet<ObjectId>> = HashMap::new();
    {
        let reader = session.env().catalog_reader().read_guard();
        for dependency in reader.iter_object_dependencies() {
            references
                .entry(dependency.object_id)
                .or_default()
                .insert(dependency.referenced_object_id);
        }
    }
    let altered: Vec<&ViewCatalog> = set.views.iter().map(|v| v.view.as_ref()).collect();
    // The materialized views to replan, with their schema, and their new query if it changes; the
    // simple views that read an altered one and are not altered themselves.
    let mut materialized_views: Vec<ToReplan> = set
        .materialized_views
        .iter()
        .map(|m| (m.mv.clone(), m.name.clone(), Some(m.query.clone())))
        .collect();
    let mut sinks: Vec<(Arc<SinkCatalog>, ObjectName)> = vec![];
    let mut reader_views: Vec<Arc<ViewCatalog>> = vec![];
    for view in &altered {
        collect_readers(
            session.as_ref(),
            view,
            &references,
            &mut materialized_views,
            &mut sinks,
            &mut reader_views,
        )?
        .map_err(|e| names.refuse(e))?;
    }
    reader_views.retain(|v| altered.iter().all(|a| a.id != v.id));

    // Every materialized view that a simple view of the set makes change, all named at once. Those
    // that the set redefines are checked when they are planned.
    let mut downstream = vec![];
    {
        let reader = session.env().catalog_reader().read_guard();
        for (mv, _, new_query) in &materialized_views {
            if new_query.is_none() {
                let schema = reader.get_schema_by_id(mv.database_id, mv.schema_id)?;
                downstream.push((mv.clone(), schema.name()));
            }
        }
    }
    check_ownership_of_changed(
        session.as_ref(),
        &set.names(),
        downstream
            .iter()
            .map(|(mv, schema)| (&**mv, schema.as_str())),
    )?;

    // The simple views, each one planned with the new definitions of the previous ones. The
    // simple views that read one of them are bound again: when its columns change, those with a
    // `SELECT *` over it get new columns, the others must keep theirs; and they depend on what
    // its new query reads. Every reader of a view depends on it directly, so each simple view is
    // bound after those it reads.
    let mut all_references = references.clone();
    let mut planned_views: Vec<PlannedView> = vec![];
    let mut overrides = CatalogOverrides::default();
    let mut dependent_views = vec![];
    let mut problems: Vec<String> = vec![];
    let mut not_planned: HashSet<ObjectId> = altered.iter().map(|v| v.id.as_object_id()).collect();
    // The altered views whose columns change, and how.
    let mut column_changes: Vec<(ObjectId, String)> = vec![];
    for ViewAlteration {
        view,
        columns,
        query,
    } in &set.views
    {
        let (dependencies, fields, query_column_names, bound_catalog) = {
            let _overrides = CatalogOverrideGuard::new(session.as_ref(), &overrides);
            plan_view_query(handler_args.clone(), columns.clone(), query)?
        };
        let new_view = PbView {
            id: view.id,
            schema_id: view.schema_id,
            database_id: view.database_id,
            name: view.name.clone(),
            properties: Default::default(),
            owner: view.owner,
            sql: query.to_string(),
            columns: view_columns_to_prost(&fields, &query_column_names),
            created_at_epoch: None,
            created_at_cluster_version: None,
        };
        // A cycle, through the definitions in place or the new ones: a new definition may not read
        // an object that reads it in place either, even if this one no longer does in the end.
        // Checked before anything else is bound: binding a cycle would never end.
        let view_oid = view.id.as_object_id();
        all_references
            .entry(view_oid)
            .or_default()
            .extend(&dependencies);
        if reads(&all_references, view_oid, view_oid) {
            return Err(names.refuse(if names.several {
                format!(
                    "the new query of the view \"{}\" reads the view, or an object that reads \
                     the view",
                    view.name
                )
            } else {
                "the new query reads the view, or an object that reads the view".to_owned()
            }));
        }
        overrides
            .views
            .insert(view.id, ViewCatalog::from(&new_view));
        planned_views.push(PlannedView {
            view: new_view,
            dependencies,
            bound_catalog,
        });
        not_planned.remove(&view_oid);
        if !same_columns(&view.columns, &fields) {
            column_changes.push((
                view_oid,
                format!(
                    "the columns of the view{}, from ({}) to ({})",
                    if names.several {
                        format!(" \"{}\"", view.name)
                    } else {
                        String::new()
                    },
                    describe_columns(&view.columns),
                    describe_columns(&fields)
                ),
            ));
        }

        loop {
            let waiting: HashSet<ObjectId> = reader_views
                .iter()
                .map(|v| v.id.as_object_id())
                .chain(not_planned.iter().copied())
                .collect();
            let (ready, blocked): (Vec<_>, Vec<_>) = reader_views.into_iter().partition(|v| {
                references
                    .get(&v.id.as_object_id())
                    .is_none_or(|read| read.is_disjoint(&waiting))
            });
            reader_views = blocked;
            if ready.is_empty() {
                break;
            }
            for dependent in ready {
                let read = references.get(&dependent.id.as_object_id());
                let changes = column_changes
                    .iter()
                    .filter(|(oid, _)| read.is_some_and(|read| read.contains(oid)))
                    .map(|(_, change)| change.as_str())
                    .collect::<Vec<_>>();
                let rebound = match rebound_reader_of_view(
                    &session,
                    &dependent,
                    &references,
                    &overrides,
                    &altered,
                ) {
                    Ok(rebound) => rebound,
                    Err(e) if !changes.is_empty() => {
                        problems.push(format!(
                            "the new query changes {}, and the view \"{}\" that reads it cannot \
                             follow: {e}",
                            changes.join(", and "),
                            dependent.name
                        ));
                        continue;
                    }
                    // Its columns do not depend on this alteration. It keeps what it depends on,
                    // with what the new queries read: nothing that it reads is missing.
                    Err(e) => {
                        tracing::warn!(
                            view = %dependent.name,
                            error = %e,
                            "cannot bind a reader of an altered view"
                        );
                        let mut dependencies = read.cloned().unwrap_or_default();
                        for planned in &planned_views {
                            if dependencies.contains(&planned.view.id.as_object_id()) {
                                dependencies.extend(&planned.dependencies);
                            }
                        }
                        ReboundView {
                            refreshed: None,
                            dependencies,
                        }
                    }
                };
                // Sent even if its columns do not change: the meta service checks that no view
                // that reads the altered view is missing.
                dependent_views.push(view_columns_change(
                    &dependent,
                    rebound.refreshed.as_ref().unwrap_or(&dependent),
                    &references,
                    &rebound.dependencies,
                ));
                if let Some(new) = rebound.refreshed {
                    overrides.views.insert(dependent.id, new);
                }
            }
        }
    }
    if let Some(view) = reader_views.first() {
        return Err(names.refuse(format!(
            "the view \"{}\" and the views that it reads read each other",
            view.name
        )));
    }

    if !problems.is_empty() && !names.several {
        return Err(names.refuse(problems.join("\n")));
    }

    // The materialized views whose definition does not change, and the sinks, are planned in this
    // session: they must read the same relations as when they were created.
    for (mv, _, new_query) in &materialized_views {
        if new_query.is_none()
            && let Statement::CreateView { query, .. } = mv.create_sql_ast()?
        {
            check_same_relations(
                &session,
                "materialized view",
                &mv.name,
                mv.id.as_object_id(),
                &query,
                &altered,
                &references,
            )
            .map_err(|e| names.refuse(e))?;
        }
    }
    for (sink, _) in &sinks {
        check_same_relations_of_sink(&session, sink, &altered, &references)?
            .map_err(|e| names.refuse(e))?;
    }

    // Replan every materialized view with the new definitions of the views, against its
    // fragments in place. Nothing is built before all of them are accepted.
    let mut dependents: Vec<DependentPlan> = vec![];
    let _overrides = CatalogOverrideGuard::new(session.as_ref(), &overrides);
    for (mv, mv_name, new_query) in materialized_views {
        if mv.name.ends_with(SHADOW_NAME_SUFFIX) {
            return Err(names.refuse(format!(
                "an in-place alteration of a materialized view that reads the view is in \
                 progress: its shadow \"{}\" exists",
                mv.name
            )));
        }
        if !mv.is_created() {
            return Err(names.refuse(format!(
                "the materialized view \"{}\" that reads the view is being created",
                mv.name
            )));
        }
        check_no_alter_in_place_in_progress(session.as_ref(), &mv)?;
        let new_definition = new_query.is_some();
        let query = match new_query {
            Some(query) => query,
            None => match mv.create_sql_ast()? {
                Statement::CreateView { query, .. } => query,
                _ => {
                    return Err(ErrorCode::InternalError(format!(
                        "unexpected definition of the materialized view \"{}\"",
                        mv.name
                    ))
                    .into());
                }
            },
        };
        match gen_alter_in_place_plan(handler_args.clone(), mv_name, query.clone()).await {
            Ok(mut plan) => {
                if !new_definition {
                    // The definition of the materialized view does not change: it names the view.
                    plan.table.definition = plan.original.definition.clone();
                }
                dependents.push(DependentPlan { plan, query });
            }
            Err(e) if names.several => problems.push(if new_definition {
                format!(
                    "the new definition of the materialized view \"{}\" cannot be planned: {e}",
                    mv.name
                )
            } else {
                format!(
                    "the materialized view \"{}\", which reads an altered view, cannot be \
                     planned again: {e}",
                    mv.name
                )
            }),
            Err(e) if !column_changes.is_empty() => {
                return Err(names.refuse(format!(
                    "the new query changes the columns of the view, and the materialized view \
                     \"{}\" that reads it cannot be planned again: {e}",
                    mv.name
                )));
            }
            Err(e) => return Err(e),
        }
    }
    for (sink, sink_name) in sinks {
        if !sink.is_created() {
            return Err(names.refuse(format!(
                "the sink \"{}\" that reads the view is being created",
                sink.name
            )));
        }
        match gen_alter_in_place_sink_plan(handler_args.clone(), &sink, sink_name).await {
            Ok((plan, query)) => {
                check_no_alter_in_place_in_progress(session.as_ref(), &plan.original)?;
                dependents.push(DependentPlan { plan, query });
            }
            Err(e) => problems.push(format!(
                "the sink \"{}\", which reads an altered view, cannot be planned again: {e}",
                sink.name
            )),
        }
    }
    if !problems.is_empty() {
        return Err(names.refuse(problems.join("\n")));
    }
    Ok(PlannedSet {
        views: planned_views,
        dependent_views,
        dependents,
    })
}

/// `error` with the message `detail`: [`not_supported`], but for a conflict with a concurrent DDL,
/// which keeps its SQLSTATE (`40001`).
pub(super) fn refused_by_meta(error: &RwError, what: &str, detail: String) -> RwError {
    if error.is_serialization_failure() {
        ErrorCode::Transaction(
            PostgresErrorCode::SerializationFailure,
            format!("Not supported: {what}\nHINT: {detail}"),
        )
        .into()
    } else {
        not_supported(what, detail)
    }
}

/// What the alteration of `set` ([`alter_set_in_place`]) would do, or why it would be refused, as
/// lines of `EXPLAIN`. Nothing is built nor changed.
pub(super) async fn explain_set(
    handler_args: HandlerArgs,
    set: AlterationSet,
) -> Result<Vec<String>> {
    let session = handler_args.session.clone();
    let names = SetNames::new(&set);
    let refused = |reason: &str| {
        std::iter::once("COMMIT would be refused:".to_owned())
            .chain(reason.lines().map(|line| format!("  {line}")))
            .collect_vec()
    };
    if set.allow_replacement {
        match plan_set_replacement(&handler_args, &set).await? {
            None => {}
            Some(Ok(replacement)) => return Ok(replacement.explain_lines()),
            Some(Err(problems)) => return Ok(refused(&problems.join("\n"))),
        }
    }
    let planned = match plan_set(&handler_args, &set, &names).await {
        Ok(planned) => planned,
        Err(e) if e.is_serialization_failure() => return Err(e),
        Err(e) => return Ok(refused(&e.to_report_string())),
    };
    let mut lines = vec![format!("In-place alteration of {}", names.subject)];
    for dependent in &planned.dependents {
        lines.extend(explain_dependent(dependent));
    }
    let refusals = planned.refusals();
    if !refusals.is_empty() {
        lines.extend(refused(&refusals.join("\n")));
        return Ok(lines);
    }
    let shadows = match planned.shadows(&names.subject) {
        Ok(shadows) => shadows,
        Err(refusals) => {
            lines.extend(refused(&refusals.join("\n")));
            return Ok(lines);
        }
    };
    for (plan, shadow) in &shadows {
        lines.push(format!("Shadow of \"{}\":", plan.original.name));
        lines.extend(
            shadow
                .explain_lines()
                .into_iter()
                .map(|line| format!("  {line}")),
        );
    }
    let dry_run = session
        .catalog_writer_for_dry_run()
        .alter_view_in_place(planned.dry_run_request(String::new()))
        .await;
    match dry_run {
        Ok(()) => {}
        Err(e) if e.is_serialization_failure() => return Err(e),
        Err(e) => lines.extend(refused(&e.to_report_string())),
    }
    Ok(lines)
}

/// `EXPLAIN ALTER VIEW name AS query`: prints the impact plan of the alteration on every
/// materialized view and sink that reads the view.
pub async fn handle_explain_alter_view(
    handler_args: HandlerArgs,
    name: ObjectName,
    query: Box<Query>,
) -> Result<RwPgResponse> {
    let view = fetch_view_for_alter(handler_args.session.as_ref(), &name)?;
    let set = AlterationSet {
        views: vec![ViewAlteration {
            view,
            columns: vec![],
            query,
        }],
        ..Default::default()
    };
    let planned = plan_set(&handler_args, &set, &SetNames::new(&set)).await?;
    let dependents = &planned.dependents;
    let mut lines = vec![];
    if dependents.is_empty() {
        lines.push(format!(
            "No materialized view or sink reads {}: only its definition changes",
            set.describe()
        ));
    }
    for dependent in dependents {
        lines.extend(explain_dependent(dependent));
    }
    let rows = lines.into_iter().map(|l| ExplainRow { query_plan: l });
    Ok(PgResponse::builder(StatementType::EXPLAIN)
        .rows(rows)
        .into())
}

/// The impact plan of `dependent`, and what its target receives if it is a sink.
fn explain_dependent(dependent: &DependentPlan) -> Vec<String> {
    let plan = &dependent.plan;
    let mut lines = vec![format!("{}:", capitalize(&dependent.describe()))];
    lines.extend(plan.diff.explain_lines().iter().map(|l| format!("  {l}")));
    if plan.is_sink {
        lines.extend(explain_sink(plan).into_iter().map(|l| format!("  {l}")));
    }
    lines
}

/// What happens to a sink that reads the altered view directly.
fn explain_sink(plan: &AlterInPlacePlan) -> Vec<String> {
    let diff = &plan.diff;
    if diff.is_unchanged() {
        return vec!["Target of the sink: receives nothing".to_owned()];
    }
    if !diff.is_supported() {
        return vec![];
    }
    let mut lines = vec![
        "Target of the sink: receives the difference between the two definitions, once the \
         switch-over is committed"
            .to_owned(),
    ];
    for cut in diff.high_cuts() {
        if let StoredCopy::Recomputed { upstream_table_id } = cut.stored_copy {
            lines.push(format!(
                "Switch-over: scans the whole table {upstream_table_id} while the barriers of the \
                 database wait: the results of all its materialized views are frozen until the \
                 scan ends"
            ));
        }
    }
    lines
}

/// Alters every object of `set` in place, and every materialized view and sink that reads one of its
/// simple views, in one atomic switch-over. Refused as a whole, with nothing changed, when one of
/// them cannot be altered in place. The caller has checked that the current user may alter the
/// simple views of the set; the materialized views and sinks are checked here.
pub async fn alter_set_in_place(
    handler_args: HandlerArgs,
    set: AlterationSet,
    statement_type: StatementType,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let keep_shadow = session.config().alter_in_place_keep_shadow();
    let names = SetNames::new(&set);
    if set.allow_replacement
        && let Some(replacement) = plan_set_replacement(&handler_args, &set).await?
    {
        return replacement
            .map_err(|problems| names.refuse(problems.join("\n")))?
            .run(&session, &names.subject, statement_type)
            .await;
    }
    let planned = plan_set(&handler_args, &set, &names).await?;
    let refusals = planned.refusals();
    if !refusals.is_empty() {
        return Err(names.refuse(refusals.join("\n")));
    }
    let shadows = planned
        .shadows(&names.subject)
        .map_err(|refusals| names.refuse(refusals.join("\n")))?;
    let mut request = planned.dry_run_request(session.config().alter_in_place_test_failure());
    request.skip_cleanup = !session.config().alter_in_place_cleanup();
    let SetNames {
        subject,
        several,
        readers,
    } = names;

    // Refuse before building any shadow: the meta service plans the switch-over of the whole set
    // against the shadows as they would be deployed, and checks the fragments downstream.
    // Building the shadows can take hours, only to be refused at the end. The switch-over checks
    // everything again. Kept shadows are never switched to.
    let catalog_writer = session.catalog_writer()?;
    if !keep_shadow
        && !shadows.is_empty()
        && let Err(e) = catalog_writer.alter_view_in_place(request.clone()).await
    {
        return Err(refused_by_meta(
            &e,
            "switching to the new definition of the view in place",
            format!(
                "{e}\nNothing was built; {subject} and {readers} are unchanged.\n{}",
                shadows
                    .iter()
                    .map(|(plan, _)| plan_text(plan))
                    .collect::<Vec<_>>()
                    .join("\n")
            ),
        ));
    }

    // Build the shadows, one after the other. A failure drops the ones already built.
    delay_alteration_after_planning_for_test(&session).await?;
    let mut built: Vec<(Arc<TableCatalog>, Arc<TableCatalog>)> = vec![];
    for (plan, shadow) in shadows {
        let ShadowPlan {
            graph: shadow_graph,
            mut staging_table,
            ..
        } = shadow;
        if !keep_shadow {
            staging_table.create_type = PbCreateType::Foreground as i32;
        }
        let shadow_name = staging_table.name.clone();
        let mut dependencies = plan.dependencies.clone();
        // The DDL lock: the materialized view cannot be dropped while its shadow exists.
        dependencies.insert(plan.original.id.as_object_id());
        let created = {
            let _job_guard = session.env().creating_streaming_job_tracker().guard(
                CreatingStreamingJobInfo::new(
                    session.session_id(),
                    plan.original.database_id,
                    plan.original.schema_id,
                    shadow_name.clone(),
                ),
            );
            execute_with_long_running_notification(
                catalog_writer.create_materialized_view(
                    staging_table,
                    shadow_graph,
                    dependencies,
                    streaming_job_resource_type::ResourceType::Regular(true),
                    false,
                    None,
                    // The shadow is planned with the new definition of the view: refused if
                    // what it bound changed since (another view it reads, altered in place by
                    // another session). The view itself is recorded with its definition in
                    // place, which it keeps until the switch-over commits.
                    Some(plan.bound_catalog.clone()),
                    // It runs with the settings of the materialized view, whose fragments it
                    // becomes.
                    Some(plan.original.id.as_job_id()),
                ),
                &session,
                "ALTER VIEW (in place, shadow)",
                LongRunningNotificationAction::MonitorBackfillJob,
            )
            .await
        };
        let found = created.and_then(|()| {
            find_shadow(session.as_ref(), &plan.original)?.ok_or_else(|| {
                ErrorCode::InternalError(format!(
                    "shadow \"{shadow_name}\" not found after creation"
                ))
                .into()
            })
        });
        match found {
            Ok(shadow) => built.push((plan.original.clone(), shadow)),
            // A failure or a cancel (Ctrl-C cancels the creating shadow job) of this build.
            Err(e) => {
                let dropped = drop_shadows(session.as_ref(), &built).await;
                return Err(refused_by_meta(
                    &e,
                    "building the shadows of the in-place alteration of the view",
                    format!(
                        "shadow \"{shadow_name}\": {e}\n{}",
                        if dropped {
                            format!("No shadow is left; {subject} and {readers} are unchanged.")
                        } else {
                            "Some shadows already built could not be dropped: drop them with \
                             DROP MATERIALIZED VIEW."
                                .to_owned()
                        }
                    ),
                ));
            }
        }
    }

    if keep_shadow && !built.is_empty() {
        return Ok(PgResponse::builder(statement_type)
            .notice(format!(
                "the shadows {:?} of the in-place alteration of {subject} are kept \
                 (alter_in_place_keep_shadow); nothing else changed. Drop them with DROP \
                 MATERIALIZED VIEW.",
                built
                    .iter()
                    .map(|(_, s)| s.name.clone())
                    .collect::<Vec<_>>(),
            ))
            .into());
    }

    // The atomic switch-over, planned again by the meta service on its own view of the
    // fragments, which refuses it with nothing changed when it cannot be done safely.
    let shadow_of: HashMap<_, _> = built
        .iter()
        .map(|(mv, shadow)| (mv.id, shadow.id.as_job_id()))
        .collect();
    let switched_count = shadow_of.len();
    let jobs_count = request.jobs.len();
    let sinks_count = request.jobs.iter().filter(|job| job.is_sink).count();
    for (job, dependent) in request.jobs.iter_mut().zip_eq_fast(&planned.dependents) {
        job.shadow_job_id = shadow_of
            .get(&dependent.plan.original.id)
            .map(|id| id.as_raw_id());
    }
    request.dry_run = false;
    let switched = execute_with_long_running_notification(
        catalog_writer.alter_view_in_place(request),
        &session,
        "ALTER VIEW (in place, switch-over)",
        LongRunningNotificationAction::DiagnoseBarrierLatency,
    )
    .await;
    if let Err(e) = switched {
        let dropped = drop_shadows(session.as_ref(), &built).await;
        return Err(refused_by_meta(
            &e,
            "switching to the new definition of the view in place",
            format!(
                "{e}\n{}",
                if dropped {
                    format!("The shadows were dropped; {subject} and {readers} are unchanged.")
                } else {
                    format!(
                        "Some shadows could not be dropped. If they no longer exist, the \
                         switch-over was finished by a recovery: check the definition of \
                         {subject}."
                    )
                }
            ),
        ));
    }
    let response = PgResponse::builder(statement_type);
    Ok(if jobs_count == 0 {
        response.into()
    } else {
        response
            .notice(format!(
                "{} {}: {switched_count} switched to their new plan, {} with an unchanged plan",
                match (jobs_count - sinks_count, sinks_count) {
                    (mvs, 0) => format!("{mvs} materialized views"),
                    (0, sinks) => format!("{sinks} sinks"),
                    (mvs, sinks) => format!("{mvs} materialized views and {sinks} sinks"),
                },
                match set.views.as_slice() {
                    [v] if !several => format!("read \"{}\"", v.view.name),
                    _ => format!("altered with {subject}"),
                },
                jobs_count - switched_count
            ))
            .into()
    })
}

/// `text` with its first letter in upper case.
fn capitalize(text: &str) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// Whether `from` reads `to`, directly or not.
fn reads(references: &HashMap<ObjectId, HashSet<ObjectId>>, from: ObjectId, to: ObjectId) -> bool {
    let mut seen = HashSet::new();
    let mut queue = vec![from];
    while let Some(oid) = queue.pop() {
        for &referenced in references.get(&oid).into_iter().flatten() {
            if referenced == to {
                return true;
            }
            if seen.insert(referenced) {
                queue.push(referenced);
            }
        }
    }
    false
}

/// A materialized view to replan, its name qualified by its schema, and its new query if it
/// changes.
type ToReplan = (Arc<TableCatalog>, ObjectName, Option<Box<Query>>);

/// Adds to `materialized_views` and `sinks` those that read `view` and are not there yet, and to
/// `simple_views` the simple views that do. One that reads it through other simple views depends
/// on it directly: binding a view records every view it goes through.
/// The inner error is why the view cannot be altered.
fn collect_readers(
    session: &SessionImpl,
    view: &ViewCatalog,
    references: &HashMap<ObjectId, HashSet<ObjectId>>,
    materialized_views: &mut Vec<ToReplan>,
    sinks: &mut Vec<(Arc<SinkCatalog>, ObjectName)>,
    simple_views: &mut Vec<Arc<ViewCatalog>>,
) -> Result<std::result::Result<(), String>> {
    let view_oid = view.id.as_object_id();
    let mut direct: Vec<ObjectId> = references
        .iter()
        .filter(|(_, referenced)| referenced.contains(&view_oid))
        .map(|(oid, _)| *oid)
        .collect();
    direct.sort_unstable();
    let db_name = session.database();
    let reader = session.env().catalog_reader().read_guard();
    let mut others = vec![];
    for oid in &direct {
        if let Ok(table) = reader.get_any_table_by_id(TableId::from(oid.as_raw_id())) {
            if table.table_type() != TableType::MaterializedView {
                others.push(format!("{:?} \"{}\"", table.table_type(), table.name));
            } else if !materialized_views.iter().any(|(mv, ..)| mv.id == table.id) {
                let schema = reader.get_schema_by_id(table.database_id, table.schema_id)?;
                let name = ObjectName(vec![
                    Ident::from_real_value(&schema.name()),
                    Ident::from_real_value(&table.name),
                ]);
                materialized_views.push((table.clone(), name, None));
            }
        } else if let Some((sink, schema_name)) = reader
            .iter_schemas(&db_name)?
            .find_map(|s| Some((s.get_sink_by_id(oid.as_sink_id())?, s.name())))
        {
            if session
                .check_privilege_for_drop_alter(&schema_name, &**sink)
                .is_err()
            {
                return Err(ErrorCode::PermissionDenied(format!(
                    "altering \"{}\" replans the sink \"{}\" that reads it, which the user \"{}\" \
                     does not own. Only the owner of a sink, the owner of its schema or a \
                     superuser can change it.",
                    view.name,
                    sink.name,
                    session.user_name(),
                ))
                .into());
            }
            if !sinks.iter().any(|(s, _)| s.id == sink.id) {
                let name = ObjectName(vec![
                    Ident::from_real_value(&schema_name),
                    Ident::from_real_value(&sink.name),
                ]);
                sinks.push((sink.clone(), name));
            }
        } else if let Ok(reader_view) = reader.get_view_by_id(&db_name, oid.as_raw_id()) {
            if simple_views.iter().all(|v| v.id != reader_view.id) {
                simple_views.push(reader_view);
            }
        } else {
            others.push(format!("object {oid}"));
        }
    }
    Ok(if others.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "only materialized views, sinks and simple views may read the view; it is read by {}",
            others.join(", ")
        ))
    })
}

/// Drops the shadows built by an in-place `ALTER VIEW`. Returns false if one of them could not
/// be dropped.
async fn drop_shadows(
    session: &SessionImpl,
    built: &[(Arc<TableCatalog>, Arc<TableCatalog>)],
) -> bool {
    let Ok(catalog_writer) = session.catalog_writer() else {
        return false;
    };
    let mut all = true;
    for (_, shadow) in built {
        if let Err(e) = catalog_writer
            .drop_materialized_view(shadow.id, false)
            .await
        {
            tracing::warn!(
                error = %e,
                shadow = %shadow.name,
                "failed to drop the shadow of a refused in-place alteration of a view"
            );
            all = false;
        }
    }
    all
}

#[cfg(test)]
mod tests {
    use risingwave_sqlparser::parser::Parser;

    use super::*;
    use crate::test_utils::LocalFrontend;

    /// Two views altered so that they read each other are refused, instead of being bound
    /// forever.
    #[tokio::test]
    async fn test_refuse_cycle_between_altered_views() {
        let frontend = LocalFrontend::new(Default::default()).await;
        for sql in [
            "CREATE TABLE t (k INT, a INT)",
            "CREATE VIEW v AS SELECT k, a FROM t",
            "CREATE VIEW w AS SELECT k, a FROM v",
        ] {
            frontend.run_sql(sql).await.unwrap();
        }
        let session = frontend.session_ref();
        let sql = "ALTER VIEW v AS SELECT k, a FROM w";
        let statement = Parser::parse_exactly_one(sql).unwrap();
        let handler_args = HandlerArgs::new(session.clone(), &statement, Arc::from(sql)).unwrap();
        let alteration = |name: &str, sql: &str| {
            let Statement::Query(query) = Parser::parse_exactly_one(sql).unwrap() else {
                unreachable!()
            };
            ViewAlteration {
                view: fetch_view_for_alter(
                    &session,
                    &ObjectName(vec![Ident::from_real_value(name)]),
                )
                .unwrap(),
                columns: vec![],
                query,
            }
        };
        let set = AlterationSet {
            views: vec![
                alteration("v", "SELECT k, a FROM w"),
                alteration("w", "SELECT k, a + 1 AS a FROM v"),
            ],
            ..Default::default()
        };
        let error = Box::pin(alter_set_in_place(
            handler_args,
            set,
            StatementType::ALTER_VIEW,
        ))
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains("altering these views in place"), "{error}");
    }
}
