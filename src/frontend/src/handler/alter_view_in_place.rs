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
//! the new definition instead of the catalog, [`SessionImpl::set_view_definition_overrides`]),
//! and alters each of them in place. The materialized views may read each other. The same goes
//! for a set of simple views and materialized views altered at once ([`AlterationSet`]):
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

use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::catalog::TableId;
use risingwave_common::id::ObjectId;
use risingwave_common::util::alter_plan_diff::{ShadowOptions, ShadowPlan, StoredCopy};
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_connector::sink::catalog::SinkCatalog;
use risingwave_pb::catalog::{PbCreateType, PbView};
use risingwave_pb::ddl_service::{
    AlterViewInPlaceRequest, PbAlterInPlaceJob, PbAlterInPlaceView, PbBoundCatalogSnapshot,
    streaming_job_resource_type,
};
use risingwave_sqlparser::ast::{Ident, ObjectName, Query, Statement};

use super::alter_mv_in_place::{
    AlterInPlacePlan, SHADOW_NAME_SUFFIX, check_no_alter_in_place_in_progress, find_shadow,
    gen_alter_in_place_plan, not_supported, shadow_name,
};
use super::alter_view_in_place_sink::gen_alter_in_place_sink_plan;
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
use crate::catalog::view_catalog::ViewCatalog;
use crate::error::{ErrorCode, Result};
use crate::scheduler::streaming_manager::CreatingStreamingJobInfo;
use crate::session::SessionImpl;

/// Removes the view definition overrides of the session when dropped.
struct ViewOverrideGuard<'a>(&'a SessionImpl);

impl<'a> ViewOverrideGuard<'a> {
    fn new(
        session: &'a SessionImpl,
        overrides: HashMap<crate::catalog::ViewId, ViewCatalog>,
    ) -> Self {
        session.set_view_definition_overrides(overrides);
        Self(session)
    }
}

impl Drop for ViewOverrideGuard<'_> {
    fn drop(&mut self) {
        self.0.set_view_definition_overrides(HashMap::new());
    }
}

/// The simple view `name`, checked for alteration by the current user.
fn fetch_view_for_alter(session: &SessionImpl, name: &ObjectName) -> Result<Arc<ViewCatalog>> {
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
}

impl AlterationSet {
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
        materialized_views: vec![],
    };
    alter_set_in_place(handler_args, set, statement_type).await
}

/// The refusal of the alteration of `set`, with nothing changed.
fn refuse_set(set: &AlterationSet, detail: String) -> crate::error::RwError {
    let (what, are) = if set.views.len() + set.materialized_views.len() > 1 {
        ("altering these views in place", "are")
    } else {
        ("altering this view in place", "is")
    };
    not_supported(
        what,
        format!("{detail}\n{} {are} unchanged.", capitalize(&set.describe())),
    )
}

/// Plans every object of `set` with its new definition, and every materialized view and sink that
/// reads one of its simple views, against their fragments in place. The impact plans may be
/// refusals.
async fn plan_set(
    handler_args: HandlerArgs,
    set: &AlterationSet,
) -> Result<(Vec<PlannedView>, Vec<DependentPlan>)> {
    let session = handler_args.session.clone();
    let several = set.views.len() + set.materialized_views.len() > 1;
    let refuse = |detail: String| refuse_set(set, detail);

    // What each object reads, by its definition in place and, for the views planned so far, by its
    // new definition.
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

    // The simple views, each one planned with the new definitions of the previous ones.
    let mut planned_views: Vec<PlannedView> = vec![];
    let mut overrides = HashMap::new();
    for ViewAlteration {
        view,
        columns,
        query,
    } in &set.views
    {
        let _overrides = ViewOverrideGuard::new(session.as_ref(), overrides.clone());
        let (dependencies, fields, bound_catalog) =
            plan_view_query(handler_args.clone(), columns.clone(), query)?;
        let new_view = PbView {
            id: view.id,
            schema_id: view.schema_id,
            database_id: view.database_id,
            name: view.name.clone(),
            properties: Default::default(),
            owner: view.owner,
            sql: query.to_string(),
            columns: fields.iter().map(|f| f.to_prost()).collect(),
            created_at_epoch: None,
            created_at_cluster_version: None,
        };
        // A cycle, through the definitions in place or the new ones: a new definition may not read
        // an object that reads it in place either, even if this one no longer does in the end.
        // Checked before the next view is planned: binding a cycle would never end.
        let oid = view.id.as_object_id();
        references.entry(oid).or_default().extend(&dependencies);
        if reads(&references, oid, oid) {
            return Err(refuse(if several {
                format!(
                    "the new query of the view \"{}\" reads the view, or an object that reads \
                     the view",
                    view.name
                )
            } else {
                "the new query reads the view, or an object that reads the view".to_owned()
            }));
        }
        overrides.insert(view.id, ViewCatalog::from(&new_view));
        planned_views.push(PlannedView {
            view: new_view,
            dependencies,
            bound_catalog,
        });
    }

    // The materialized views to replan.
    let mut materialized_views: Vec<ToReplan> = set
        .materialized_views
        .iter()
        .map(|m| (m.mv.clone(), m.name.clone(), Some(m.query.clone())))
        .collect();
    let mut sinks: Vec<(Arc<SinkCatalog>, ObjectName)> = vec![];
    for (alteration, planned) in set.views.iter().zip_eq_fast(&planned_views) {
        let view = &alteration.view;
        let has_readers = collect_readers(
            session.as_ref(),
            view,
            &references,
            &mut materialized_views,
            &mut sinks,
        )?
        .map_err(&refuse)?;
        if has_readers {
            check_same_columns(view, &planned.view).map_err(&refuse)?;
        }
    }

    // Replan every materialized view with the new definitions of the views, against its
    // fragments in place. Nothing is built before all of them are accepted.
    let mut dependents: Vec<DependentPlan> = vec![];
    {
        let _overrides = ViewOverrideGuard::new(session.as_ref(), overrides);
        for (mv, mv_name, new_query) in materialized_views {
            if mv.name.ends_with(SHADOW_NAME_SUFFIX) {
                return Err(refuse(format!(
                    "an in-place alteration of a materialized view that reads the view is in \
                     progress: its shadow \"{}\" exists",
                    mv.name
                )));
            }
            if !mv.is_created() {
                return Err(refuse(format!(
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
            let mut plan =
                gen_alter_in_place_plan(handler_args.clone(), mv_name, query.clone()).await?;
            if !new_definition {
                // The definition of the materialized view does not change: it names the view.
                plan.table.definition = plan.original.definition.clone();
            }
            dependents.push(DependentPlan { plan, query });
        }
        for (sink, sink_name) in sinks {
            if !sink.is_created() {
                return Err(refuse(format!(
                    "the sink \"{}\" that reads the view is being created",
                    sink.name
                )));
            }
            let (plan, query) =
                gen_alter_in_place_sink_plan(handler_args.clone(), &sink, sink_name).await?;
            check_no_alter_in_place_in_progress(session.as_ref(), &plan.original)?;
            dependents.push(DependentPlan { plan, query });
        }
    }
    Ok((planned_views, dependents))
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
        materialized_views: vec![],
    };
    let (_, dependents) = plan_set(handler_args, &set).await?;
    let mut lines = vec![];
    if dependents.is_empty() {
        lines.push(format!(
            "No materialized view or sink reads {}: only its definition changes",
            set.describe()
        ));
    }
    for dependent in &dependents {
        let plan = &dependent.plan;
        lines.push(format!("{}:", capitalize(&dependent.describe())));
        lines.extend(plan.diff.explain_lines().iter().map(|l| format!("  {l}")));
        if plan.is_sink {
            lines.extend(explain_sink(plan).into_iter().map(|l| format!("  {l}")));
        }
    }
    let rows = lines.into_iter().map(|l| ExplainRow { query_plan: l });
    Ok(PgResponse::builder(StatementType::EXPLAIN)
        .rows(rows)
        .into())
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

/// Alters every object of `set` in place, and every materialized view and sink that reads one of
/// its simple views, in one atomic switch-over. Refused as a whole, with nothing changed, when one
/// of them cannot be altered in place. The caller has checked that the current user may alter the
/// simple views of the set; the materialized views and sinks are checked here.
pub async fn alter_set_in_place(
    handler_args: HandlerArgs,
    set: AlterationSet,
    statement_type: StatementType,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let keep_shadow = session.config().alter_in_place_keep_shadow();
    let subject = set.describe();
    let several = set.views.len() + set.materialized_views.len() > 1;
    let refuse = |detail: String| refuse_set(&set, detail);
    let (planned_views, dependents) = plan_set(handler_args, &set).await?;
    let readers = match (dependents.iter().any(|d| d.plan.is_sink), several) {
        (false, false) => "the materialized views that read it",
        (false, true) => "the materialized views that read them",
        (true, false) => "the materialized views and sinks that read it",
        (true, true) => "the materialized views and sinks that read them",
    };
    let plan_text = |p: &AlterInPlacePlan| p.diff.explain_lines().join("\n");
    let refusals: Vec<String> = dependents
        .iter()
        .filter(|d| !d.plan.diff.is_supported())
        .map(|d| {
            format!(
                "{} cannot be altered in place:\n{}",
                d.describe(),
                plan_text(&d.plan)
            )
        })
        .collect();
    if !refusals.is_empty() {
        return Err(refuse(refusals.join("\n")));
    }

    // They may read each other: the shadow of the downstream one is built on what the upstream one
    // contains now, and the change of the upstream one reaches it during the switch-over.
    let changed: Vec<&DependentPlan> = dependents
        .iter()
        .filter(|d| !d.plan.diff.is_unchanged())
        .collect();

    // The shadows, planned before any is built.
    let mut shadows = vec![];
    let mut refusals = vec![];
    for dependent in &changed {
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
                    "building the shadow of an in-place alteration:\n{}\n{}",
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
    if !refusals.is_empty() {
        return Err(refuse(refusals.join("\n")));
    }

    // The request of the switch-over, without the shadows, which do not exist yet.
    let mut views = planned_views.into_iter().map(|v| PbAlterInPlaceView {
        view: Some(v.view),
        dependencies: v.dependencies.iter().map(|id| id.as_raw_id()).collect(),
        bound_catalog: Some(v.bound_catalog),
    });
    let first_view = views.next().unwrap_or_default();
    let mut request = AlterViewInPlaceRequest {
        view: first_view.view,
        view_dependencies: first_view.dependencies,
        bound_catalog: first_view.bound_catalog,
        more_views: views.collect(),
        jobs: dependents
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
        test_failure: session.config().alter_in_place_test_failure(),
        dry_run: true,
    };

    // Refuse before building any shadow: the meta service plans the switch-over of the whole set
    // against the shadows as they would be deployed, and checks the fragments downstream.
    // Building the shadows can take hours, only to be refused at the end. The switch-over checks
    // everything again. Kept shadows are never switched to.
    let catalog_writer = session.catalog_writer()?;
    if !keep_shadow
        && !shadows.is_empty()
        && let Err(e) = catalog_writer.alter_view_in_place(request.clone()).await
    {
        return Err(not_supported(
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
                return Err(not_supported(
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
    for (job, dependent) in request.jobs.iter_mut().zip_eq_fast(&dependents) {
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
        return Err(not_supported(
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

/// Adds to `materialized_views` and `sinks` those that read `view` and are not there yet. One
/// that reads it through other simple views depends on it directly: binding a view records every
/// view it goes through. Returns whether something reads the view, or why it cannot be altered
/// (inner error).
fn collect_readers(
    session: &SessionImpl,
    view: &ViewCatalog,
    references: &HashMap<ObjectId, HashSet<ObjectId>>,
    materialized_views: &mut Vec<ToReplan>,
    sinks: &mut Vec<(Arc<SinkCatalog>, ObjectName)>,
) -> Result<std::result::Result<bool, String>> {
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
            session.check_privilege_for_drop_alter(&schema_name, &**sink)?;
            if !sinks.iter().any(|(s, _)| s.id == sink.id) {
                let name = ObjectName(vec![
                    Ident::from_real_value(&schema_name),
                    Ident::from_real_value(&sink.name),
                ]);
                sinks.push((sink.clone(), name));
            }
        } else if reader.get_view_by_id(&db_name, oid.as_raw_id()).is_err() {
            others.push(format!("object {oid}"));
        }
    }
    Ok(if others.is_empty() {
        Ok(!direct.is_empty())
    } else {
        Err(format!(
            "only materialized views, sinks and simple views may read the view; it is read by {}",
            others.join(", ")
        ))
    })
}

/// Names and types of the columns of a view that other objects read must stay the same.
fn check_same_columns(view: &ViewCatalog, new: &PbView) -> std::result::Result<(), String> {
    let new = ViewCatalog::from(new);
    let columns = |view: &ViewCatalog| {
        view.columns
            .iter()
            .map(|f| format!("{} {}", f.name, f.data_type))
            .collect::<Vec<_>>()
    };
    let same = view.columns.len() == new.columns.len()
        && view
            .columns
            .iter()
            .zip_eq_fast(&new.columns)
            .all(|(old, new)| old.name == new.name && old.data_type == new.data_type);
    if same {
        return Ok(());
    }
    Err(format!(
        "the new query changes the columns of the view (names and types must stay the same while \
         other objects read it): {:?} instead of {:?}",
        columns(&new),
        columns(view),
    ))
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
            materialized_views: vec![],
        };
        let error = alter_set_in_place(handler_args, set, StatementType::ALTER_VIEW)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("altering these views in place"), "{error}");
    }
}
