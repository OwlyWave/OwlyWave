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
//! and alters each of them in place:
//!
//! The columns of the view may change: the simple views that read it with a `SELECT *` get their
//! new columns in the same commit ([`super::alter_view_columns`]); a materialized view whose own
//! columns would change makes the statement refused.
//!
//! 1. every materialized view is planned and its impact plan computed first: if any of them
//!    would be refused, the whole statement is refused before anything is built;
//! 2. one shadow is built per materialized view whose plan changes, one after the other;
//! 3. the meta service switches all of them in one atomic switch-over and commits the new
//!    definition of the view with them. A refusal there drops every shadow and leaves
//!    everything unchanged.
//!
//! Without the variable, `ALTER VIEW ... AS` and `CREATE OR REPLACE VIEW` keep the upstream
//! behavior (not implemented).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::catalog::TableId;
use risingwave_common::id::ObjectId;
use risingwave_common::util::alter_plan_diff::{ShadowOptions, ShadowPlan};
use risingwave_pb::catalog::{PbCreateType, PbView};
use risingwave_pb::ddl_service::{PbAlterInPlaceJob, streaming_job_resource_type};
use risingwave_sqlparser::ast::{Ident, ObjectName, Query, Statement};

use super::alter_mv_in_place::{
    AlterInPlacePlan, SHADOW_NAME_SUFFIX, check_no_alter_in_place_in_progress, find_shadow,
    gen_alter_in_place_plan, not_supported, shadow_name,
};
use super::alter_mv_output_signature::check_ownership_of_changed;
use super::alter_view_columns::{
    CatalogOverrideGuard, CatalogOverrides, ReboundView, check_same_relations, describe_columns,
    rebound_reader_of_view, same_columns, sort_views_by_reads, view_columns_change,
};
use super::create_view::plan_view_query;
use super::util::{
    LongRunningNotificationAction, delay_alteration_after_planning_for_test,
    execute_with_long_running_notification,
};
use super::{HandlerArgs, RwPgResponse};
use crate::TableCatalog;
use crate::binder::Binder;
use crate::catalog::catalog_service::AlterInPlaceStep;
use crate::catalog::root_catalog::SchemaPath;
use crate::catalog::table_catalog::TableType;
use crate::catalog::view_catalog::ViewCatalog;
use crate::error::{ErrorCode, Result};
use crate::scheduler::streaming_manager::CreatingStreamingJobInfo;
use crate::session::SessionImpl;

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

/// A materialized view that reads the altered view, replanned with its new definition.
struct DependentPlan {
    plan: AlterInPlacePlan,
    /// The query of the materialized view, as in its definition.
    query: Box<Query>,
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
    let session = handler_args.session.clone();
    let keep_shadow = session.config().alter_in_place_keep_shadow();
    let view = fetch_view_for_alter(session.as_ref(), &name)?;
    let (view_dependencies, fields, view_bound_catalog) =
        plan_view_query(handler_args.clone(), columns, &query)?;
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

    // The objects that read the view. A materialized view that reads it through other simple
    // views depends on it directly: binding a view records every view it goes through.
    let view_oid = view.id.as_object_id();
    let mut materialized_views: Vec<(Arc<TableCatalog>, String)> = vec![];
    let mut dependent_views: Vec<Arc<ViewCatalog>> = vec![];
    let mut others = vec![];
    let (readers_of_view, references) = {
        let reader = session.env().catalog_reader().read_guard();
        let db_name = session.database();
        let mut references: HashMap<ObjectId, Vec<ObjectId>> = HashMap::new();
        for dependency in reader.iter_object_dependencies() {
            references
                .entry(dependency.object_id)
                .or_default()
                .push(dependency.referenced_object_id);
        }
        let mut direct: Vec<ObjectId> = references
            .iter()
            .filter(|(_, referenced)| referenced.contains(&view_oid))
            .map(|(oid, _)| *oid)
            .collect();
        direct.sort_unstable();
        for oid in &direct {
            if let Ok(table) = reader.get_any_table_by_id(TableId::from(oid.as_raw_id())) {
                if table.table_type() == TableType::MaterializedView {
                    let schema = reader.get_schema_by_id(table.database_id, table.schema_id)?;
                    materialized_views.push((table.clone(), schema.name()));
                } else {
                    others.push(format!("{:?} \"{}\"", table.table_type(), table.name));
                }
            } else if let Ok(dependent) = reader.get_view_by_id(&db_name, oid.as_raw_id()) {
                dependent_views.push(dependent.clone());
            } else {
                others.push(format!("object {oid}"));
            }
        }
        // Every object that reads the view, directly or not.
        let mut readers: HashSet<ObjectId> = HashSet::new();
        let mut queue = vec![view_oid];
        while let Some(oid) = queue.pop() {
            for (reader_oid, referenced) in &references {
                if referenced.contains(&oid) && readers.insert(*reader_oid) {
                    queue.push(*reader_oid);
                }
            }
        }
        (readers, references)
    };

    let refuse = |detail: String| -> crate::error::RwError {
        not_supported(
            "altering this view in place",
            format!("{detail}\nThe view \"{}\" is unchanged.", view.name),
        )
    };
    if !others.is_empty() {
        return Err(refuse(format!(
            "only materialized views and simple views may read the view; it is read by {}",
            others.join(", ")
        )));
    }
    if view_dependencies.contains(&view_oid)
        || view_dependencies
            .iter()
            .any(|oid| readers_of_view.contains(oid))
    {
        return Err(refuse(
            "the new query reads the view, or an object that reads the view".to_owned(),
        ));
    }
    // The simple views that read the view are bound again: when its columns change, those with a
    // `SELECT *` over it get new columns, the others must keep theirs; and they depend on what
    // its new query reads. Every reader of the view depends on it directly.
    let mut overrides = CatalogOverrides {
        views: HashMap::from([(view.id, ViewCatalog::from(&new_view))]),
        ..Default::default()
    };
    let columns_change = !same_columns(&view.columns, &fields);
    let mut dependent_changes = vec![];
    let reads: HashMap<ObjectId, HashSet<ObjectId>> = references
        .iter()
        .map(|(oid, referenced)| (*oid, referenced.iter().copied().collect()))
        .collect();
    let dependent_views = sort_views_by_reads(dependent_views, &reads)
        .ok_or_else(|| refuse("the views that read it read each other".to_owned()))?;
    for dependent in dependent_views {
        let rebound = match rebound_reader_of_view(&session, &dependent, &reads, &overrides, &view)
        {
            Ok(rebound) => rebound,
            Err(e) if columns_change => {
                return Err(refuse(format!(
                    "the new query changes the columns of the view, from ({}) to ({}), and the \
                     view \"{}\" that reads it cannot follow: {e}",
                    describe_columns(&view.columns),
                    describe_columns(&fields),
                    dependent.name
                )));
            }
            // Its columns do not depend on this alteration. It keeps what it depends on, with
            // what the new query reads: nothing that it reads is missing.
            Err(e) => {
                tracing::warn!(view = %dependent.name, error = %e, "cannot bind a reader of a view");
                let mut dependencies = view_dependencies.clone();
                dependencies.extend(
                    reads
                        .get(&dependent.id.as_object_id())
                        .into_iter()
                        .flatten(),
                );
                ReboundView {
                    refreshed: None,
                    dependencies,
                }
            }
        };
        // Sent even if its columns do not change: the meta service checks that no view that
        // reads the altered view is missing.
        dependent_changes.push(view_columns_change(
            &dependent,
            rebound.refreshed.as_ref().unwrap_or(&dependent),
            &reads,
            &rebound.dependencies,
        ));
        if let Some(new) = rebound.refreshed {
            overrides.views.insert(dependent.id, new);
        }
    }

    check_ownership_of_changed(
        session.as_ref(),
        &view.name,
        materialized_views
            .iter()
            .map(|(mv, schema)| (&**mv, schema.as_str())),
    )?;

    // The definitions of the materialized views do not change, and are planned in this session:
    // they must read the same relations as when they were created.
    for (mv, _) in &materialized_views {
        if let Statement::CreateView { query, .. } = mv.create_sql_ast()? {
            check_same_relations(&session, mv, &query, &view, &reads).map_err(&refuse)?;
        }
    }

    // Replan every materialized view with the new definition of the view, against its
    // fragments in place. Nothing is built before all of them are accepted.
    let mut dependents: Vec<DependentPlan> = vec![];
    {
        let _overrides = CatalogOverrideGuard::new(session.as_ref(), &overrides);
        for (mv, schema_name) in &materialized_views {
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
            check_no_alter_in_place_in_progress(session.as_ref(), mv)?;
            let Statement::CreateView { query, .. } = mv.create_sql_ast()? else {
                return Err(ErrorCode::InternalError(format!(
                    "unexpected definition of the materialized view \"{}\"",
                    mv.name
                ))
                .into());
            };
            let mv_name = ObjectName(vec![
                Ident::from_real_value(schema_name),
                Ident::from_real_value(&mv.name),
            ]);
            let plan = gen_alter_in_place_plan(handler_args.clone(), mv_name, query.clone())
                .await
                .map_err(|e| {
                    if columns_change {
                        refuse(format!(
                            "the new query changes the columns of the view, and the materialized \
                             view \"{}\" that reads it cannot be planned again: {e}",
                            mv.name
                        ))
                    } else {
                        e
                    }
                })?;
            dependents.push(DependentPlan { plan, query });
        }
    }
    let plan_text = |p: &AlterInPlacePlan| p.diff.explain_lines().join("\n");
    let refusals: Vec<String> = dependents
        .iter()
        .filter(|d| !d.plan.diff.is_supported())
        .map(|d| {
            format!(
                "materialized view \"{}\" cannot be altered in place:\n{}",
                d.plan.original.name,
                plan_text(&d.plan)
            )
        })
        .collect();
    if !refusals.is_empty() {
        return Err(refuse(refusals.join("\n")));
    }

    // A chain cannot be switched at once: the shadow of the downstream materialized view would
    // read the old version of the upstream one.
    let changed: Vec<&DependentPlan> = dependents
        .iter()
        .filter(|d| !d.plan.diff.is_unchanged())
        .collect();
    let reaches = |from: ObjectId, to: ObjectId| {
        let mut seen = HashSet::from([from]);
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
    };
    for upstream in &changed {
        for downstream in &changed {
            let (up, down) = (&upstream.plan.original, &downstream.plan.original);
            if up.id != down.id && reaches(down.id.as_object_id(), up.id.as_object_id()) {
                return Err(refuse(format!(
                    "the materialized view \"{}\" reads the materialized view \"{}\" and both \
                     change: a chain of materialized views to switch is not supported yet",
                    down.name, up.name
                )));
            }
        }
    }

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
                    view = %view.name,
                    mv = %plan.original.name,
                    "building the shadow of an in-place alteration of a view:\n{}\n{}",
                    plan_text(plan),
                    shadow.explain_lines().join("\n")
                );
                shadows.push((plan, shadow));
            }
            Err(e) => refusals.push(format!(
                "materialized view \"{}\": {e}\n{}",
                plan.original.name,
                plan_text(plan)
            )),
        }
    }
    if !refusals.is_empty() {
        return Err(refuse(refusals.join("\n")));
    }

    // Refuse before building any shadow: for each materialized view that switches, the meta
    // service plans its switch-over against its shadow as it would be deployed, and checks the
    // fragments downstream (the dry run of `ALTER MATERIALIZED VIEW`). Building the shadows can
    // take hours, only to be refused at the end. The switch-over checks everything again, with
    // what concerns several materialized views at once. Kept shadows are never switched to.
    if !keep_shadow {
        let catalog_writer = session.catalog_writer()?;
        for (plan, _) in &shadows {
            if let Err(e) = catalog_writer
                .alter_materialized_view_in_place(
                    plan.table.clone(),
                    plan.graph.clone(),
                    plan.dependencies.clone(),
                    AlterInPlaceStep::DryRun,
                    None,
                )
                .await
            {
                return Err(not_supported(
                    "switching to the new definition of the view in place",
                    format!(
                        "materialized view \"{}\": {e}\nNothing was built; the view \"{}\" and \
                         the materialized views that read it are unchanged.\n{}",
                        plan.original.name,
                        view.name,
                        plan_text(plan)
                    ),
                ));
            }
        }
    }

    // Build the shadows, one after the other. A failure drops the ones already built.
    delay_alteration_after_planning_for_test(&session).await?;
    let catalog_writer = session.catalog_writer()?;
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
                            format!(
                                "No shadow is left; the view \"{}\" and the materialized views \
                                 that read it are unchanged.",
                                view.name
                            )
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
                "the shadows {:?} of the in-place alteration of \"{}\" are kept \
                 (alter_in_place_keep_shadow); nothing else changed. Drop them with DROP \
                 MATERIALIZED VIEW.",
                built
                    .iter()
                    .map(|(_, s)| s.name.clone())
                    .collect::<Vec<_>>(),
                view.name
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
    let jobs: Vec<PbAlterInPlaceJob> = dependents
        .into_iter()
        .map(|DependentPlan { plan, .. }| {
            let mut table = plan.table;
            // The definition of the materialized view does not change: it names the view.
            table.definition = plan.original.definition.clone();
            PbAlterInPlaceJob {
                table: Some(table),
                fragment_graph: Some(plan.graph),
                shadow_job_id: shadow_of.get(&plan.original.id).map(|id| id.as_raw_id()),
                dependencies: plan.dependencies.iter().map(|id| id.as_raw_id()).collect(),
                bound_catalog: Some(plan.bound_catalog),
            }
        })
        .collect();
    let jobs_count = jobs.len();
    let test_failure = session.config().alter_in_place_test_failure();
    let switched = execute_with_long_running_notification(
        catalog_writer.alter_view_in_place(
            new_view,
            view_dependencies,
            jobs,
            test_failure,
            Some(view_bound_catalog),
            dependent_changes,
        ),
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
                    format!(
                        "The shadows were dropped; the view \"{}\" and the materialized views \
                         that read it are unchanged.",
                        view.name
                    )
                } else {
                    format!(
                        "Some shadows could not be dropped. If they no longer exist, the \
                         switch-over was finished by a recovery: check the definition of \"{}\".",
                        view.name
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
                "{jobs_count} materialized views read \"{}\": {switched_count} switched to their \
                 new plan, {} with an unchanged plan",
                view.name,
                jobs_count - switched_count
            ))
            .into()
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
