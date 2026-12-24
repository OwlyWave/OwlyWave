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

//! Altering a materialized view in place, recomputing only the fragments that the new
//! definition modifies (`docs/fork/alter-view-in-place.md`).
//!
//! The impact plan ([`AlterPlanDiff`]) gives the matched and kept fragments, the recomputed
//! zone, the cuts and the reused state tables. `EXPLAIN ALTER MATERIALIZED VIEW ... AS` prints
//! it. With the session variable `alter_in_place`, `ALTER MATERIALIZED VIEW ... AS` builds the
//! shadow of the alteration ([`ShadowPlan`]): the recomputed fragments, created next to the
//! fragments in place as a separate streaming job whose table is the staging table of the high
//! cut. Once the shadow has caught up, the meta service switches the view to it in two
//! consecutive barriers: the replaced fragments stop, the view adopts the recomputed fragments,
//! and a reconcile of the stored copy with the staging table sends the diff to the kept
//! fragments, which never restart. Before building the shadow, the meta service plans the
//! switch-over against the shadow as it would be deployed (a dry run): a refused alteration
//! fails at once, with nothing built. When the meta service refuses the switch-over itself, or
//! rolls it back, it drops the shadow and the statement fails with the reason, leaving the view
//! unchanged. With `alter_in_place_keep_shadow`, the shadow is kept for inspection and no
//! switch-over happens.
//!
//! The matching runs in the frontend, against the fragments in place returned by the meta
//! service (`ListTableFragments`). The algorithm itself lives in
//! [`risingwave_common::util::alter_plan_diff`] and works on protobuf types only, so that the
//! meta service can run it again on its own view of the fragments when it executes the
//! switch-over.
//!
//! Concurrent DDL: the shadow depends on the view, so the view cannot be dropped without
//! `CASCADE` (which drops the shadow too) while the shadow exists; a second alteration of the
//! view, in place or not, is refused while its shadow exists. Cancelling the alteration
//! (`Ctrl-C`, or `DROP MATERIALIZED VIEW` / `CANCEL JOBS` on a shadow created in the
//! background) drops the shadow like any streaming job being created.

use std::collections::HashSet;
use std::sync::Arc;

use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::catalog::ObjectId;
use risingwave_common::util::alter_plan_diff::{
    AlterPlanDiff, PlanGraph, ShadowOptions, ShadowPlan, job_vnode_count,
};
use risingwave_pb::catalog::{PbCreateType, PbTable};
use risingwave_pb::ddl_service::{PbBoundCatalogSnapshot, streaming_job_resource_type};
use risingwave_pb::stream_plan::PbStreamFragmentGraph;
use risingwave_sqlparser::ast::{ExplainOptions, Ident, ObjectName, Query};

use super::alter_mv::{fetch_mv_catalog_for_alter, gen_alter_mv_plan};
use super::alter_view_in_place::refused_by_meta;
use super::explain::ExplainRow;
use super::util::{
    LongRunningNotificationAction, delay_alteration_after_planning_for_test,
    execute_with_long_running_notification,
};
use super::{HandlerArgs, RwPgResponse, RwPgResponseBuilderExt};
use crate::TableCatalog;
use crate::catalog::catalog_service::AlterInPlaceStep;
use crate::error::{ErrorCode, Result};
use crate::scheduler::streaming_manager::CreatingStreamingJobInfo;
use crate::session::SessionImpl;
use crate::utils::explain_stream_graph;

/// Suffix of the name of the shadow of an in-place alteration.
pub const SHADOW_NAME_SUFFIX: &str = "__alter_in_place_shadow";

/// Name of the shadow of an in-place alteration of the view `mv_name`.
pub fn shadow_name(mv_name: &str) -> String {
    format!("{mv_name}{SHADOW_NAME_SUFFIX}")
}

/// The shadow of an in-place alteration of `mv`, if one exists (being created or kept).
pub(super) fn find_shadow(
    session: &SessionImpl,
    mv: &TableCatalog,
) -> Result<Option<Arc<TableCatalog>>> {
    let reader = session.env().catalog_reader().read_guard();
    let schema = reader.get_schema_by_id(mv.database_id, mv.schema_id)?;
    Ok(schema
        .get_any_table_by_name(&shadow_name(&mv.name))
        .cloned())
}

/// DDL lock of an in-place alteration: refuses to alter the view `mv` while the shadow of an
/// in-place alteration of it exists. Never fires when `alter_in_place` has not been used.
pub fn check_no_alter_in_place_in_progress(session: &SessionImpl, mv: &TableCatalog) -> Result<()> {
    if let Some(shadow) = find_shadow(session, mv)? {
        return Err(ErrorCode::PermissionDenied(format!(
            "an in-place alteration of \"{}\" is in progress: its shadow \"{}\" exists. \
             Wait for it, or drop the shadow to cancel it.",
            mv.name, shadow.name
        ))
        .into());
    }
    Ok(())
}

/// The new plan of an in-place alteration and its impact plan.
pub(super) struct AlterInPlacePlan {
    pub diff: AlterPlanDiff,
    pub original: Arc<TableCatalog>,
    pub table: PbTable,
    pub graph: PbStreamFragmentGraph,
    pub dependencies: HashSet<ObjectId>,
    /// What the planning of the new definition bound, sent with the shadow and the switch-over
    /// for the meta service to refuse them if it changed since (see `PbBoundCatalogSnapshot`).
    pub bound_catalog: PbBoundCatalogSnapshot,
    /// Why the switch-over could not apply this plan to the fragments in place, although the plan
    /// is supported (see `AlterPlanDiff::check_switch`). The meta service checks it again, with
    /// what is downstream, before anything is built.
    pub switch_refusal: Option<String>,
    /// Vnode count of the hash fragments of the view in place, for its shadow (`job_vnode_count`):
    /// not that of its table, which has one vnode when the view is a singleton.
    pub vnode_count: u32,
    /// The job is a sink that reads an altered simple view directly. `original` and `table` then
    /// only carry what is common to every job.
    pub is_sink: bool,
}

/// Plans the new definition of the materialized view `name` and computes its impact plan
/// against the fragments in place.
pub(super) async fn gen_alter_in_place_plan(
    handler_args: HandlerArgs,
    name: ObjectName,
    new_query: Box<Query>,
) -> Result<AlterInPlacePlan> {
    let session = handler_args.session.clone();
    let original = fetch_mv_catalog_for_alter(session.as_ref(), &name)?;
    let (table, graph, dependencies, bound_catalog) =
        gen_alter_mv_plan(handler_args, name, new_query, &original)?;
    let table = table.to_prost();

    let job_id = original.id.as_job_id();
    let mut in_place = session
        .env()
        .meta_client()
        .list_table_fragments(&[job_id])
        .await?;
    let refused = |reason: String| AlterInPlacePlan {
        diff: AlterPlanDiff::refused(reason),
        original: original.clone(),
        table: table.clone(),
        graph: graph.clone(),
        dependencies: dependencies.clone(),
        bound_catalog: bound_catalog.clone(),
        switch_refusal: None,
        vnode_count: original.vnode_count() as u32,
        is_sink: false,
    };
    let Some(in_place) = in_place.remove(&job_id) else {
        return Ok(refused(
            "the fragments in place are not available".to_owned(),
        ));
    };
    let old = match PlanGraph::from_table_fragment_info(&in_place) {
        Ok(old) => old,
        Err(e) => return Ok(refused(format!("fragments in place: {}", e.0))),
    };
    let new = match PlanGraph::from_fragment_graph(&graph, Some(&table)) {
        Ok(new) => new,
        Err(e) => return Ok(refused(format!("new plan: {}", e.0))),
    };
    let diff = AlterPlanDiff::compute(&old, &new);
    let vnode_count = job_vnode_count(&in_place, graph.max_parallelism);
    let switch_refusal = if diff.is_supported() && !diff.is_unchanged() {
        let options = ShadowOptions {
            job_table: &table,
            name: shadow_name(&original.name),
            definition: String::new(),
            vnode_count,
        };
        AlterPlanDiff::check_switch(&in_place, graph.clone(), &options)
            .err()
            .map(|e| e.to_string())
    } else {
        None
    };
    Ok(AlterInPlacePlan {
        diff,
        original,
        table,
        graph,
        dependencies,
        bound_catalog,
        switch_refusal,
        vnode_count,
        is_sink: false,
    })
}

/// `EXPLAIN ALTER MATERIALIZED VIEW name AS query`: prints the impact plan of altering the
/// view in place. When the output signature changes, also prints what the replacement does
/// downstream (`explain_replacement`). With `verbose`, also prints the new fragment graph after
/// the `NoShuffle` insertions.
pub async fn handle_explain_alter_mv(
    handler_args: HandlerArgs,
    name: ObjectName,
    new_query: Box<Query>,
    options: ExplainOptions,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let AlterInPlacePlan {
        diff,
        original,
        table,
        mut graph,
        switch_refusal,
        ..
    } = gen_alter_in_place_plan(handler_args, name.clone(), new_query.clone()).await?;
    let mut lines = diff.explain_lines();
    if let Some(reason) = switch_refusal {
        lines.push(format!(
            "ALTER MATERIALIZED VIEW would be refused, with nothing built: {reason}"
        ));
    }
    if diff.changes_output() {
        lines.extend(
            super::alter_mv_output_signature::explain_replacement(
                &session, &original, &name, &new_query,
            )
            .await?,
        );
    }
    if options.verbose {
        diff.apply_no_shuffle_insertions(&mut graph)
            .map_err(|e| ErrorCode::InternalError(e.0))?;
        let graph = explain_stream_graph(&graph, Some(table), false);
        lines.push("New fragment graph after NoShuffle insertions:".to_owned());
        lines.extend(graph.lines().map(str::to_owned));
    }
    let rows = lines.into_iter().map(|l| ExplainRow { query_plan: l });
    Ok(PgResponse::builder(StatementType::EXPLAIN)
        .rows(rows)
        .into())
}

pub(super) fn not_supported(what: &str, detail: String) -> crate::error::RwError {
    ErrorCode::NotSupported(what.to_owned(), detail).into()
}

/// `ALTER MATERIALIZED VIEW name AS query` with `alter_in_place` enabled: builds the shadow of
/// the alteration, waits until it has caught up, then switches the view to it.
pub async fn handle_alter_mv_in_place(
    handler_args: HandlerArgs,
    name: ObjectName,
    new_query: Box<Query>,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let keep_shadow = session.config().alter_in_place_keep_shadow();
    let AlterInPlacePlan {
        diff,
        original,
        table,
        graph,
        mut dependencies,
        bound_catalog,
        vnode_count,
        switch_refusal: _,
        is_sink: _,
    } = gen_alter_in_place_plan(handler_args, name.clone(), new_query.clone()).await?;

    if original.name.ends_with(SHADOW_NAME_SUFFIX) {
        return Err(not_supported(
            "altering the shadow of an in-place alteration",
            "alter the original materialized view instead".to_owned(),
        ));
    }
    check_no_alter_in_place_in_progress(session.as_ref(), &original)?;
    let plan_text = || diff.explain_lines().join("\n");
    if diff.changes_output() {
        // The output signature changes: the view cannot keep its identifier, it is replaced
        // by a new materialized view under its name.
        return super::alter_mv_output_signature::handle_alter_mv_by_replacement(
            session,
            original,
            name,
            new_query,
            plan_text(),
        )
        .await;
    }
    if !diff.is_supported() {
        return Err(not_supported(
            "altering this materialized view in place",
            format!(
                "unset alter_in_place to use the default behavior.\n{}",
                plan_text()
            ),
        ));
    }
    if diff.is_unchanged() {
        // Same plan: nothing to recompute. Only the definition and the dependencies of the view
        // change, which the meta service does after checking the plan again on its own view of
        // the fragments.
        if keep_shadow {
            return Err(not_supported(
                "keeping the shadow of this in-place alteration",
                format!(
                    "the new definition has the same plan: there is no shadow to build.\n{}",
                    plan_text()
                ),
            ));
        }
        delay_alteration_after_planning_for_test(&session).await?;
        session
            .catalog_writer()?
            .alter_materialized_view_in_place(
                table,
                graph,
                dependencies,
                AlterInPlaceStep::DefinitionOnly,
                Some(bound_catalog),
            )
            .await
            .map_err(|e| {
                refused_by_meta(
                    &e,
                    "updating the definition in place",
                    format!("{e}\nThe view \"{}\" is unchanged.", original.name),
                )
            })?;
        return Ok(PgResponse::builder(StatementType::ALTER_MATERIALIZED_VIEW)
            .notice(format!(
                "the new definition of \"{}\" has the same plan: only the definition was \
                 updated, nothing was recomputed",
                original.name
            ))
            .into());
    }
    // Refuse before building the shadow: the meta service plans the switch-over against the
    // shadow as it would be deployed, and checks the fragments downstream. Building a shadow can
    // take hours on a big view, only to be refused at the end. The switch-over checks
    // everything again, since the catalog may change in between. A kept shadow is never
    // switched to, so it is not checked.
    if !keep_shadow {
        session
            .catalog_writer()?
            .alter_materialized_view_in_place(
                table.clone(),
                graph.clone(),
                dependencies.clone(),
                AlterInPlaceStep::DryRun,
                None,
            )
            .await
            .map_err(|e| {
                refused_by_meta(
                    &e,
                    "switching to the new definition in place",
                    format!(
                        "{e}\nNothing was built; the view \"{}\" is unchanged.\n{}",
                        original.name,
                        plan_text()
                    ),
                )
            })?;
    }
    let shadow_name = shadow_name(&original.name);
    let options = ShadowOptions {
        job_table: &table,
        name: shadow_name.clone(),
        definition: format!(
            "CREATE MATERIALIZED VIEW {} AS {}",
            Ident::from_real_value(&shadow_name),
            new_query
        ),
        vnode_count,
    };
    let ShadowPlan {
        graph: shadow_graph,
        mut staging_table,
        ..
    } = match diff.build_shadow(graph.clone(), &options) {
        Ok(shadow) => {
            tracing::info!(
                mv = %original.name,
                "building the shadow of an in-place alteration:\n{}\n{}",
                plan_text(),
                shadow.explain_lines().join("\n")
            );
            shadow
        }
        Err(e) => {
            return Err(not_supported(
                "building the shadow of this in-place alteration",
                format!("{e}\n{}", plan_text()),
            ));
        }
    };
    // The switch-over needs the shadow to have caught up, so the statement waits for it,
    // unless the shadow is kept for inspection.
    if !keep_shadow {
        staging_table.create_type = PbCreateType::Foreground as i32;
    }
    let background = staging_table.create_type == PbCreateType::Background as i32;
    // Dependencies of the new definition, for the switch-over.
    let view_dependencies = dependencies.clone();
    // The DDL lock: the view cannot be dropped while its shadow exists.
    dependencies.insert(original.id.as_object_id());

    delay_alteration_after_planning_for_test(&session).await?;
    {
        let _job_guard =
            session
                .env()
                .creating_streaming_job_tracker()
                .guard(CreatingStreamingJobInfo::new(
                    session.session_id(),
                    original.database_id,
                    original.schema_id,
                    shadow_name.clone(),
                ));
        let catalog_writer = session.catalog_writer()?;
        execute_with_long_running_notification(
            catalog_writer.create_materialized_view(
                staging_table,
                shadow_graph,
                dependencies,
                streaming_job_resource_type::ResourceType::Regular(true),
                false,
                None,
                // The shadow is planned with the new definition: refused if what it bound
                // changed since (another view altered in place, a relation replaced).
                Some(bound_catalog.clone()),
                // It runs with the settings of the view, whose fragments it becomes.
                Some(original.id.as_job_id()),
            ),
            &session,
            "ALTER MATERIALIZED VIEW (in place, shadow)",
            LongRunningNotificationAction::MonitorBackfillJob,
        )
        .await?;
    }

    if keep_shadow {
        return Ok(PgResponse::builder(StatementType::ALTER_MATERIALIZED_VIEW)
            .notice(format!(
                "the shadow \"{shadow_name}\" of the in-place alteration of \"{}\" was {} and \
                 is kept (alter_in_place_keep_shadow); the view is unchanged. Drop the shadow \
                 with DROP MATERIALIZED VIEW.",
                original.name,
                if background {
                    "created in the background"
                } else {
                    "built and has caught up"
                },
            ))
            .into());
    }

    // The switch-over: the meta service plans it again on its own view of the fragments and
    // refuses it, with nothing changed, when it cannot be done safely. The shadow is dropped
    // then, and the view keeps its old definition.
    let shadow = find_shadow(session.as_ref(), &original)?.ok_or_else(|| {
        ErrorCode::InternalError(format!("shadow \"{shadow_name}\" not found after creation"))
    })?;
    let catalog_writer = session.catalog_writer()?;
    let test_failure = session.config().alter_in_place_test_failure();
    let skip_cleanup = !session.config().alter_in_place_cleanup();
    let switched = execute_with_long_running_notification(
        catalog_writer.alter_materialized_view_in_place(
            table,
            graph,
            view_dependencies,
            AlterInPlaceStep::Switch {
                shadow_job_id: shadow.id.as_job_id(),
                test_failure,
                skip_cleanup,
            },
            Some(bound_catalog),
        ),
        &session,
        "ALTER MATERIALIZED VIEW (in place, switch-over)",
        LongRunningNotificationAction::DiagnoseBarrierLatency,
    )
    .await;
    if let Err(e) = switched {
        // The meta service drops the shadow of a failed switch-over itself, and says so in its
        // error, even if this statement is cancelled; a recovery that rolls a switch-over back
        // drops it too. Dropping it here as well covers a meta service that could not answer
        // (it restarted before the switch-over began). The meta service refuses to drop a shadow
        // whose switch-over a recovery must still resolve.
        if find_shadow(session.as_ref(), &original)?.is_some()
            && let Err(drop_err) = catalog_writer
                .drop_materialized_view(shadow.id, false)
                .await
        {
            tracing::debug!(
                error = %drop_err,
                shadow = %shadow_name,
                "the shadow of a failed switch-over was not dropped by the frontend"
            );
        }
        return Err(refused_by_meta(
            &e,
            "switching to the new definition in place",
            format!(
                "{e}\nIf the meta service restarted during the statement, a recovery may have \
                 finished the switch-over: check the definition of \"{}\" with SHOW CREATE \
                 MATERIALIZED VIEW.",
                original.name
            ),
        ));
    }
    Ok(PgResponse::empty_result(
        StatementType::ALTER_MATERIALIZED_VIEW,
    ))
}
