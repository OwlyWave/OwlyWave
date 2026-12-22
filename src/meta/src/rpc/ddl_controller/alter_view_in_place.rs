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

//! Fork: `ALTER VIEW ... AS` / `CREATE OR REPLACE VIEW` of a simple view with `alter_in_place`
//! (lot 5 of `docs/fork/alter-view-in-place.md`).
//!
//! A simple view is inlined into the materialized views that read it. The frontend replans each
//! of them with the new query of the view and builds one shadow job per materialized view whose
//! plan changes. The meta service then switches all of them in **one** atomic switch-over: one
//! install barrier and one finish barrier carry the plans of every materialized view, and the
//! new definition of the simple view travels in the intent of one of the switch-overs, so it is
//! committed with them, by the statement or by a recovery.
//!
//! The crash safety of a single switch-over carries over unchanged: every intent is resolved on
//! its own from the committed epochs of its view and staging tables, and since all the plans are
//! switched by the same barriers in one database, the epochs committed in Hummock roll all of
//! them forward or all of them back.
//!
//! A streaming job that starts reading the view after the check of its readers is refused until
//! the catalog commit (`CatalogController::alter_in_place_register_view`).
//!
//! Refused, with nothing changed: a dependent that is not a materialized view (sink...), a
//! materialized view still being created, materialized views in different databases, and a chain
//! (a switched materialized view downstream of another one): the shadow of the downstream one
//! would read the old version of the upstream one.

use std::collections::{HashMap, HashSet};

use risingwave_common::id::JobId;
use risingwave_common::util::alter_plan_diff::{AlterPlanDiff, PlanGraph};
use risingwave_meta_model::{JobStatus, ObjectId};
use risingwave_pb::catalog::{PbTable, PbView};
use risingwave_pb::ddl_service::PbBoundCatalogSnapshot;
use risingwave_pb::stream_plan::{
    PbAlterInPlaceViewColumns, StreamFragmentGraph as StreamFragmentGraphProto,
};
use thiserror_ext::AsReport;

use super::DdlController;
use super::alter_in_place::{PlannedSwitch, TestFailure, refused};
use crate::barrier::{AlterInPlaceSwitchStep, Command};
use crate::controller::alter_in_place::{commit_alter_in_place_switch, test_pause_at};
use crate::controller::alter_view_columns::same_view_columns;
use crate::controller::alter_view_in_place::{
    AlterInPlaceViewDependent, alter_in_place_view_update,
};
use crate::manager::NotificationVersion;
use crate::model::FragmentId;
use crate::{MetaError, MetaResult};

/// One materialized view of an in-place `ALTER VIEW`.
#[derive(Debug, Clone)]
pub struct AlterViewInPlaceJob {
    /// Its new catalog, planned with the new query of the view.
    pub table: PbTable,
    pub fragment_graph: StreamFragmentGraphProto,
    /// `None` when its plan does not change.
    pub shadow_job_id: Option<JobId>,
    pub dependencies: HashSet<ObjectId>,
    /// What the planning of its new plan bound, the altered view recorded with its definition
    /// in place (see `PbBoundCatalogSnapshot`).
    pub bound_catalog: Option<PbBoundCatalogSnapshot>,
}

impl DdlController {
    /// Gives the simple view `view` its new query and columns, and switches every materialized
    /// view that reads it (`jobs`) to its new plan in one atomic switch-over. Refused, with
    /// nothing changed, when that cannot be done safely; the frontend then drops the shadows.
    pub(crate) async fn alter_view_in_place(
        &self,
        view: PbView,
        view_dependencies: HashSet<ObjectId>,
        jobs: Vec<AlterViewInPlaceJob>,
        test_failure: String,
        bound_catalog: Option<PbBoundCatalogSnapshot>,
        dependent_views: Vec<PbAlterInPlaceViewColumns>,
    ) -> MetaResult<NotificationVersion> {
        let test_failure = TestFailure::parse(&test_failure)?;
        let catalog = &self.metadata_manager.catalog_controller;
        test_pause_at("alter_in_place_before_switch").await;
        // No reschedule may change the actors between the planning and the barriers.
        let _reschedule_guard = self.stream_manager.reschedule_lock_write_guard().await;

        // The view in place: only its query and columns change.
        let view_in_place = catalog.alter_in_place_get_view(view.id).await?;
        if view_in_place.name != view.name
            || view_in_place.schema_id != view.schema_id
            || view_in_place.database_id != view.database_id
        {
            return Err(refused(format!(
                "the view \"{}\" changed during the alteration",
                view_in_place.name
            )));
        }

        // Every materialized view that reads the view is in the request, and nothing else
        // reads it. The shadow jobs of the request read it too.
        let shadow_jobs: HashSet<JobId> = jobs.iter().filter_map(|j| j.shadow_job_id).collect();
        let requested: HashMap<JobId, &AlterViewInPlaceJob> = jobs
            .iter()
            .map(|job| (job.table.id.as_job_id(), job))
            .collect();
        if requested.len() != jobs.len() {
            return Err(refused("a materialized view is listed twice"));
        }
        let mut found = HashSet::new();
        // From here to the catalog commit, no streaming job may start reading the view: it
        // would be planned with the old definition and not switched.
        let _view_guard = catalog.alter_in_place_register_view(view.id).await?;
        let dependents = catalog.alter_in_place_view_dependents(view.id).await?;
        let mut dependent_view_ids = HashSet::new();
        for dependent in dependents {
            match dependent {
                AlterInPlaceViewDependent::View(oid) => {
                    dependent_view_ids.insert(oid.as_view_id());
                }
                AlterInPlaceViewDependent::MaterializedView(job_id, _)
                    if shadow_jobs.contains(&job_id) => {}
                AlterInPlaceViewDependent::MaterializedView(job_id, status) => {
                    if !requested.contains_key(&job_id) {
                        return Err(refused(format!(
                            "the materialized view {job_id} reads the view and is not part of \
                             the alteration (created meanwhile?)"
                        )));
                    }
                    if status != JobStatus::Created {
                        return Err(refused(format!(
                            "the materialized view {job_id} that reads the view is still being \
                             created"
                        )));
                    }
                    found.insert(job_id);
                }
                AlterInPlaceViewDependent::Other(oid, kind) => {
                    return Err(refused(format!(
                        "object {oid} ({kind}) reads the view: only materialized views and \
                         simple views are supported"
                    )));
                }
            }
        }
        if let Some(job_id) = requested.keys().find(|job_id| !found.contains(*job_id)) {
            return Err(refused(format!(
                "the materialized view {job_id} does not read the view"
            )));
        }
        // When the columns of the view change, every simple view that reads it was bound again
        // by the frontend, as every materialized view is replanned. (Binding a view records
        // every view it goes through: the dependents are all the readers.)
        if !same_view_columns(&view_in_place.columns, &view.columns) {
            catalog
                .check_dependent_view_columns(&dependent_view_ids, &dependent_views)
                .await?;
        } else if !dependent_views.is_empty() {
            return Err(refused(
                "the columns of the view do not change, those of its readers cannot either",
            ));
        }
        // The new query of the view and the new plan of every materialized view were planned
        // against the catalog of the frontend: refused if what they bound changed since, such as
        // another view that a materialized view reads, altered by another session. The shadows
        // were checked at their creation; this also covers the materialized views without a
        // shadow (unchanged plan) and what changed while the shadows were built. The view itself
        // is recorded with its definition in place, which it keeps until the catalog commit, and
        // the lock held until then keeps the check true (see `check_alteration_bound_catalogs`).
        {
            let mut plans = vec![(
                view.name.as_str(),
                &view_dependencies,
                bound_catalog.as_ref(),
            )];
            plans.extend(jobs.iter().map(|job| {
                (
                    job.table.name.as_str(),
                    &job.dependencies,
                    job.bound_catalog.as_ref(),
                )
            }));
            catalog.check_alteration_bound_catalogs(&plans).await?;
        }

        // Plan every materialized view, on the fragments in place.
        let mut unchanged = vec![];
        let mut planned: Vec<PlannedSwitch> = vec![];
        for job in jobs {
            let job_id = job.table.id.as_job_id();
            match job.shadow_job_id {
                None => {
                    self.check_alter_in_place_unchanged(&job.table, &job.fragment_graph)
                        .await?;
                    unchanged.push((job_id, job.dependencies));
                }
                Some(shadow_job_id) => {
                    let name = job.table.name.clone();
                    let switch = self
                        .plan_alter_in_place_switch(
                            job.table,
                            job.fragment_graph,
                            shadow_job_id,
                            job.dependencies,
                            test_failure,
                        )
                        .await
                        .map_err(|e| {
                            MetaError::invalid_parameter(format!(
                                "materialized view \"{name}\": {}",
                                e.as_report()
                            ))
                        })?;
                    planned.push(switch);
                }
            }
        }
        for job_id in planned.iter().map(|p| p.switch.view_job_id) {
            let database_id = catalog.get_object_database_id(job_id).await?;
            if database_id != view.database_id {
                return Err(refused(format!(
                    "the materialized view {job_id} is in another database than the view"
                )));
            }
        }
        // A chain cannot be switched at once: the shadow of the downstream materialized view
        // read the old version of the upstream one.
        for upstream in &planned {
            for downstream in &planned {
                let downstream_job = downstream.switch.view_job_id;
                if downstream_job != upstream.switch.view_job_id
                    && upstream.downstream_jobs.contains(&downstream_job)
                {
                    return Err(refused(format!(
                        "the materialized view {downstream_job} reads the materialized view {} \
                         and both read the view: a chain of materialized views to switch is not \
                         supported yet",
                        upstream.switch.view_job_id
                    )));
                }
            }
        }

        let view_update =
            alter_in_place_view_update(view, &view_dependencies, unchanged, dependent_views);
        if planned.is_empty() {
            tracing::info!(
                view = %view_in_place.name,
                "in-place alteration of a view with no materialized view to switch"
            );
            return catalog.alter_in_place_update_view(&view_update).await;
        }
        tracing::info!(
            view = %view_in_place.name,
            jobs = ?planned.iter().map(|p| p.switch.view_job_id).collect::<Vec<_>>(),
            "atomic switch-over of the materialized views that read an altered view"
        );
        planned[0].catalog_switch.view_update = Some(view_update);

        // The intents, persisted before the first barrier. Any failure rolls back the ones
        // persisted so far.
        let switches: Vec<(JobId, JobId, FragmentId, FragmentId)> = planned
            .iter()
            .map(|p| {
                (
                    p.switch.view_job_id,
                    p.switch.shadow_job_id,
                    p.catalog_switch.staging_fragment(),
                    p.catalog_switch.producer_fragment(),
                )
            })
            .collect();
        for (i, p) in planned.iter().enumerate() {
            if let Err(e) = catalog.begin_alter_in_place_switch(&p.catalog_switch).await {
                for &(_, shadow_job_id, staging_fragment, _) in &switches[..i] {
                    catalog
                        .abort_alter_in_place_switch(shadow_job_id, staging_fragment)
                        .await?;
                }
                return Err(e);
            }
        }
        test_pause_at("alter_in_place_before_install").await;
        if test_failure == TestFailure::BeforeInstall {
            tracing::warn!("simulated crash before the install barrier of a switch-over");
            return self.alter_in_place_switches_outcome(&switches, true).await;
        }
        if test_failure == TestFailure::DelayBeforeInstall {
            tracing::warn!("simulated delay before the install barrier of a switch-over");
            tokio::time::sleep(TestFailure::DELAY).await;
        }

        let plans: Vec<_> = planned.into_iter().map(|p| p.switch).collect();
        let result = self
            .stream_manager
            .barrier_scheduler
            .run_multiple_commands_reporting_injection(
                view_in_place.database_id,
                vec![
                    Command::AlterInPlaceSwitch(AlterInPlaceSwitchStep::Install(plans.clone())),
                    Command::AlterInPlaceSwitch(AlterInPlaceSwitchStep::Finish(plans)),
                ],
            )
            .await;
        match result {
            // No barrier ran and none will: roll back at once.
            Err((false, e)) => {
                let mut all_aborted = true;
                for &(_, shadow_job_id, staging_fragment, _) in &switches {
                    all_aborted &= catalog
                        .abort_alter_in_place_switch(shadow_job_id, staging_fragment)
                        .await?;
                }
                if all_aborted {
                    Err(e)
                } else {
                    // A recovery resolved them first (necessarily by a rollback).
                    self.alter_in_place_switches_outcome(&switches, false).await
                }
            }
            // A barrier failed: the recovery that follows resolves the switch-overs.
            Err((true, e)) => {
                tracing::warn!(
                    error = %e.as_report(),
                    "the switch-over of an in-place alteration was interrupted by a failure"
                );
                self.alter_in_place_switches_outcome(&switches, false).await
            }
            // Both barriers are committed: commit the catalog of every switch-over.
            Ok(()) => {
                test_pause_at("alter_in_place_before_catalog_commit").await;
                match test_failure {
                    TestFailure::BeforeCatalogCommit => {
                        tracing::warn!(
                            "simulated crash before the catalog commit of a switch-over"
                        );
                        return self.alter_in_place_switches_outcome(&switches, true).await;
                    }
                    TestFailure::HangBeforeCatalogCommit => {
                        tracing::warn!("simulated hang before the catalog commit of a switch-over");
                        return std::future::pending().await;
                    }
                    _ => {}
                }
                let mut version = None;
                for (i, &(_, shadow_job_id, staging_fragment, _)) in switches.iter().enumerate() {
                    match commit_alter_in_place_switch(
                        catalog,
                        &self.stream_manager.hummock_manager,
                        shadow_job_id,
                        staging_fragment,
                    )
                    .await
                    {
                        Ok(Some(v)) => version = Some(v),
                        // Already rolled forward by a recovery, with the remaining ones.
                        Ok(None) => {
                            return self
                                .alter_in_place_switches_outcome(&switches[i..], false)
                                .await;
                        }
                        // Only a recovery can bring the catalog and the running graph
                        // together, and it rolls the remaining ones forward.
                        Err(e) => {
                            tracing::warn!(
                                error = %e.as_report(),
                                "failed to commit the catalog of a switch-over, recovering"
                            );
                            return self
                                .alter_in_place_switches_outcome(&switches[i..], true)
                                .await;
                        }
                    }
                }
                version.ok_or_else(|| MetaError::from(anyhow::anyhow!("no switch-over")))
            }
        }
    }

    /// Refuses, with nothing changed, a materialized view whose new plan `fragment_graph` is not
    /// its plan in place.
    async fn check_alter_in_place_unchanged(
        &self,
        table: &PbTable,
        fragment_graph: &StreamFragmentGraphProto,
    ) -> MetaResult<()> {
        let catalog = &self.metadata_manager.catalog_controller;
        let job_id = table.id.as_job_id();
        if catalog.get_streaming_job_status(job_id).await? != JobStatus::Created {
            return Err(refused(format!("job {job_id} is not created")));
        }
        let info = self.alter_in_place_fragment_info(job_id).await?;
        let old = PlanGraph::from_table_fragment_info(&info)
            .map_err(|e| refused(format!("fragments in place: {}", e.0)))?;
        let new = PlanGraph::from_fragment_graph(fragment_graph, Some(table))
            .map_err(|e| refused(format!("new plan: {}", e.0)))?;
        let diff = AlterPlanDiff::compute(&old, &new);
        if !diff.is_unchanged() {
            return Err(refused(format!(
                "the plan of materialized view \"{}\" is not the plan in place:\n{}",
                table.name,
                diff.explain_lines().join("\n")
            )));
        }
        Ok(())
    }

    /// The outcome of switch-overs of one statement resolved by a recovery (see
    /// `decide_alter_in_place_switch`). They were switched by the same barriers, so they are
    /// all rolled forward or all rolled back; `recover` asks for a recovery at once.
    async fn alter_in_place_switches_outcome(
        &self,
        switches: &[(JobId, JobId, FragmentId, FragmentId)],
        recover: bool,
    ) -> MetaResult<NotificationVersion> {
        let mut forward = None;
        let mut back = None;
        for (i, &(view_job_id, shadow_job_id, staging_fragment, producer_fragment)) in
            switches.iter().enumerate()
        {
            match self
                .alter_in_place_switch_outcome(
                    view_job_id,
                    shadow_job_id,
                    staging_fragment,
                    producer_fragment,
                    recover && i == 0,
                )
                .await
            {
                Ok(version) => forward = Some(version),
                Err(e) => back = back.or(Some(e)),
            }
        }
        match (forward, back) {
            (Some(version), None) => Ok(version),
            (None, Some(e)) => Err(e),
            (Some(_), Some(e)) => Err(MetaError::from(anyhow::anyhow!(
                "the switch-overs of the in-place alteration were not all resolved the same way \
                 by the recovery: {}",
                e.as_report()
            ))),
            (None, None) => Err(MetaError::from(anyhow::anyhow!("no switch-over"))),
        }
    }
}
