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

//! Fork: switch-over of an in-place `ALTER MATERIALIZED VIEW` to its shadow job (lot 3 of
//! `docs/fork/alter-view-in-place.md`, section 6.2).
//!
//! Under the reschedule lock, the impact plan is computed again on the fragments in place as
//! the meta service sees them ([`AlterPlanDiff::plan_switch`]), the fragments that receive the
//! diff are checked, then two barriers run:
//!
//! 1. install (checkpoint `B`): the replaced fragments of the view and the staging fragment of
//!    the shadow job stop, the view adopts the recomputed fragments, and a reconcile fragment
//!    on the edge of the high cut merges the stored copy with the staging table at `B.prev`
//!    and emits the diff to the kept consumer before passing the live stream through;
//! 2. finish (checkpoint `B + 1`): the reconcile fragment is replaced by the direct edge from
//!    the producer to the consumer.
//!
//! The catalog is committed once both barriers are collected, in one transaction. The
//! reconcile fragment is never persisted.
//!
//! Crash safety: the catalog commit is persisted as an intent before the first barrier
//! (`CatalogController::begin_alter_in_place_switches`). Whatever happens afterwards, the
//! switch-over ends in one of two consistent states, and the statement reports which one:
//!
//! - nothing was injected: the intent is removed, the view is unchanged;
//! - both barriers are committed: the catalog is committed, here or by a recovery;
//! - any other failure goes through a recovery, which rolls the switch-over forward or back
//!   from the epochs committed in Hummock (`decide_alter_in_place_switch`); the statement
//!   waits for it and reports its outcome.
//!
//! The work runs in a task spawned by the ddl controller: cancelling the statement does not
//! interrupt it.
//!
//! Before building the shadow job, the frontend asks for a dry run
//! ([`DdlController::check_alter_materialized_view_in_place`]): the same planning and checks,
//! against the shadow job as it would be deployed, so that a refused alteration fails at once.
//! A failed switch-over drops its shadow job: here when the view is unchanged and no recovery
//! is pending, or in the recovery that rolls it back.

use std::collections::HashSet;
use std::time::Duration;

use risingwave_common::catalog::FragmentTypeMask;
use risingwave_common::id::JobId;
use risingwave_common::util::alter_plan_diff::{
    AlterPlanDiff, PlanGraph, RebuiltConsumer, ShadowOptions, SwitchPlan,
    cross_db_downstream_refusal, direct_sink_refusal, downstream_refusal, job_vnode_count,
    sinks_held_until_committed, table_forgets_rows,
};
use risingwave_common::util::stream_graph_visitor::visit_stream_node_body;
use risingwave_meta_model::object::ObjectType;
use risingwave_meta_model::{DatabaseId, JobStatus, ObjectId, StreamingParallelism, TableId};
use risingwave_pb::catalog::PbTable;
use risingwave_pb::ddl_service::{PbBoundCatalogSnapshot, streaming_job_resource_type};
use risingwave_pb::id::SinkId;
use risingwave_pb::meta::list_table_fragments_response::{
    ActorInfo, FragmentInfo, TableFragmentInfo,
};
use risingwave_pb::stream_plan::StreamFragmentGraph as StreamFragmentGraphProto;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use thiserror_ext::AsReport;

use super::{DdlController, DropMode};
use crate::barrier::{
    AlterInPlaceCutSwitch, AlterInPlaceRebuiltConsumer, AlterInPlaceSwitchPlan,
    AlterInPlaceSwitchStep, Command,
};
use crate::controller::alter_in_place::{
    AlterInPlaceCatalogCut, AlterInPlaceCatalogSwitch, SHADOW_NAME_SUFFIX,
    commit_alter_in_place_switches, test_hide_staging_table, test_pause_at,
};
use crate::controller::id::IdCategory;
use crate::manager::{IGNORED_NOTIFICATION_VERSION, NotificationVersion};
use crate::model::{FragmentId, StreamContext};
use crate::stream::fragment_node_lock::lock_fragment_nodes_for_switch;
use crate::{MetaError, MetaResult};

/// How long a statement whose switch-over failed waits for the recovery to resolve it before
/// asking for one.
pub(super) const RECOVERY_WAIT: Duration = Duration::from_secs(60);

/// A simulated crash during the switch-over (session variable `alter_in_place_test_failure`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TestFailure {
    None,
    /// The intent is persisted, then the meta service "crashes" before any barrier.
    BeforeInstall,
    /// Same point, then the statement never returns: a test restarts the cluster.
    HangBeforeInstall,
    /// Same point as [`Self::BeforeInstall`], and the recovery treats the staging table as
    /// missing from Hummock: an unexpected state, which the recovery must roll back without
    /// looping.
    MissingStagingBeforeInstall,
    /// `ALTER VIEW` only: same point, then the switch-over goes on after [`Self::DELAY`], for a
    /// test that runs another DDL meanwhile.
    DelayBeforeInstall,
    /// The finish barrier fails after the install barrier.
    BetweenBarriers,
    /// Both barriers are committed, then the meta service "crashes" before the catalog commit.
    BeforeCatalogCommit,
    /// Same point, then the statement never returns: a test restarts the cluster.
    HangBeforeCatalogCommit,
    /// Replacement of a view whose output signature changes: same point, then the alteration goes
    /// on after [`Self::DELAY`], for a test that reads the converted views meanwhile.
    DelayBeforeCatalogCommit,
    /// Replacement of a view whose output signature changes: the catalog is committed, then
    /// the meta service "crashes" before the replaced jobs are stopped.
    AfterCatalogCommit,
    /// Replacement of a view whose output signature changes: the catalog is committed and the
    /// replaced jobs are stopped, but the statement gets an error and the frontends receive the
    /// new catalog only [`Self::NOTIFICATION_DELAY`] later, as when the connection to the meta
    /// service is lost right after the commit.
    ErrorAfterCatalogCommit,
}

impl TestFailure {
    pub(super) const DELAY: std::time::Duration = std::time::Duration::from_secs(20);
    pub(super) const NOTIFICATION_DELAY: std::time::Duration = std::time::Duration::from_secs(5);

    pub(super) fn parse(value: &str) -> MetaResult<Self> {
        let failure = match value {
            // Honored by the frontend: at the creation of a new object, and between the
            // planning of an in-place alteration and what it builds or sends.
            "" | "delay_create_after_planning" | "delay_alter_after_planning" => {
                return Ok(Self::None);
            }
            "before_install" => Self::BeforeInstall,
            "hang_before_install" => Self::HangBeforeInstall,
            "missing_staging_before_install" => Self::MissingStagingBeforeInstall,
            "delay_before_install" => Self::DelayBeforeInstall,
            "between_barriers" => Self::BetweenBarriers,
            "before_catalog_commit" => Self::BeforeCatalogCommit,
            "hang_before_catalog_commit" => Self::HangBeforeCatalogCommit,
            "delay_before_catalog_commit" => Self::DelayBeforeCatalogCommit,
            "after_catalog_commit" => Self::AfterCatalogCommit,
            "error_after_catalog_commit" => Self::ErrorAfterCatalogCommit,
            other => {
                return Err(MetaError::invalid_parameter(format!(
                    "unknown alter_in_place_test_failure \"{other}\""
                )));
            }
        };
        if !cfg!(debug_assertions) {
            return Err(MetaError::invalid_parameter(
                "alter_in_place_test_failure is only honored by debug builds",
            ));
        }
        Ok(failure)
    }
}

/// A planned switch-over of one materialized view.
pub(super) struct PlannedSwitch {
    pub switch: AlterInPlaceSwitchPlan,
    pub catalog_switch: AlterInPlaceCatalogSwitch,
}

/// The impact plan of the switch-over of one materialized view, computed again on the fragments
/// in place, before the checks that depend on the other switch-overs of the statement.
pub(super) struct ComputedSwitch {
    /// The new catalog of the view, as planned for the new definition.
    pub view: PbTable,
    pub view_in_place: PbTable,
    pub view_info: TableFragmentInfo,
    pub plan: SwitchPlan,
    /// The job is a sink that reads an altered simple view directly. `view` and `view_in_place`
    /// then only carry what is common to every job, and the fragment of the sink operator.
    pub is_sink: bool,
}

/// The identifiers of a switch-over that runs, to find its outcome after a recovery.
struct SwitchInRun {
    view_job_id: JobId,
    shadow_job_id: JobId,
    staging_fragment: FragmentId,
    producer_fragment: FragmentId,
}

pub(super) fn refused(reason: impl std::fmt::Display) -> MetaError {
    MetaError::invalid_parameter(format!(
        "cannot switch to the new definition in place: {reason}"
    ))
}

impl DdlController {
    /// Fork: a job built by an in-place alteration (the shadow of a materialized view, a
    /// replacing or rebuilt materialized view, the shadow of an index) takes the settings of the
    /// job `job_id` that it replaces, as upstream's replacement of a job does
    /// (`create_job_catalog_for_replace`): its parallelism (returned, for the catalog of the new
    /// job), its adaptive parallelism strategy, its resource group and its streaming config
    /// override. Without them, the new job would run with the settings of the session, and the
    /// fragments adopted by a switch-over would keep the actors rendered for them.
    ///
    /// Not taken: the max parallelism, which the frontend chose already (the vnode count of the
    /// hash fragments of the view for a shadow, `job_vnode_count`), the timezone, part of the
    /// plan of the new definition, and the backfill parallelism, which only applies while the
    /// new job backfills (as upstream, which does not inherit it either). The resource group of a serverless backfill is temporary:
    /// the request's resource type is kept then.
    pub(super) async fn inherit_alter_in_place_settings(
        &self,
        job_id: JobId,
        fragment_graph: &mut StreamFragmentGraphProto,
        resource_type: &mut streaming_job_resource_type::ResourceType,
    ) -> MetaResult<StreamingParallelism> {
        let job = self
            .metadata_manager
            .catalog_controller
            .alter_in_place_job_settings(job_id)
            .await?;
        fragment_graph.adaptive_parallelism_strategy = job
            .adaptive_parallelism_strategy
            .clone()
            .unwrap_or_default();
        if let Some(ctx) = fragment_graph.ctx.as_mut() {
            ctx.config_override = job.config_override.clone().unwrap_or_default();
        }
        if !job.is_serverless_backfill {
            *resource_type = match job.specific_resource_group {
                Some(group) => {
                    streaming_job_resource_type::ResourceType::SpecificResourceGroup(group)
                }
                None => streaming_job_resource_type::ResourceType::Regular(true),
            };
        }
        tracing::info!(
            %job_id,
            parallelism = ?job.parallelism,
            adaptive_parallelism_strategy = ?job.adaptive_parallelism_strategy,
            ?resource_type,
            "a job built by an in-place alteration takes the settings of the job it replaces"
        );
        Ok(job.parallelism)
    }

    /// The fragments of a job in place, in the form returned by `ListTableFragments`.
    pub(super) async fn alter_in_place_fragment_info(
        &self,
        job_id: JobId,
    ) -> MetaResult<TableFragmentInfo> {
        let catalog = &self.metadata_manager.catalog_controller;
        let (table_fragments, fragment_actors, _) = catalog.get_job_fragments_by_id(job_id).await?;
        let mut dispatchers = catalog
            .get_fragment_actor_dispatchers(table_fragments.fragment_ids().collect())
            .await?;
        let ctx = table_fragments.ctx.to_protobuf();
        Ok(TableFragmentInfo {
            fragments: table_fragments
                .fragments
                .into_iter()
                .map(|(id, fragment)| FragmentInfo {
                    id,
                    actors: fragment_actors
                        .get(&id)
                        .into_iter()
                        .flatten()
                        .map(|actor| ActorInfo {
                            id: actor.actor_id,
                            node: Some(fragment.nodes.clone()),
                            dispatcher: dispatchers
                                .get_mut(&fragment.fragment_id)
                                .and_then(|dispatchers| dispatchers.remove(&actor.actor_id))
                                .unwrap_or_default(),
                        })
                        .collect(),
                })
                .collect(),
            ctx: Some(ctx),
        })
    }

    /// Refuses to drop the view or the shadow job of a switch-over in progress, whose intent
    /// the next recovery resolves: dropping either would leave that recovery with half of the
    /// switch-over.
    pub(super) async fn refuse_drop_during_alter_in_place_switch(
        &self,
        object_id: ObjectId,
    ) -> MetaResult<()> {
        let switches = self
            .metadata_manager
            .catalog_controller
            .list_alter_in_place_switches(None)
            .await?;
        if switches.iter().any(|s| {
            s.shadow_job_id.as_object_id() == object_id || s.view_job_id.as_object_id() == object_id
        }) {
            return Err(MetaError::invalid_parameter(
                "a switch-over of an in-place alteration of this materialized view is in \
                 progress: the next recovery finishes or undoes it, then it can be dropped",
            ));
        }
        Ok(())
    }

    /// Updates the definition and the dependencies of the materialized view `view` (its new
    /// catalog), whose new plan `fragment_graph` is identical to the plan in place: nothing to
    /// recompute, no barrier. Refused, with nothing changed, if the plans differ.
    async fn alter_materialized_view_definition_in_place(
        &self,
        view: PbTable,
        fragment_graph: StreamFragmentGraphProto,
        dependencies: HashSet<ObjectId>,
        bound_catalog: Option<PbBoundCatalogSnapshot>,
    ) -> MetaResult<NotificationVersion> {
        let catalog = &self.metadata_manager.catalog_controller;
        let view_job_id = view.id.as_job_id();
        // No reschedule nor switch-over may change the fragments between the check and the
        // catalog update.
        let _reschedule_guard = self.stream_manager.reschedule_lock_write_guard().await;
        if catalog.get_streaming_job_status(view_job_id).await? != JobStatus::Created {
            return Err(refused(format!("job {view_job_id} is not created")));
        }
        catalog
            .check_alteration_row_formats(&view.name, &fragment_graph)
            .await?;
        let view_info = self.alter_in_place_fragment_info(view_job_id).await?;
        let old = PlanGraph::from_table_fragment_info(&view_info)
            .map_err(|e| refused(format!("fragments in place: {}", e.0)))?;
        let new = PlanGraph::from_fragment_graph(&fragment_graph, Some(&view))
            .map_err(|e| refused(format!("new plan: {}", e.0)))?;
        let diff = AlterPlanDiff::compute(&old, &new);
        if !diff.is_unchanged() {
            return Err(refused(format!(
                "the plan of the new definition is not the plan in place:\n{}",
                diff.explain_lines().join("\n")
            )));
        }
        // The new definition was planned against the catalog of the frontend: refused if what
        // it bound changed since.
        catalog
            .check_alteration_bound_catalogs(&[(
                view.name.as_str(),
                &dependencies,
                bound_catalog.as_ref(),
            )])
            .await?;
        tracing::info!(
            view = %view.name,
            "in-place alteration with an unchanged plan: only the definition is updated"
        );
        catalog
            .alter_in_place_update_definition(view_job_id, view.definition, dependencies)
            .await
    }

    /// Dry run of an in-place alteration, before its shadow job is built: plans the switch-over
    /// of the materialized view `view` (its new catalog, as planned for the new definition) to
    /// the shadow of `fragment_graph` as it would be deployed, and checks the fragments that
    /// would receive the diff. Refused with the reason the switch-over would be refused, with
    /// nothing changed. Advisory: the switch-over checks everything again under the lock.
    pub(crate) async fn check_alter_materialized_view_in_place(
        &self,
        view: PbTable,
        fragment_graph: StreamFragmentGraphProto,
    ) -> MetaResult<NotificationVersion> {
        // The fragments must not change while they are read.
        let _reschedule_guard = self.stream_manager.reschedule_lock_read_guard().await;
        let ComputedSwitch {
            view_in_place,
            plan,
            ..
        } = self
            .compute_alter_in_place_switch(view, false, fragment_graph, None)
            .await?;
        self.check_alter_in_place_switch_targets(&plan, &view_in_place, &HashSet::new())
            .await?;
        for rebuilt in plan.rebuilt_consumers() {
            self.alter_in_place_rebuilt_consumer(rebuilt).await?;
        }
        tracing::info!(
            view = %view_in_place.name,
            "dry run of the switch-over of an in-place alteration accepted:\n{}",
            plan.explain_lines().join("\n")
        );
        // Nothing changed: no catalog version to wait for. The current notification version
        // may belong to a notification that does not advance the catalog version of the
        // frontends (a serving mapping), which a frontend would wait for forever.
        Ok(IGNORED_NOTIFICATION_VERSION)
    }

    /// Checks of a planned switch-over against the catalog, shared by the dry run and the
    /// switch-over: the table of the view stays where it is, and every fragment that receives
    /// the diff can absorb it, except those that the other switch-overs of the statement stop at
    /// the install barrier, which never receive it, or rebuild, which are checked there with
    /// their new node (`elsewhere`). Returns the decoupled
    /// sinks downstream of the change, whose log store reader must hold the switch epoch until
    /// its commit.
    pub(super) async fn check_alter_in_place_switch_targets(
        &self,
        plan: &SwitchPlan,
        view_in_place: &PbTable,
        elsewhere: &HashSet<FragmentId>,
    ) -> MetaResult<Vec<SinkId>> {
        let catalog = &self.metadata_manager.catalog_controller;
        // The table of the view stays where it is: in a kept fragment, or in the rebuilt
        // fragment, which keeps its id and its state tables.
        let view_table_fragment = view_in_place.fragment_id.as_raw_id();
        if !plan.kept_fragments.contains(&view_table_fragment)
            && !plan
                .rebuilt_consumers()
                .any(|r| r.fragment_id == view_table_fragment)
        {
            return Err(refused(
                "the fragment of the table of the view (or of the sink operator) is recomputed: not \
                 supported yet",
            ));
        }

        // Every fragment that receives the diff must absorb it in one epoch (section 7.3 of the
        // design and audit of section 14.5).
        // The fragments downstream of every consumer, each once.
        let mut downstream = vec![];
        let mut seen = HashSet::new();
        for consumer in plan.consumer_fragments() {
            for fragment in catalog
                .alter_in_place_downstream_fragments(consumer.into())
                .await?
            {
                if seen.insert(fragment.fragment_id) && !elsewhere.contains(&fragment.fragment_id) {
                    downstream.push(fragment);
                }
            }
        }
        tracing::info!(
            view = %view_in_place.name,
            consumers = ?plan.consumer_fragments(),
            downstream = ?downstream
                .iter()
                .map(|f| (f.fragment_id, f.job_id, f.status, f.through_cross_db))
                .collect::<Vec<_>>(),
            "fragments that receive the diff of an in-place alteration"
        );
        let mut held_sinks = vec![];
        for fragment in &downstream {
            let (fragment_id, job_id) = (fragment.fragment_id, fragment.job_id);
            // A rebuilt consumer is checked with its new node: the subtree below the cut goes.
            let node = match plan
                .rebuilt_consumers()
                .find(|rebuilt| rebuilt.fragment_id == fragment_id.as_raw_id())
            {
                Some(rebuilt) => &rebuilt.node,
                None => &fragment.node,
            };
            // A job of another database reads the table of the view, or of a job downstream,
            // through its change log: it receives the diff after the switch epoch is committed,
            // as one more epoch of the change log, spread over the epochs of its own database.
            // Nothing can roll the diff back by then, but its operators must absorb the diff like
            // any operator downstream (same checks, same reasons).
            let place = if fragment.through_cross_db {
                "in another database, reading the change log of a table downstream of the change"
            } else {
                "downstream of the change"
            };
            if fragment.status != JobStatus::Created {
                return Err(refused(format!(
                    "job {job_id} {place} is still being created"
                )));
            }
            let refusal = if fragment.through_cross_db {
                cross_db_downstream_refusal(node)
            } else {
                downstream_refusal(node)
            };
            if let Some(reason) = refusal {
                return Err(refused(format!(
                    "fragment {fragment_id} of job {job_id} {place}: {reason}"
                )));
            }
            // A decoupled sink of another database only sees the diff once it is committed: it
            // has nothing to hold, and its actors do not receive the barriers of the switch-over.
            if !fragment.through_cross_db {
                held_sinks.extend(sinks_held_until_committed(node));
            }
        }
        held_sinks.sort_unstable();
        held_sinks.dedup();
        Ok(held_sinks)
    }

    /// The edges of a rebuilt consumer with the kept fragments around it, checked against the
    /// plan.
    pub(super) async fn alter_in_place_rebuilt_consumer(
        &self,
        rebuilt: &RebuiltConsumer,
    ) -> MetaResult<AlterInPlaceRebuiltConsumer> {
        let catalog = &self.metadata_manager.catalog_controller;
        let fragments = |ids: &[u32]| ids.iter().copied().map(FragmentId::from).collect();
        let consumer = FragmentId::from(rebuilt.fragment_id);
        let downstream_relations = catalog
            .get_fragment_downstream_relations(vec![consumer])
            .await?
            .remove(&consumer)
            .unwrap_or_default();
        let mut upstream_relations = vec![];
        for (upstream, relations) in catalog
            .get_fragment_downstream_relations(fragments(&rebuilt.upstream_fragments))
            .await?
        {
            upstream_relations.extend(
                relations
                    .into_iter()
                    .filter(|r| r.downstream_fragment_id == consumer)
                    .map(|r| (upstream, r)),
            );
        }
        let mut found: Vec<u32> = upstream_relations
            .iter()
            .map(|(u, _)| u.as_raw_id())
            .collect();
        found.sort_unstable();
        found.dedup();
        if found != rebuilt.upstream_fragments {
            return Err(refused(format!(
                "the edges into fragment {consumer} come from {found:?}, expected {:?}",
                rebuilt.upstream_fragments
            )));
        }
        Ok(AlterInPlaceRebuiltConsumer {
            node: rebuilt.node.clone(),
            fragment_type_mask: FragmentTypeMask::from(rebuilt.fragment_type_mask),
            state_table_ids: rebuilt
                .state_table_ids
                .iter()
                .copied()
                .map(TableId::from)
                .collect(),
            upstream_relations,
            downstream_relations,
        })
    }

    /// Switches the materialized view `view` (its new catalog, as planned for the new
    /// definition) to its shadow job `shadow_job_id`, built by the frontend from
    /// `fragment_graph`. Refused, with nothing changed, when the switch-over cannot be done
    /// safely. Without shadow job, only the definition changes.
    ///
    /// Whenever the switch-over fails and leaves the view unchanged, the shadow job is dropped
    /// here, whether the statement is still waiting or was cancelled: a failed alteration
    /// leaves no shadow behind that would block the next one. A shadow rolled back by a
    /// recovery is dropped by the recovery itself.
    pub(crate) async fn alter_materialized_view_in_place(
        &self,
        view: PbTable,
        fragment_graph: StreamFragmentGraphProto,
        shadow_job_id: Option<JobId>,
        dependencies: HashSet<ObjectId>,
        test_failure: String,
        skip_cleanup: bool,
        bound_catalog: Option<PbBoundCatalogSnapshot>,
    ) -> MetaResult<NotificationVersion> {
        let test_failure = TestFailure::parse(&test_failure)?;
        let Some(shadow_job_id) = shadow_job_id else {
            return self
                .alter_materialized_view_definition_in_place(
                    view,
                    fragment_graph,
                    dependencies,
                    bound_catalog,
                )
                .await;
        };
        let view_job_id = view.id.as_job_id();
        match Box::pin(self.switch_materialized_view_in_place(
            view,
            fragment_graph,
            shadow_job_id,
            dependencies,
            test_failure,
            skip_cleanup,
            bound_catalog,
        ))
        .await
        {
            Ok(version) => Ok(version),
            Err(e) => Err(self
                .drop_alter_in_place_shadow_after_failure(view_job_id, shadow_job_id, e)
                .await),
        }
    }

    /// Drops the shadow job of a failed switch-over, and says so in the error. The shadow is
    /// only dropped if it is the shadow of the view, created, and not in the middle of a
    /// switch-over that the next recovery resolves.
    async fn drop_alter_in_place_shadow_after_failure(
        &self,
        view_job_id: JobId,
        shadow_job_id: JobId,
        error: MetaError,
    ) -> MetaError {
        let catalog = &self.metadata_manager.catalog_controller;
        let annotate = |detail: String| {
            MetaError::invalid_parameter(format!("{}\n{detail}", error.as_report()))
        };
        let Ok(shadow) = catalog
            .get_table_by_id(shadow_job_id.as_mv_table_id())
            .await
        else {
            return annotate("No shadow of the in-place alteration is left.".to_owned());
        };
        // A materialized view, or a sink that reads an altered simple view.
        let (kind, name, schema_id, database_id) =
            if let Ok(view) = catalog.get_table_by_id(view_job_id.as_mv_table_id()).await {
                ("view", view.name, view.schema_id, view.database_id)
            } else if let Ok(Some(sink)) = catalog.get_sink_by_id(view_job_id.as_sink_id()).await {
                ("sink", sink.name, sink.schema_id, sink.database_id)
            } else {
                return error;
            };
        if shadow.name != format!("{name}{SHADOW_NAME_SUFFIX}")
            || shadow.schema_id != schema_id
            || shadow.database_id != database_id
        {
            // Not the shadow of this view: never touched.
            return error;
        }
        match catalog.list_alter_in_place_switches(None).await {
            Ok(switches) if !switches.iter().any(|s| s.shadow_job_id == shadow_job_id) => {}
            // The next recovery finishes or undoes the switch-over.
            _ => return error,
        }
        match catalog.get_streaming_job_status(shadow_job_id).await {
            Ok(JobStatus::Created) => {}
            _ => return error,
        }
        match self
            .drop_object(
                ObjectType::Table,
                shadow_job_id.as_object_id(),
                DropMode::Restrict,
            )
            .await
        {
            Ok(_) => {
                tracing::info!(
                    shadow = %shadow.name,
                    "dropped the shadow of a failed in-place alteration"
                );
                annotate(format!(
                    "The shadow \"{}\" was dropped; the {kind} \"{name}\" is unchanged.",
                    shadow.name
                ))
            }
            Err(drop_err) => {
                tracing::warn!(
                    error = %drop_err.as_report(),
                    shadow = %shadow.name,
                    "failed to drop the shadow of a failed in-place alteration"
                );
                annotate(format!(
                    "The shadow \"{}\" could not be dropped ({}): drop it with DROP \
                     MATERIALIZED VIEW.",
                    shadow.name,
                    drop_err.as_report()
                ))
            }
        }
    }

    /// The switch-over itself: plans it under the reschedule lock, persists its intent, runs
    /// the two barriers and commits the catalog.
    async fn switch_materialized_view_in_place(
        &self,
        view: PbTable,
        fragment_graph: StreamFragmentGraphProto,
        shadow_job_id: JobId,
        dependencies: HashSet<ObjectId>,
        test_failure: TestFailure,
        skip_cleanup: bool,
        bound_catalog: Option<PbBoundCatalogSnapshot>,
    ) -> MetaResult<NotificationVersion> {
        let catalog = &self.metadata_manager.catalog_controller;
        let view_job_id = view.id.as_job_id();
        test_pause_at("alter_in_place_before_switch").await;
        // No reschedule may change the actors between the planning and the barriers.
        let _reschedule_guard = self.stream_manager.reschedule_lock_write_guard().await;
        let _fragment_nodes_guard = lock_fragment_nodes_for_switch().await;
        // The new definition, and the shadow built from it, were planned against the catalog of
        // the frontend. The creation of the shadow checked it; checked again here, before the
        // intent, for what changed while the shadow was built. The lock held until the catalog
        // commit keeps it so (see `check_alteration_bound_catalogs`).
        catalog
            .check_alteration_bound_catalogs(&[(
                view.name.as_str(),
                &dependencies,
                bound_catalog.as_ref(),
            )])
            .await?;
        let computed = self
            .compute_alter_in_place_switch(view, false, fragment_graph, Some(shadow_job_id))
            .await?;
        let planned = self
            .plan_alter_in_place_switch(
                computed,
                shadow_job_id,
                dependencies,
                test_failure,
                &HashSet::new(),
            )
            .await?;
        let database_id = catalog.get_object_database_id(view_job_id).await?;
        let version = self
            .run_alter_in_place_switches(database_id, vec![planned], test_failure)
            .await?;
        if !skip_cleanup {
            self.clean_up_after_alter_in_place(database_id, &[view_job_id])
                .await;
        }
        Ok(version)
    }

    /// Runs the planned switch-overs of one statement, all in the database `database_id`: persists
    /// their intents in one transaction, runs the two barriers, which carry all of them, and
    /// commits the catalog of all of them in one transaction. The caller holds the reschedule
    /// lock since before the planning.
    pub(super) async fn run_alter_in_place_switches(
        &self,
        database_id: DatabaseId,
        mut planned: Vec<PlannedSwitch>,
        test_failure: TestFailure,
    ) -> MetaResult<NotificationVersion> {
        let catalog = &self.metadata_manager.catalog_controller;
        // A recovery resolves them together.
        if planned.len() > 1 {
            let shadow_jobs: Vec<JobId> = planned.iter().map(|p| p.switch.shadow_job_id).collect();
            for p in &mut planned {
                p.catalog_switch.statement_shadow_jobs = shadow_jobs.clone();
            }
        }
        let switches: Vec<SwitchInRun> = planned
            .iter()
            .map(|p| SwitchInRun {
                view_job_id: p.switch.view_job_id,
                shadow_job_id: p.switch.shadow_job_id,
                staging_fragment: p.catalog_switch.staging_fragment(),
                producer_fragment: p.catalog_switch.producer_fragment(),
            })
            .collect();
        let intents: Vec<(JobId, FragmentId)> = switches
            .iter()
            .map(|s| (s.shadow_job_id, s.staging_fragment))
            .collect();
        catalog
            .begin_alter_in_place_switches(planned.iter().map(|p| &p.catalog_switch))
            .await?;
        test_pause_at("alter_in_place_before_install").await;
        match test_failure {
            TestFailure::HangBeforeInstall => {
                tracing::warn!("simulated hang before the install barrier of a switch-over");
                return std::future::pending().await;
            }
            TestFailure::MissingStagingBeforeInstall => {
                tracing::warn!(
                    "simulated crash before the install barrier of a switch-over, with the \
                     staging table missing from Hummock for the recovery"
                );
                test_hide_staging_table(switches[0].shadow_job_id);
                return self.alter_in_place_switches_outcome(&switches, true).await;
            }
            TestFailure::BeforeInstall => {
                tracing::warn!("simulated crash before the install barrier of a switch-over");
                return self.alter_in_place_switches_outcome(&switches, true).await;
            }
            TestFailure::DelayBeforeInstall => {
                tracing::warn!("simulated delay before the install barrier of a switch-over");
                tokio::time::sleep(TestFailure::DELAY).await;
            }
            _ => {}
        }

        let plans: Vec<_> = planned.into_iter().map(|p| p.switch).collect();
        let result = self
            .stream_manager
            .barrier_scheduler
            .run_multiple_commands_reporting_injection(
                database_id,
                vec![
                    Command::AlterInPlaceSwitch(AlterInPlaceSwitchStep::Install(plans.clone())),
                    Command::AlterInPlaceSwitch(AlterInPlaceSwitchStep::Finish(plans)),
                ],
            )
            .await;
        match result {
            // No barrier ran and none will: roll back at once.
            Err((false, e)) => {
                if catalog.abort_alter_in_place_switches(&intents).await? {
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
            // Both barriers are committed: commit the catalog.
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
                match commit_alter_in_place_switches(
                    catalog,
                    &self.stream_manager.hummock_manager,
                    &intents,
                )
                .await
                {
                    Ok(Some(version)) => Ok(version),
                    // Already rolled forward by a recovery.
                    Ok(None) => self.alter_in_place_switches_outcome(&switches, false).await,
                    // The running graph has the new shape but the catalog the old one: only a
                    // recovery can bring them together, and it rolls forward.
                    Err(e) => {
                        tracing::warn!(
                            error = %e.as_report(),
                            "failed to commit the catalog of a switch-over, recovering"
                        );
                        self.alter_in_place_switches_outcome(&switches, true).await
                    }
                }
            }
        }
    }

    /// The outcome of the switch-overs of one statement resolved by a recovery, which rolls all
    /// of them forward or all of them back (see
    /// `CatalogController::resolve_alter_in_place_switches`); `recover` asks for a recovery at
    /// once.
    async fn alter_in_place_switches_outcome(
        &self,
        switches: &[SwitchInRun],
        recover: bool,
    ) -> MetaResult<NotificationVersion> {
        let mut forward = None;
        let mut back = None;
        for (i, s) in switches.iter().enumerate() {
            match self
                .alter_in_place_switch_outcome(
                    s.view_job_id,
                    s.shadow_job_id,
                    s.staging_fragment,
                    s.producer_fragment,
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

    /// Computes the impact plan of the switch-over of the materialized view `view` (its new
    /// catalog, as planned for the new definition) again, on the fragments in place, to its
    /// shadow job `shadow_job_id`, built by the frontend from `fragment_graph`. Without shadow
    /// job (dry run), against the shadow job as it would be deployed. The caller holds the
    /// reschedule lock.
    pub(super) async fn compute_alter_in_place_switch(
        &self,
        view: PbTable,
        is_sink: bool,
        fragment_graph: StreamFragmentGraphProto,
        shadow_job_id: Option<JobId>,
    ) -> MetaResult<ComputedSwitch> {
        let catalog = &self.metadata_manager.catalog_controller;
        let view_job_id = view.id.as_job_id();
        let mut view_in_place = if is_sink {
            let sink = catalog
                .get_sink_by_id(view_job_id.as_sink_id())
                .await?
                .ok_or_else(|| MetaError::catalog_id_not_found("sink", view_job_id))?;
            PbTable {
                id: view.id,
                name: sink.name,
                schema_id: sink.schema_id,
                database_id: sink.database_id,
                owner: sink.owner,
                definition: sink.definition,
                ..Default::default()
            }
        } else {
            catalog.get_table_by_id(view.id).await?
        };
        catalog
            .check_alteration_row_formats(&view_in_place.name, &fragment_graph)
            .await?;
        let Some(shadow_job_id) = shadow_job_id else {
            if catalog.get_streaming_job_status(view_job_id).await? != JobStatus::Created {
                return Err(refused(format!("job {view_job_id} is not created")));
            }
            let view_info = self.alter_in_place_fragment_info(view_job_id).await?;
            let options = ShadowOptions {
                job_table: &view,
                name: format!("{}{SHADOW_NAME_SUFFIX}", view_in_place.name),
                definition: String::new(),
                vnode_count: job_vnode_count(&view_info, fragment_graph.max_parallelism),
            };
            let plan = AlterPlanDiff::check_switch(&view_info, fragment_graph, &options)
                .map_err(refused)?;
            if is_sink {
                view_in_place.fragment_id = self
                    .check_alter_in_place_direct_sink(&view_info, &plan)
                    .await?;
            }
            return Ok(ComputedSwitch {
                view,
                view_in_place,
                view_info,
                plan,
                is_sink,
            });
        };

        // The view and the shadow job, as the meta service sees them.
        let shadow_table = catalog
            .get_table_by_id(shadow_job_id.as_mv_table_id())
            .await?;
        if shadow_table.name != format!("{}{SHADOW_NAME_SUFFIX}", view_in_place.name)
            || shadow_table.schema_id != view_in_place.schema_id
            || shadow_table.database_id != view_in_place.database_id
        {
            return Err(refused(format!(
                "\"{}\" is not the shadow of \"{}\"",
                shadow_table.name, view_in_place.name
            )));
        }
        for job_id in [view_job_id, shadow_job_id] {
            if catalog.get_streaming_job_status(job_id).await? != JobStatus::Created {
                return Err(refused(format!("job {job_id} is not created")));
            }
        }
        // The shadow job disappears with the switch-over, or with a rollback.
        if catalog
            .alter_in_place_has_dependents(shadow_job_id.as_object_id())
            .await?
        {
            return Err(refused(format!(
                "other objects depend on the shadow \"{}\"",
                shadow_table.name
            )));
        }
        let view_info = self.alter_in_place_fragment_info(view_job_id).await?;
        let shadow_info = self.alter_in_place_fragment_info(shadow_job_id).await?;

        // The impact plan, computed again on the fragments in place.
        let options = ShadowOptions {
            job_table: &view,
            name: shadow_table.name.clone(),
            definition: shadow_table.definition.clone(),
            vnode_count: job_vnode_count(&view_info, fragment_graph.max_parallelism),
        };
        let plan = AlterPlanDiff::plan_switch(&view_info, &shadow_info, fragment_graph, &options)
            .map_err(refused)?;
        tracing::info!(
            view = %view_in_place.name,
            "switch-over of an in-place alteration:\n{}",
            plan.explain_lines().join("\n")
        );
        if is_sink {
            view_in_place.fragment_id = self
                .check_alter_in_place_direct_sink(&view_info, &plan)
                .await?;
        }
        Ok(ComputedSwitch {
            view,
            view_in_place,
            view_info,
            plan,
            is_sink,
        })
    }

    /// Checks of the switch-over `plan` of a sink that reads an altered view directly, whose
    /// fragments in place are `sink_info`, besides those of any switch-over. Returns the fragment
    /// of the sink operator, which must stay in place, like the fragment of the table of a
    /// materialized view.
    async fn check_alter_in_place_direct_sink(
        &self,
        sink_info: &TableFragmentInfo,
        plan: &SwitchPlan,
    ) -> MetaResult<FragmentId> {
        if let Some(reason) = direct_sink_refusal(sink_info) {
            return Err(refused(reason));
        }
        // A recovery reads in these tables whether the switch epoch is committed
        // (`alter_in_place_switch_epochs`).
        if plan.adopted_state_table_ids.is_empty() {
            return Err(refused(
                "no recomputed fragment has a state table, which a recovery needs to know whether \
                 the switch-over is committed",
            ));
        }
        for cut in &plan.cuts {
            if cut.recomputes_upstream_table() {
                let table = self
                    .metadata_manager
                    .catalog_controller
                    .get_table_by_id(TableId::from(cut.stored_copy_table_id))
                    .await?;
                if table_forgets_rows(&table) {
                    return Err(refused(format!(
                        "the table \"{}\" forgets rows by TTL or watermark: what the sink \
                         received cannot be computed again",
                        table.name
                    )));
                }
            }
        }
        let mut fragment_id = None;
        for fragment in &sink_info.fragments {
            if let Some(node) = fragment.actors.first().and_then(|a| a.node.as_ref()) {
                visit_stream_node_body(node, |body| {
                    if matches!(body, PbNodeBody::Sink(_)) {
                        fragment_id = Some(fragment.id);
                    }
                });
            }
        }
        fragment_id.ok_or_else(|| refused("the job has no sink operator"))
    }

    /// Plans the switch-over `computed` to the shadow job in place `shadow_job_id`, once the
    /// fragments that receive the diff are checked. `elsewhere`: see
    /// [`Self::check_alter_in_place_switch_targets`]. Refused, with nothing changed, when the
    /// switch-over cannot be done safely. The caller holds the reschedule lock.
    pub(super) async fn plan_alter_in_place_switch(
        &self,
        computed: ComputedSwitch,
        shadow_job_id: JobId,
        dependencies: HashSet<ObjectId>,
        test_failure: TestFailure,
        elsewhere: &HashSet<FragmentId>,
    ) -> MetaResult<PlannedSwitch> {
        let ComputedSwitch {
            view,
            view_in_place,
            view_info,
            plan,
            is_sink,
        } = computed;
        let view_job_id = view.id.as_job_id();
        let held_sinks = self
            .check_alter_in_place_switch_targets(&plan, &view_in_place, elsewhere)
            .await?;
        if !held_sinks.is_empty() {
            tracing::info!(
                view = %view_in_place.name,
                ?held_sinks,
                "decoupled sinks downstream hold the switch epoch until its commit"
            );
        }

        let ctx = view_info
            .ctx
            .as_ref()
            .map(StreamContext::from_protobuf)
            .unwrap_or_default();
        let fragment = |id: u32| FragmentId::from(id);
        let fragments = |ids: &[u32]| ids.iter().copied().map(FragmentId::from).collect();

        // One reconcile fragment per high cut. A rebuilt consumer keeps its edges with the kept
        // fragments around it.
        let mut cuts = Vec::with_capacity(plan.cuts.len());
        let mut catalog_cuts = Vec::with_capacity(plan.cuts.len());
        for cut in &plan.cuts {
            let reconcile_fragment = FragmentId::from(
                self.env
                    .id_gen_manager()
                    .generate::<{ IdCategory::Fragment }>() as u32,
            );
            let rebuilt_consumer = match &cut.rebuilt_consumer {
                Some(rebuilt) => Some(self.alter_in_place_rebuilt_consumer(rebuilt).await?),
                None => None,
            };
            cuts.push(AlterInPlaceCutSwitch {
                staging_fragment: fragment(cut.staging_fragment),
                producer_fragment: fragment(cut.producer_fragment),
                consumer_fragment: fragment(cut.consumer_fragment),
                old_producer_fragment: cut.old_producer_fragment.map(fragment),
                rebuilt_consumer,
                reconcile_fragment,
                reconcile_node: cut.reconcile_node.clone(),
                staging_strategy: cut.staging_strategy.clone(),
                high_cut_strategy: cut.high_cut_strategy.clone(),
            });
            catalog_cuts.push(AlterInPlaceCatalogCut {
                staging_fragment: fragment(cut.staging_fragment),
                producer_fragment: fragment(cut.producer_fragment),
                consumer_fragment: fragment(cut.consumer_fragment),
                old_producer_fragment: cut.old_producer_fragment.map(fragment),
                rebuilt_consumer: cut.rebuilt_consumer.as_ref().map(|rebuilt| {
                    (
                        rebuilt.node.clone(),
                        rebuilt
                            .state_table_ids
                            .iter()
                            .copied()
                            .map(TableId::from)
                            .collect(),
                        rebuilt.fragment_type_mask as i32,
                        fragments(&rebuilt.removed_upstream_fragments),
                    )
                }),
                high_cut_strategy: cut.high_cut_strategy.clone(),
            });
        }
        let switch = AlterInPlaceSwitchPlan {
            view_job_id,
            shadow_job_id,
            replaced_fragments: fragments(&plan.replaced_fragments),
            adopted_fragments: fragments(&plan.adopted_fragments),
            cuts,
            ctx,
            fail_finish_for_test: test_failure == TestFailure::BetweenBarriers,
            held_sinks,
        };

        // The catalog commit, persisted as an intent before the first barrier.
        let catalog_switch = AlterInPlaceCatalogSwitch {
            view_job_id,
            shadow_job_id,
            // The definition of a sink names the view: it does not change.
            definition: if is_sink {
                view_in_place.definition.clone()
            } else {
                view.definition.clone()
            },
            dependencies,
            adopted_fragments: fragments(&plan.adopted_fragments),
            adopted_table_ids: plan
                .adopted_state_table_ids
                .iter()
                .copied()
                .map(TableId::from)
                .collect(),
            replaced_fragments: fragments(&plan.replaced_fragments),
            dropped_table_ids: plan
                .dropped_state_table_ids
                .iter()
                .copied()
                .map(TableId::from)
                .collect(),
            cuts: catalog_cuts,
            view_updates: vec![],
            statement_shadow_jobs: vec![],
        };
        Ok(PlannedSwitch {
            switch,
            catalog_switch,
        })
    }

    /// The outcome of a switch-over resolved by a recovery: success if it was rolled forward
    /// (the view adopted the producer of the first high cut), an error if it was rolled back. Waits for the recovery to
    /// remove the intent; `recover` asks for a recovery at once, otherwise one is only asked for
    /// if the intent is still there after [`RECOVERY_WAIT`].
    pub(super) async fn alter_in_place_switch_outcome(
        &self,
        view_job_id: JobId,
        shadow_job_id: JobId,
        staging_fragment: FragmentId,
        producer_fragment: FragmentId,
        recover: bool,
    ) -> MetaResult<NotificationVersion> {
        let catalog = &self.metadata_manager.catalog_controller;
        let in_progress = || async {
            MetaResult::Ok(
                catalog
                    .list_alter_in_place_switches(None)
                    .await?
                    .iter()
                    .any(|s| {
                        s.shadow_job_id == shadow_job_id && s.staging_fragment == staging_fragment
                    }),
            )
        };
        if recover {
            self.barrier_manager.adhoc_recovery().await?;
        } else {
            let deadline = tokio::time::Instant::now() + RECOVERY_WAIT;
            while in_progress().await? && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            if in_progress().await? {
                self.barrier_manager.adhoc_recovery().await?;
            }
        }
        if in_progress().await? {
            return Err(MetaError::from(anyhow::anyhow!(
                "the switch-over of the in-place alteration is still in progress after a \
                 recovery: the next recovery will finish or undo it"
            )));
        }
        // The intent is resolved at the start of the recovery: let it finish, so that the
        // statement that follows (dropping the shadow after a rollback) finds a running cluster.
        let deadline = tokio::time::Instant::now() + RECOVERY_WAIT;
        while self.barrier_manager.check_status_running().is_err()
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        // Rolled forward: the view adopted the producer of the high cut. Rolled back: the
        // producer still belongs to the shadow job, or is gone with it (a recovery that rolls
        // back drops the shadow job).
        let rolled_forward = catalog
            .alter_in_place_fragment_job(producer_fragment)
            .await?
            == Some(view_job_id);
        if !rolled_forward {
            Err(refused(
                "the switch-over was interrupted by a failure and rolled back by the recovery",
            ))
        } else {
            tracing::info!("the switch-over of an in-place alteration was rolled forward");
            catalog.alter_in_place_notify_view(view_job_id).await
        }
    }
}
