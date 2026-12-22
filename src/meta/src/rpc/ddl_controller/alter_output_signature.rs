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

//! Fork: in-place `ALTER MATERIALIZED VIEW ... AS` whose output signature changes (section 8
//! of `docs/fork/alter-view-in-place.md`): the view is replaced by a complete new materialized
//! view built by the frontend, which takes its name and gets a new identifier.
//!
//! The replacement is one catalog transaction
//! ([`CatalogController::commit_alter_in_place_replacement`]); the replaced jobs are stopped
//! afterwards, as for a `DROP`. Crash safety: before the commit nothing changed; after it, the
//! recovery loads the new catalog, in which the replaced jobs no longer exist, and the purge of
//! the global recovery unregisters their state tables.
//!
//! Shadows of a failed replacement: the new view takes the identifier of its shadow, so a
//! shadow must never be dropped by identifier once the replacement may have been committed. The
//! meta service drops the shadow itself after a failure before the commit, and the frontend asks
//! it to drop the shadow after any failure it sees (`drop_shadow`): the shadow is then dropped
//! only if it still has the name of a shadow, under the lock that the replacement holds until it
//! returns. A frontend that lost its connection, whose catalog may lag behind, never drops the
//! new view.
//!
//! [`CatalogController::commit_alter_in_place_replacement`]: crate::controller::catalog::CatalogController::commit_alter_in_place_replacement

use std::collections::HashMap;
use std::time::Duration;

use risingwave_common::id::JobId;
use risingwave_common::util::alter_plan_diff::{downstream_refusal, plan_rewire, rewire_refusal};
use risingwave_common::util::stream_graph_visitor::visit_stream_node;
use risingwave_meta_model::object::ObjectType;
use risingwave_meta_model::{JobStatus, ObjectId};
use risingwave_pb::catalog::PbTable;
use risingwave_pb::catalog::table::PbTableType;
use risingwave_pb::ddl_service::PbBoundCatalogSnapshot;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_pb::stream_plan::{PbAlterInPlaceViewColumns, PbDispatchStrategy, PbDispatcherType};
use thiserror_ext::AsReport;

use super::alter_in_place::{RECOVERY_WAIT, TestFailure};
use super::{DdlController, DropMode};
use crate::barrier::{
    AlterInPlaceRewireCut, AlterInPlaceRewirePlan, AlterInPlaceSwitchStep, Command,
};
use crate::controller::alter_in_place::{SHADOW_NAME_SUFFIX, test_pause_at};
use crate::controller::alter_output_signature::{
    ReplacementIntent, ReplacementRelease, ReplacementRewire,
};
use crate::controller::id::IdCategory;
use crate::manager::NotificationVersion;
use crate::model::FragmentId;
use crate::stream::SourceChange;
use crate::{MetaError, MetaResult};

/// What the cleanup of the shadow of a failed replacement found and did.
enum ShadowCleanup {
    /// The shadow was dropped, with the objects that depend on it (the shadows of the indexes).
    Dropped(NotificationVersion),
    /// No shadow: dropped already, or never created.
    Gone,
    /// The object no longer has the name of a shadow: the replacement was committed and it is
    /// the materialized view now, under this name.
    Committed(String),
    /// Not the shadow of the view: never touched.
    NotShadow(String),
    /// The drop failed.
    Failed(String, MetaError),
    /// A rewiring of the replacement is in progress: the next recovery finishes or undoes it,
    /// and drops the shadows if it undoes it.
    Pending,
}

impl DdlController {
    /// Replaces the materialized view `view` (its catalog in place), the materialized views
    /// downstream of it and their indexes by their shadows (`replacements`, the view first),
    /// built by the frontend with the new definitions. The simple views of `views` get their new
    /// columns in the same transaction.
    /// Refused, with nothing changed, when the catalog is not as planned; the shadows are then
    /// dropped here, whether the statement still waits or not.
    pub(crate) async fn alter_materialized_view_by_replacement(
        &self,
        view: PbTable,
        replacements: Vec<(ObjectId, ObjectId)>,
        bound_catalogs: HashMap<ObjectId, PbBoundCatalogSnapshot>,
        rewired_jobs: Vec<JobId>,
        views: Vec<PbAlterInPlaceViewColumns>,
        test_failure: String,
    ) -> MetaResult<NotificationVersion> {
        let test_failure = TestFailure::parse(&test_failure)?;
        let view_id = view.id.as_object_id();
        let Some(&(first_old, shadow_id)) = replacements.first() else {
            return Err(MetaError::invalid_parameter("nothing to replace"));
        };
        if first_old != view_id {
            return Err(MetaError::invalid_parameter(
                "the first replacement must be the one of the view",
            ));
        }
        let lock = self
            .metadata_manager
            .catalog_controller
            .alter_in_place_replacement_lock
            .clone();
        let _replacement_guard = lock.lock().await;
        let replacements_for_cleanup = replacements.clone();
        let replaced = if rewired_jobs.is_empty() {
            Box::pin(self.replace_materialized_view(
                view,
                replacements,
                bound_catalogs,
                views,
                test_failure,
            ))
            .await
        } else {
            Box::pin(self.replace_materialized_view_with_rewires(
                view,
                replacements,
                bound_catalogs,
                rewired_jobs,
                views,
                test_failure,
            ))
            .await
        };
        match replaced {
            Ok(version) => Ok(version),
            Err((error, true)) => Err(error),
            Err((error, false)) => {
                // Nothing was committed: the shadows are useless. The shadows of the views
                // downstream read the new view and go with it in the cascade; the others are
                // dropped after it, only those that still exist and are shadows of their view
                // (the pairs of indexes are not materialized views and are left out).
                for &(old, new) in std::iter::once(&(view_id, shadow_id))
                    .chain(replacements_for_cleanup.iter().skip(1))
                {
                    match self.drop_replacement_shadow(old, new).await {
                        ShadowCleanup::Dropped(_) => tracing::info!(
                            shadow = %new,
                            "dropped the shadow of a refused replacement"
                        ),
                        ShadowCleanup::Failed(name, e) => tracing::warn!(
                            error = %e.as_report(),
                            shadow = %name,
                            "failed to drop the shadow of a refused replacement"
                        ),
                        ShadowCleanup::Gone
                        | ShadowCleanup::Committed(_)
                        | ShadowCleanup::NotShadow(_)
                        | ShadowCleanup::Pending => {}
                    }
                }
                Err(error)
            }
        }
    }

    /// The cleanup that the frontend asks for after any failure of a replacement, including a
    /// lost connection: drops the shadow `shadow_id` of the view `view_id` and the objects that
    /// depend on it, only if it is still the shadow of the view. Serialized with the
    /// replacements, so that it never drops a shadow that a replacement is committing. Returns
    /// an error that says what was found when nothing was dropped.
    pub(crate) async fn drop_alter_in_place_replacement_shadow(
        &self,
        view_id: ObjectId,
        shadow_id: ObjectId,
    ) -> MetaResult<NotificationVersion> {
        let lock = self
            .metadata_manager
            .catalog_controller
            .alter_in_place_replacement_lock
            .clone();
        let _replacement_guard = lock.lock().await;
        match self.drop_replacement_shadow(view_id, shadow_id).await {
            ShadowCleanup::Dropped(version) => Ok(version),
            ShadowCleanup::Gone => Err(MetaError::invalid_parameter(
                "No shadow of the in-place alteration is left.",
            )),
            ShadowCleanup::Committed(name) => Err(MetaError::invalid_parameter(format!(
                "The replacement was committed: \"{name}\" has the new definition, and nothing \
                 was dropped."
            ))),
            ShadowCleanup::NotShadow(name) => Err(MetaError::invalid_parameter(format!(
                "\"{name}\" is not the shadow of the view: it was not dropped."
            ))),
            ShadowCleanup::Failed(name, e) => Err(MetaError::invalid_parameter(format!(
                "The shadow \"{name}\" could not be dropped ({}): drop it with DROP \
                 MATERIALIZED VIEW.",
                e.as_report()
            ))),
            ShadowCleanup::Pending => Err(MetaError::invalid_parameter(
                "The rewiring of the replacement is still in progress: the next recovery \
                 finishes it or undoes it, and then drops the shadows.",
            )),
        }
    }

    /// Drops the shadow `shadow_id` of the view `view_id`, with what depends on it, if it is
    /// still the shadow of the view. Call it with the replacement lock held.
    async fn drop_replacement_shadow(
        &self,
        view_id: ObjectId,
        shadow_id: ObjectId,
    ) -> ShadowCleanup {
        let catalog = &self.metadata_manager.catalog_controller;
        // A rewiring in progress is resolved by the next recovery, which needs the shadows.
        match catalog.list_alter_in_place_replacements(None).await {
            Ok(intents) if !intents.iter().any(|i| i.view_id() == view_id) => {}
            Ok(_) => return ShadowCleanup::Pending,
            Err(e) => return ShadowCleanup::Failed(format!("{shadow_id}"), e),
        }
        let Ok(shadow) = catalog.get_table_by_id(shadow_id.as_table_id()).await else {
            return ShadowCleanup::Gone;
        };
        // Only the shadow of a materialized view is dropped here; the shadows of its indexes
        // depend on it and go with it.
        if shadow.table_type() != PbTableType::MaterializedView {
            return ShadowCleanup::NotShadow(shadow.name);
        }
        if !shadow.name.ends_with(SHADOW_NAME_SUFFIX) {
            return ShadowCleanup::Committed(shadow.name);
        }
        match catalog.get_table_by_id(view_id.as_table_id()).await {
            Ok(view)
                if format!("{}{SHADOW_NAME_SUFFIX}", view.name) == shadow.name
                    && view.schema_id == shadow.schema_id
                    && view.database_id == shadow.database_id => {}
            _ => return ShadowCleanup::NotShadow(shadow.name),
        }
        match self
            .drop_object(ObjectType::Table, shadow_id, DropMode::Cascade)
            .await
        {
            Ok(version) => ShadowCleanup::Dropped(version),
            Err(e) => ShadowCleanup::Failed(shadow.name, e),
        }
    }

    /// The replacement itself. An error says whether the catalog was committed.
    async fn replace_materialized_view(
        &self,
        view: PbTable,
        replacements: Vec<(ObjectId, ObjectId)>,
        bound_catalogs: HashMap<ObjectId, PbBoundCatalogSnapshot>,
        views: Vec<PbAlterInPlaceViewColumns>,
        test_failure: TestFailure,
    ) -> Result<NotificationVersion, (MetaError, bool)> {
        if matches!(
            test_failure,
            TestFailure::BeforeCatalogCommit | TestFailure::BeforeInstall
        ) {
            tracing::warn!("simulated crash before the catalog commit of a replacement");
            return Err((
                MetaError::invalid_parameter(
                    "cannot replace the materialized view by its new definition: simulated \
                     crash before the catalog commit",
                ),
                false,
            ));
        }
        test_pause_at("alter_in_place_before_catalog_commit").await;
        // As for a `DROP`: no reschedule nor source tick may race with the deleted fragments.
        let reschedule_guard = self.stream_manager.reschedule_lock_write_guard().await;
        let source_tick_pause_guard = self.source_manager.pause_tick().await;

        let (release, version) = self
            .metadata_manager
            .catalog_controller
            .commit_alter_in_place_replacement(
                &replacements,
                &bound_catalogs,
                &views,
                (test_failure == TestFailure::ErrorAfterCatalogCommit)
                    .then_some(TestFailure::NOTIFICATION_DELAY),
            )
            .await
            .map_err(|e| (e, false))?;
        tracing::info!(
            view = %view.name,
            jobs = ?release.job_ids,
            "materialized view replaced by its new definition (output signature changed)"
        );
        self.release_replaced_jobs(
            release,
            test_failure,
            reschedule_guard,
            source_tick_pause_guard,
        )
        .await?;
        Ok(version)
    }

    /// The replacement of `view` when compatible consumers (`rewired_jobs`) are rewired onto the
    /// new view instead of being rebuilt (section 7.2 of the design). Under the reschedule lock:
    /// the whole catalog commit is checked, its rewirings planned against the fragments in place,
    /// and persisted as an intent; then the install barrier stops the replaced jobs and puts a
    /// reconcile fragment before each rewired consumer, the finish barrier connects the new view
    /// to it, and the catalog is committed from the intent. A failure after the intent goes
    /// through a recovery, which rolls the replacement forward or back from the epochs committed
    /// in Hummock. An error says whether the catalog may have been committed (then the shadows
    /// must not be dropped).
    async fn replace_materialized_view_with_rewires(
        &self,
        view: PbTable,
        replacements: Vec<(ObjectId, ObjectId)>,
        bound_catalogs: HashMap<ObjectId, PbBoundCatalogSnapshot>,
        rewired_jobs: Vec<JobId>,
        views: Vec<PbAlterInPlaceViewColumns>,
        test_failure: TestFailure,
    ) -> Result<NotificationVersion, (MetaError, bool)> {
        let catalog = &self.metadata_manager.catalog_controller;
        let view_id = view.id.as_object_id();
        let new_view_id = replacements[0].1;
        test_pause_at("alter_in_place_before_switch").await;
        let reschedule_guard = self.stream_manager.reschedule_lock_write_guard().await;
        let source_tick_pause_guard = self.source_manager.pause_tick().await;
        let not_committed = |e: MetaError| (e, false);

        let (plan, intent) = self
            .plan_alter_in_place_rewires(&replacements, &rewired_jobs, views, test_failure)
            .await
            .map_err(not_committed)?;
        let database_id = catalog
            .get_object_database_id(view_id)
            .await
            .map_err(not_committed)?;
        catalog
            .begin_alter_in_place_replacement(&intent, &bound_catalogs)
            .await
            .map_err(not_committed)?;
        tracing::info!(
            view = %view.name,
            rewired = ?rewired_jobs,
            replaced = ?plan.dropped_jobs,
            "rewiring the consumers of a replaced materialized view"
        );
        test_pause_at("alter_in_place_before_install").await;
        if matches!(
            test_failure,
            TestFailure::BeforeInstall | TestFailure::HangBeforeInstall
        ) {
            tracing::warn!("simulated crash before the install barrier of a rewiring");
            if test_failure == TestFailure::HangBeforeInstall {
                return std::future::pending().await;
            }
            drop(reschedule_guard);
            drop(source_tick_pause_guard);
            return self.rewire_outcome(view_id, new_view_id, true).await;
        }

        let result = self
            .stream_manager
            .barrier_scheduler
            .run_multiple_commands_reporting_injection(
                database_id,
                vec![
                    Command::AlterInPlaceSwitch(AlterInPlaceSwitchStep::RewireInstall(Box::new(
                        plan.clone(),
                    ))),
                    Command::AlterInPlaceSwitch(AlterInPlaceSwitchStep::RewireFinish(Box::new(
                        plan,
                    ))),
                ],
            )
            .await;
        let release = match result {
            // No barrier ran and none will: roll back at once.
            Err((false, e)) => {
                drop(reschedule_guard);
                drop(source_tick_pause_guard);
                return match catalog.abort_alter_in_place_replacement(view_id).await {
                    Ok(true) => Err((e, false)),
                    Ok(false) => self.rewire_outcome(view_id, new_view_id, false).await,
                    Err(abort) => {
                        tracing::warn!(
                            error = %abort.as_report(),
                            "failed to remove the intent of a refused rewiring"
                        );
                        self.rewire_outcome(view_id, new_view_id, true).await
                    }
                };
            }
            // A barrier failed: the recovery that follows resolves the rewiring.
            Err((true, e)) => {
                tracing::warn!(
                    error = %e.as_report(),
                    "the rewiring of a replacement was interrupted by a failure"
                );
                drop(reschedule_guard);
                drop(source_tick_pause_guard);
                return self.rewire_outcome(view_id, new_view_id, false).await;
            }
            // Both barriers are committed: commit the catalog.
            Ok(()) => {
                test_pause_at("alter_in_place_before_catalog_commit").await;
                match test_failure {
                    TestFailure::BeforeCatalogCommit => {
                        tracing::warn!("simulated crash before the catalog commit of a rewiring");
                        drop(reschedule_guard);
                        drop(source_tick_pause_guard);
                        return self.rewire_outcome(view_id, new_view_id, true).await;
                    }
                    TestFailure::HangBeforeCatalogCommit => {
                        tracing::warn!("simulated hang before the catalog commit of a rewiring");
                        return std::future::pending().await;
                    }
                    _ => {}
                }
                match catalog.finish_alter_in_place_replacement(view_id).await {
                    Ok(Some(release)) => release,
                    Ok(None) => {
                        drop(reschedule_guard);
                        drop(source_tick_pause_guard);
                        return self.rewire_outcome(view_id, new_view_id, false).await;
                    }
                    // The running graph has the new shape but the catalog the old one: only a
                    // recovery can bring them together, and it rolls forward.
                    Err(e) => {
                        tracing::warn!(
                            error = %e.as_report(),
                            "failed to commit the catalog of a rewiring, recovering"
                        );
                        drop(reschedule_guard);
                        drop(source_tick_pause_guard);
                        return self.rewire_outcome(view_id, new_view_id, true).await;
                    }
                }
            }
        };
        let (release, version) = release;
        tracing::info!(
            view = %view.name,
            jobs = ?release.job_ids,
            rewired = ?rewired_jobs,
            "materialized view replaced by its new definition, compatible consumers rewired"
        );
        // The replaced jobs were stopped by the install barrier: this only unregisters their
        // tables and forgets them.
        self.release_replaced_jobs(
            release,
            test_failure,
            reschedule_guard,
            source_tick_pause_guard,
        )
        .await?;
        Ok(version)
    }

    /// After the catalog commit of a replacement: deletes the serving mappings of the replaced
    /// fragments, stops the replaced jobs (as for a `DROP`; a no-op for jobs that a rewiring
    /// stopped already) and unregisters their tables, and applies the test failures that follow
    /// the commit.
    async fn release_replaced_jobs(
        &self,
        release: ReplacementRelease,
        test_failure: TestFailure,
        reschedule_guard: tokio::sync::RwLockWriteGuard<'_, ()>,
        source_tick_pause_guard: tokio::sync::MutexGuard<'_, ()>,
    ) -> Result<(), (MetaError, bool)> {
        let ReplacementRelease {
            database_id,
            job_ids,
            state_table_ids,
            source_fragments,
            fragments,
        } = release;
        test_pause_at("alter_in_place_after_catalog_commit").await;

        self.env
            .notification_manager_ref()
            .notify_serving_fragment_mapping_delete(fragments.iter().map(|id| *id as _).collect());

        if test_failure == TestFailure::AfterCatalogCommit {
            // The replaced jobs are still running but no longer in the catalog: the recovery
            // must not bring them back.
            tracing::warn!("simulated crash after the catalog commit of a replacement");
            drop(reschedule_guard);
            drop(source_tick_pause_guard);
            if let Err(e) = self.barrier_manager.adhoc_recovery().await {
                tracing::warn!(error = %e.as_report(), "simulated recovery failed");
            }
        } else {
            self.stream_manager
                .drop_streaming_jobs(database_id, job_ids, state_table_ids, Default::default())
                .await;
        }
        self.source_manager
            .apply_source_change(SourceChange::DropMv {
                dropped_source_fragments: source_fragments,
            })
            .await;
        if test_failure == TestFailure::ErrorAfterCatalogCommit {
            tracing::warn!("simulated lost connection after the catalog commit of a replacement");
            return Err((
                MetaError::invalid_parameter(
                    "simulated lost connection to the meta service after the catalog commit of \
                     the replacement",
                ),
                true,
            ));
        }
        Ok(())
    }

    /// Plans the rewiring of each fragment of the `rewired_jobs` that scans the altered view
    /// (the old object of the first pair of `replacements`) to the new view, and the catalog
    /// commit persisted as the intent of the replacement. Refused when a consumer cannot be
    /// rewired, or when a fragment that would receive the diff cannot absorb it. The caller
    /// holds the reschedule lock.
    async fn plan_alter_in_place_rewires(
        &self,
        replacements: &[(ObjectId, ObjectId)],
        rewired_jobs: &[JobId],
        views: Vec<PbAlterInPlaceViewColumns>,
        test_failure: TestFailure,
    ) -> MetaResult<(AlterInPlaceRewirePlan, ReplacementIntent)> {
        let catalog = &self.metadata_manager.catalog_controller;
        let rewire_refused = |reason: String| {
            MetaError::invalid_parameter(format!(
                "cannot rewire the consumers of the materialized view onto its new definition: \
                 {reason}"
            ))
        };
        let (view_id, new_view_id) = replacements[0];
        let old_view = catalog.get_table_by_id(view_id.as_table_id()).await?;
        let new_view = catalog.get_table_by_id(new_view_id.as_table_id()).await?;
        let (old_upstream, new_upstream) = (old_view.fragment_id, new_view.fragment_id);
        let old_edges = catalog
            .get_fragment_downstream_relations(vec![old_upstream])
            .await?
            .remove(&old_upstream)
            .unwrap_or_default();
        let dropped_jobs: Vec<JobId> = replacements
            .iter()
            .map(|(old, _)| old.as_job_id())
            .collect();
        let new_view_job = new_view_id.as_job_id();
        let (new_view_fragments, _, _) = catalog.get_job_fragments_by_id(new_view_job).await?;

        let mut cuts = vec![];
        let mut rewires = vec![];
        for &job_id in rewired_jobs {
            if dropped_jobs.contains(&job_id) || job_id == new_view_job {
                return Err(rewire_refused(format!("job {job_id} is also replaced")));
            }
            let (fragments, _, _) = catalog.get_job_fragments_by_id(job_id).await?;
            let mut found = false;
            for (fragment_id, fragment) in &fragments.fragments {
                if let Some(reason) = rewire_refusal(&old_view, &new_view, &fragment.nodes) {
                    return Err(rewire_refused(format!(
                        "fragment {fragment_id} of job {job_id}: {reason}"
                    )));
                }
                let Some(edge) = old_edges
                    .iter()
                    .find(|r| r.downstream_fragment_id == *fragment_id)
                else {
                    continue;
                };
                found = true;
                let old_strategy = PbDispatchStrategy {
                    r#type: PbDispatcherType::from(edge.dispatcher_type) as i32,
                    dist_key_indices: edge.dist_key_indices.clone(),
                    output_mapping: Some(edge.output_mapping.clone()),
                };
                let cut = plan_rewire(
                    &old_view,
                    &new_view,
                    &fragment.nodes,
                    old_upstream.as_raw_id(),
                    new_upstream.as_raw_id(),
                    &old_strategy,
                )
                .map_err(|reason| {
                    rewire_refused(format!("fragment {fragment_id} of job {job_id}: {reason}"))
                })?;
                // Every fragment that receives the diff must absorb it in one epoch, as
                // downstream of a switch-over; the replaced jobs stop before it.
                for downstream in catalog
                    .alter_in_place_downstream_fragments(*fragment_id)
                    .await?
                {
                    if dropped_jobs.contains(&downstream.job_id) {
                        continue;
                    }
                    let place = format!(
                        "fragment {} of job {}, downstream of the rewired job {job_id}",
                        downstream.fragment_id, downstream.job_id
                    );
                    if downstream.through_cross_db {
                        return Err(rewire_refused(format!(
                            "{place}, reads it from another database"
                        )));
                    }
                    if downstream.status != JobStatus::Created {
                        return Err(rewire_refused(format!("{place}, is being created")));
                    }
                    if let Some(reason) = downstream_refusal(&downstream.node) {
                        return Err(rewire_refused(format!("{place}: {reason}")));
                    }
                    let mut has_sink = false;
                    visit_stream_node(&downstream.node, |n| {
                        has_sink |= matches!(n.node_body, Some(PbNodeBody::Sink(_)));
                    });
                    if has_sink {
                        return Err(rewire_refused(format!(
                            "{place}, is a sink: not supported yet"
                        )));
                    }
                }
                let reconcile_fragment = FragmentId::from(
                    self.env
                        .id_gen_manager()
                        .generate::<{ IdCategory::Fragment }>() as u32,
                );
                rewires.push(ReplacementRewire {
                    consumer_job_id: job_id,
                    consumer_fragment: *fragment_id,
                    old_upstream_fragment: old_upstream,
                    new_upstream_fragment: new_upstream,
                    consumer_node: cut.consumer_node.clone(),
                    strategy: cut.strategy.clone(),
                });
                cuts.push(AlterInPlaceRewireCut {
                    consumer_fragment: *fragment_id,
                    old_upstream_fragment: old_upstream,
                    new_upstream_fragment: new_upstream,
                    reconcile_fragment,
                    consumer_node: cut.consumer_node,
                    reconcile_node: cut.reconcile_node,
                    reconcile_input_strategy: cut.reconcile_input_strategy,
                    reconcile_output_strategy: cut.reconcile_output_strategy,
                    strategy: cut.strategy,
                });
            }
            if !found {
                return Err(rewire_refused(format!(
                    "job {job_id} does not read the table fragment of the view"
                )));
            }
        }
        let plan = AlterInPlaceRewirePlan {
            new_view_job_id: new_view_job,
            dropped_jobs,
            cuts,
            ctx: new_view_fragments.ctx.clone(),
            fail_finish_for_test: test_failure == TestFailure::BetweenBarriers,
        };
        let intent = ReplacementIntent {
            replacements: replacements.to_vec(),
            rewires,
            views,
        };
        Ok((plan, intent))
    }

    /// The outcome of a rewiring resolved by a recovery: success if it was rolled forward (the
    /// new view has the name of the view), an error if it was rolled back. Waits for the
    /// recovery to remove the intent; `recover` asks for a recovery at once, otherwise one is only
    /// asked for if the intent is still there after [`RECOVERY_WAIT`]. The error says that the
    /// catalog may be committed while the intent is still there.
    async fn rewire_outcome(
        &self,
        view_id: ObjectId,
        new_view_id: ObjectId,
        recover: bool,
    ) -> Result<NotificationVersion, (MetaError, bool)> {
        let catalog = &self.metadata_manager.catalog_controller;
        let in_progress = || async {
            MetaResult::Ok(
                catalog
                    .list_alter_in_place_replacements(None)
                    .await?
                    .iter()
                    .any(|i| i.view_id() == view_id),
            )
        };
        let pending = |e: MetaError| (e, true);
        if recover {
            self.barrier_manager
                .adhoc_recovery()
                .await
                .map_err(pending)?;
        } else {
            let deadline = tokio::time::Instant::now() + RECOVERY_WAIT;
            while in_progress().await.map_err(pending)? && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            if in_progress().await.map_err(pending)? {
                self.barrier_manager
                    .adhoc_recovery()
                    .await
                    .map_err(pending)?;
            }
        }
        if in_progress().await.map_err(pending)? {
            return Err(pending(MetaError::from(anyhow::anyhow!(
                "the rewiring of the replacement is still in progress after a recovery: the \
                 next recovery will finish or undo it"
            ))));
        }
        let deadline = tokio::time::Instant::now() + RECOVERY_WAIT;
        while self.barrier_manager.check_status_running().is_err()
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let rolled_forward = match catalog.get_table_by_id(new_view_id.as_table_id()).await {
            Ok(table) => !table.name.ends_with(SHADOW_NAME_SUFFIX),
            Err(_) => false,
        };
        if rolled_forward {
            tracing::info!("the rewiring of a replacement was rolled forward");
            catalog
                .alter_in_place_notify_view(new_view_id.as_job_id())
                .await
                .map_err(pending)
        } else {
            Err((
                MetaError::invalid_parameter(
                    "cannot replace the materialized view by its new definition: the rewiring \
                     was interrupted by a failure and rolled back by the recovery",
                ),
                false,
            ))
        }
    }
}
