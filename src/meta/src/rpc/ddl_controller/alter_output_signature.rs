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

use risingwave_meta_model::ObjectId;
use risingwave_meta_model::object::ObjectType;
use risingwave_pb::catalog::PbTable;
use risingwave_pb::catalog::table::PbTableType;
use risingwave_pb::ddl_service::PbBoundCatalogSnapshot;
use thiserror_ext::AsReport;

use super::alter_in_place::TestFailure;
use super::{DdlController, DropMode};
use crate::controller::alter_in_place::SHADOW_NAME_SUFFIX;
use crate::controller::alter_output_signature::ReplacementRelease;
use crate::manager::NotificationVersion;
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
}

impl DdlController {
    /// Replaces the materialized view `view` (its catalog in place), the materialized views
    /// downstream of it and their indexes by their shadows (`replacements`, the view first),
    /// built by the frontend with the new definitions.
    /// Refused, with nothing changed, when the catalog is not as planned; the shadows are then
    /// dropped here, whether the statement still waits or not.
    pub(crate) async fn alter_materialized_view_by_replacement(
        &self,
        view: PbTable,
        replacements: Vec<(ObjectId, ObjectId)>,
        bound_catalogs: HashMap<ObjectId, PbBoundCatalogSnapshot>,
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
        match Box::pin(self.replace_materialized_view(
            view,
            replacements,
            bound_catalogs,
            test_failure,
        ))
        .await
        {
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
                        | ShadowCleanup::NotShadow(_) => {}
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
        // As for a `DROP`: no reschedule nor source tick may race with the deleted fragments.
        let reschedule_guard = self.stream_manager.reschedule_lock_write_guard().await;
        let source_tick_pause_guard = self.source_manager.pause_tick().await;

        let (release, version) = self
            .metadata_manager
            .catalog_controller
            .commit_alter_in_place_replacement(
                &replacements,
                &bound_catalogs,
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
        let ReplacementRelease {
            database_id,
            job_ids,
            state_table_ids,
            source_fragments,
            fragments,
        } = release;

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
        Ok(version)
    }
}
